// Package lsm is a log-structured merge tree without a log of its own.
//
// Writes go to a sorted table in memory. When it is full, it is written as a
// sorted file (a flush), and files are merged into deeper levels, so that a
// key is in at most one file of each level below level 0. Files never change.
//
// The tree does not decide which files count after a crash. The caller keeps
// the list of tables (List) in its own log, together with the raft index that
// the files cover, and replays its log from there. So a flush or a merge has
// three steps:
//
//	job := t.NextJob()      the caller's loop
//	job.Run()               any goroutine: writes files and syncs them
//	list := t.After(job)    the caller's loop, then it logs the list and syncs its log
//	t.Install(job)          the caller's loop: the new files count, the old ones go
//
// One flush and one merge can run at the same time. A flush must not wait for a
// long merge, because writes stop when the next table in memory is full too.
// Between After and Install of a job there is no After of the other one: each
// list starts from the one before.
//
// All methods of Tree belong to one goroutine. A View can be used by any one.
package lsm

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/tonywonguf/keel/internal/disk"
)

// Table names one table file.
type Table struct {
	Num   uint64 `json:"n"`
	Level int    `json:"l"`
	Size  int64  `json:"s"`
}

// Options configures a Tree. The zero value is good for production.
type Options struct {
	MemtableSize int   // default 64 MiB
	TableSize    int64 // of a merged table, default 16 MiB
	Level1Size   int64 // default 4 x MemtableSize; each deeper level has 10 times more
}

const (
	maxLevel   = 7
	level0Full = 4  // tables in level 0 that start a merge, and that one merge takes
	level0Stop = 20 // no flush any more: a read of one key can touch all of them
)

// Tree is an open tree.
type Tree struct {
	fs      disk.FS
	opts    Options
	mem     *memtable
	frozen  *memtable // full, a flush writes it
	cur     *version
	flush   *Job // runs, or waits for Install
	merge   *Job
	cursor  [maxLevel + 1]string // where the last merge of a level ended
	nextNum atomic.Uint64
}

// version is a list of tables that never changes.
type version struct {
	levels [maxLevel + 1][]*table // level 0: newest first; others: by key
	refs   atomic.Int32
}

func newVersion(tables []*table) *version {
	v := &version{}
	v.refs.Store(1)
	for _, t := range tables {
		t.refs.Add(1)
		v.levels[t.Level] = append(v.levels[t.Level], t)
	}
	slices.SortFunc(v.levels[0], func(a, b *table) int { return cmp.Compare(b.Num, a.Num) })
	for _, level := range v.levels[1:] {
		slices.SortFunc(level, func(a, b *table) int { return strings.Compare(a.first, b.first) })
	}
	return v
}

func (v *version) tables() []*table { return slices.Concat(v.levels[:]...) }

func (v *version) release() {
	if v.refs.Add(-1) == 0 {
		for _, t := range v.tables() {
			t.release()
		}
	}
}

// Open opens the tables and deletes all other table files.
func Open(fs disk.FS, tables []Table, opts Options) (*Tree, error) {
	if opts.MemtableSize == 0 {
		opts.MemtableSize = 64 << 20
	}
	if opts.TableSize == 0 {
		opts.TableSize = 16 << 20
	}
	if opts.Level1Size == 0 {
		opts.Level1Size = 4 * int64(opts.MemtableSize)
	}
	open, err := openTables(fs, tables)
	if err != nil {
		return nil, err
	}
	t := &Tree{fs: fs, opts: opts, mem: newMemtable(), cur: newVersion(open)}
	names, err := fs.List()
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		var num uint64
		if _, err := fmt.Sscanf(name, "%d.tbl", &num); err != nil || name != tableName(num) {
			continue
		}
		t.nextNum.Store(max(t.nextNum.Load(), num))
		if !slices.ContainsFunc(tables, func(x Table) bool { return x.Num == num }) {
			if err := fs.Remove(name); err != nil {
				return nil, err
			}
		}
	}
	return t, nil
}

func openTables(fs disk.FS, tables []Table) (open []*table, err error) {
	for _, x := range tables {
		if x.Level < 0 || x.Level > maxLevel {
			err = fmt.Errorf("%w: level %d", ErrDamaged, x.Level)
		} else if o, e := openTable(fs, x); e != nil {
			err = e
		} else {
			open = append(open, o)
			continue
		}
		for _, o := range open {
			_ = o.f.Close()
		}
		return nil, err
	}
	return open, nil
}

// Copy is the complete state of another member: tables that are checked and
// durable, but do not count yet.
type Copy struct {
	Tables []Table
	fs     disk.FS
	open   []*table
}

// Drop deletes the files of a copy that nobody needs.
func (c *Copy) Drop() {
	for _, x := range c.open {
		_ = x.f.Close()
		_ = c.fs.Remove(tableName(x.Num))
	}
}

// Replace throws the complete content away and takes the copy instead. A job
// that runs is of no use after that: Install and Drop only delete its files.
func (t *Tree) Replace(c *Copy) {
	t.change(newVersion(c.open))
	t.mem, t.frozen, t.flush, t.merge = newMemtable(), nil, nil, nil
	t.cursor = [maxLevel + 1]string{}
}

// change makes v the present version. Tables that it does not have are deleted
// when their last reader is done.
func (t *Tree) change(v *version) {
	keep := map[*table]bool{}
	for _, x := range v.tables() {
		keep[x] = true
	}
	for _, x := range t.cur.tables() {
		if !keep[x] {
			x.remove.Store(true)
		}
	}
	t.cur.release()
	t.cur = v
}

// Close closes the files. Views stay valid until their release.
func (t *Tree) Close() { t.cur.release() }

// List returns the present tables.
func (t *Tree) List() []Table { return list(t.cur.tables()) }

func list(tables []*table) []Table {
	out := make([]Table, len(tables))
	for i, x := range tables {
		out[i] = x.Table
	}
	return out
}

// Put sets key to value. seq must grow with each write.
func (t *Tree) Put(key string, value []byte, seq uint64) {
	t.mem.add(entry{key: key, seq: seq, value: value})
}

// Delete removes key.
func (t *Tree) Delete(key string, seq uint64) { t.mem.add(entry{key: key, seq: seq, del: true}) }

// CanFreeze is true when the last frozen table is on the disk.
func (t *Tree) CanFreeze() bool { return t.frozen == nil }

// Full is true when it is time for Freeze.
func (t *Tree) Full() bool { return t.CanFreeze() && t.mem.size >= t.opts.MemtableSize }

// Freeze starts a new memory table. The next job writes the old one.
func (t *Tree) Freeze() { t.frozen, t.mem = t.mem, newMemtable() }

// Behind is true when there is no room in memory for more writes. The caller
// must stop taking them. With Debt it can slow them down long before.
func (t *Tree) Behind() bool { return t.frozen != nil && t.mem.size >= t.opts.MemtableSize }

// Debt says how much the merges are behind: the number of memory tables whose
// keys are in level 0 or in a level that is over its limit. Without overload it
// goes up to 8: 4 tables that wait in level 0, and 4 that came to level 1 at once.
func (t *Tree) Debt() float64 {
	var over int64
	for n := 1; n < maxLevel; n++ {
		over += max(0, t.cur.size(n)-t.limit(n))
	}
	return float64(len(t.cur.levels[0])) + float64(over)/float64(t.opts.MemtableSize)
}

func (t *Tree) MemtableSize() int { return t.opts.MemtableSize }

func (t *Tree) limit(level int) int64 {
	limit := t.opts.Level1Size
	for range level - 1 {
		limit *= 10
	}
	return limit
}

func (v *version) size(level int) (n int64) {
	for _, x := range v.levels[level] {
		n += x.Size
	}
	return n
}

// View is the state of the tree after the write seq. It does not change.
type View struct {
	mem, frozen *memtable
	v           *version
	seq         uint64
}

// View returns the state after the write seq, which must be the last one that
// was made. Release must be called at the end.
func (t *Tree) View(seq uint64) *View {
	t.cur.refs.Add(1)
	return &View{t.mem, t.frozen, t.cur, seq}
}

// Release ends the use.
func (v *View) Release() { v.v.release() }

// Get returns the newest value of key. It can read the disk.
func (t *Tree) Get(key string) ([]byte, bool, error) {
	return (&View{t.mem, t.frozen, t.cur, ^uint64(0)}).Get(key)
}

// Get returns the value of key.
func (v *View) Get(key string) ([]byte, bool, error) {
	e, err := v.get(key)
	if err != nil || e == nil || e.del {
		return nil, false, err
	}
	return e.value, true, nil
}

func (v *View) get(key string) (*entry, error) {
	for _, m := range []*memtable{v.mem, v.frozen} {
		if m != nil {
			if n := m.seek(key, v.seq); n != nil && n.key == key {
				return &n.entry, nil
			}
		}
	}
	h := hash(key)
	for _, t := range v.v.levels[0] {
		if e, err := t.get(key, h); e != nil || err != nil {
			return e, err
		}
	}
	for _, level := range v.v.levels[1:] {
		i := sort.Search(len(level), func(i int) bool { return level[i].last >= key })
		if i < len(level) {
			if e, err := level[i].get(key, h); e != nil || err != nil {
				return e, err
			}
		}
	}
	return nil, nil
}

// Scan calls f with each key from start on, in order, until f returns false.
// f must not keep the value.
func (v *View) Scan(start string, f func(key string, value []byte) bool) error {
	sources := []source{v.mem.source(start, v.seq)}
	if v.frozen != nil {
		sources = append(sources, v.frozen.source(start, v.seq))
	}
	for _, t := range v.v.levels[0] {
		sources = append(sources, newTableSource([]*table{t}, start))
	}
	for _, level := range v.v.levels[1:] {
		sources = append(sources, newTableSource(level, start))
	}
	m := newMerged(sources)
	for {
		e, err := m.next()
		if err != nil || e == nil {
			return err
		}
		if !e.del && !f(e.key, e.value) {
			return nil
		}
	}
}

// source gives entries in order. It returns nil at the end. The entry is valid
// until the next call.
type source interface{ next() (*entry, error) }

// merged joins sources into one and keeps only the newest version of each key.
type merged struct {
	sources []source
	heads   []*entry
	last    string
	started bool
	take    int // the source of the entry that was returned last
}

func newMerged(sources []source) *merged { return &merged{sources: sources, take: -1} }

func (m *merged) next() (*entry, error) {
	if m.heads == nil {
		m.heads = make([]*entry, len(m.sources))
		for i := range m.sources {
			if err := m.advance(i); err != nil {
				return nil, err
			}
		}
	}
	for {
		if m.take >= 0 {
			if err := m.advance(m.take); err != nil {
				return nil, err
			}
			m.take = -1
		}
		var first *entry
		for i, e := range m.heads {
			if e != nil && (first == nil || e.before(first.key, first.seq)) {
				first, m.take = e, i
			}
		}
		if first == nil {
			return nil, nil
		}
		if !m.started || first.key != m.last {
			m.last, m.started = first.key, true
			return first, nil
		}
	}
}

func (m *merged) advance(i int) (err error) {
	m.heads[i], err = m.sources[i].next()
	return err
}

// Flush is true for a flush and false for a merge.
func (j *Job) Flush() bool { return j.mem != nil }

// Written returns the size of the new files, after Run.
func (j *Job) Written() (n int64) {
	for _, x := range j.outputs {
		n += x.Size
	}
	return n
}

// Job is one flush or one merge.
type Job struct {
	t       *Tree
	mem     *memtable // for a flush
	inputs  []*table  // for a merge
	sources []source
	level   int      // of the output
	deeper  *version // to know if a delete marker is still necessary
	rest    float64  // see disk.InSteps
	outputs []*table
	files   []uint64 // everything that Run created
}

// NextJob returns the next flush or merge, or nil. There is no second flush and
// no second merge before Install or Drop of the first one.
func (t *Tree) NextJob() *Job {
	// A job that is in no hurry leaves the disk to the log for half of the time.
	j := &Job{t: t, deeper: t.cur, rest: max(0, 1-t.Debt()/(2*level0Full))}
	switch {
	case t.frozen != nil && t.flush == nil && len(t.cur.levels[0]) < level0Stop:
		j.mem = t.frozen
		j.sources = []source{t.frozen.source("", ^uint64(0))}
		t.flush = j
	case t.merge == nil && t.pickMerge(j):
		t.merge = j
	default:
		return nil
	}
	t.cur.refs.Add(1) // Run reads the tables
	return j
}

// Wants is true for a job that was not ended by Install, Drop or Replace.
func (t *Tree) Wants(j *Job) bool { return j == t.flush || j == t.merge }

// Busy is true while there is such a job.
func (t *Tree) Busy() bool { return t.flush != nil || t.merge != nil }

// pickMerge takes the deepest level that is over its limit, and level 0 only if
// there is none. So a merge always goes into a level with room, and no level
// grows without end. That limits the size of each merge.
func (t *Tree) pickMerge(j *Job) bool {
	levels := &t.cur.levels
	n := maxLevel - 1
	for n > 0 && t.cur.size(n) <= t.limit(n) {
		n--
	}
	switch {
	case n > 0:
		// The next table after the last merge, in a circle.
		i := sort.Search(len(levels[n]), func(i int) bool { return levels[n][i].first > t.cursor[n] })
		x := levels[n][i%len(levels[n])]
		t.cursor[n] = x.first
		j.inputs = []*table{x}
		j.sources = append(j.sources, newTableSource(j.inputs, ""))
	case len(levels[0]) >= level0Full:
		j.inputs = slices.Clone(levels[0][len(levels[0])-level0Full:]) // the oldest
		for _, x := range j.inputs {
			j.sources = append(j.sources, newTableSource([]*table{x}, ""))
		}
	default:
		return false
	}
	j.level = n + 1
	first, last := j.inputs[0].first, j.inputs[0].last
	for _, x := range j.inputs {
		first, last = min(first, x.first), max(last, x.last)
	}
	var below []*table
	for _, x := range levels[j.level] {
		if x.first <= last && x.last >= first {
			below = append(below, x)
		}
	}
	j.inputs = append(j.inputs, below...)
	j.sources = append(j.sources, newTableSource(below, ""))
	return true
}

// Run writes the result and makes it durable. It is the slow part and can run
// in any goroutine, beside all methods of the tree.
func (j *Job) Run() error {
	err := j.write()
	if err == nil && len(j.outputs) > 0 {
		err = j.t.fs.SyncDir()
	}
	return err
}

func (j *Job) write() error {
	var w *tableWriter
	var num uint64
	end := func() error {
		if err := w.finish(); err != nil {
			return err
		}
		o, err := openTable(j.t.fs, Table{Num: num, Level: j.level, Size: w.size()})
		w = nil
		if err != nil {
			return err
		}
		j.outputs = append(j.outputs, o)
		return nil
	}
	m := newMerged(j.sources)
	for {
		e, err := m.next()
		if err != nil {
			return err
		}
		if e == nil {
			break
		}
		if e.del && !j.hasOlder(e.key) {
			continue
		}
		if w == nil {
			num = j.t.nextNum.Add(1)
			f, err := j.t.fs.Create(tableName(num))
			if err != nil {
				return err
			}
			w = &tableWriter{f: disk.InSteps(f, j.rest)}
			j.files = append(j.files, num)
		}
		if err := w.add(e); err != nil {
			return errors.Join(err, w.f.Close())
		}
		if j.mem == nil && w.size() >= j.t.opts.TableSize {
			if err := end(); err != nil {
				return err
			}
		}
	}
	if w == nil {
		return nil
	}
	return end()
}

// hasOlder is true if a table that is not part of the job can have an older
// version of key. Then a delete marker must stay, to hide it.
func (j *Job) hasOlder(key string) bool {
	for n, level := range j.deeper.levels {
		if n < j.level || n == j.level && j.mem == nil {
			continue
		}
		for _, x := range level {
			if x.first <= key && key <= x.last {
				return true
			}
		}
	}
	return false
}

// After returns the list of tables that Install(j) will make.
func (t *Tree) After(j *Job) []Table { return list(t.after(j)) }

func (t *Tree) after(j *Job) []*table {
	kept := slices.DeleteFunc(t.cur.tables(), func(x *table) bool { return slices.Contains(j.inputs, x) })
	return append(kept, j.outputs...)
}

// Install makes the result of the job count. The list After(j) must be durable
// in the log of the caller.
func (t *Tree) Install(j *Job) {
	if !t.Wants(j) {
		t.Drop(j)
		return
	}
	t.change(newVersion(t.after(j)))
	if j.Flush() {
		t.frozen = nil
	}
	t.end(j)
}

func (t *Tree) end(j *Job) {
	if j == t.flush {
		t.flush = nil
	}
	if j == t.merge {
		t.merge = nil
	}
	j.deeper.release()
}

// Drop ends a job that failed or that nobody needs. Its files go. A flush can
// be tried again.
func (t *Tree) Drop(j *Job) {
	for _, x := range j.outputs {
		_ = x.f.Close()
	}
	for _, num := range j.files {
		_ = t.fs.Remove(tableName(num)) // if this fails, the next start does it
	}
	t.end(j)
}

// Tables returns the tables of the view.
func (v *View) Tables() []Table { return list(v.v.tables()) }

// Files returns the content of all files of Tables, in the same order, for a
// member that needs a copy.
func (v *View) Files() io.Reader {
	var rs []io.Reader
	for _, x := range v.v.tables() {
		rs = append(rs, io.NewSectionReader(x.f, 0, x.Size))
	}
	return io.MultiReader(rs...)
}

// Receive stores such a stream in new files, under its own numbers, and checks
// each block. It can run beside all methods of the tree. Nothing counts before
// the caller has the list in its log and calls Replace.
func (t *Tree) Receive(tables []Table, r io.Reader) (*Copy, error) {
	c := &Copy{fs: t.fs}
	buf := make([]byte, writeSize)
	one := func(x Table) error {
		f, err := t.fs.Create(tableName(x.Num))
		if err != nil {
			return err
		}
		f = disk.InSteps(f, 0)
		for off := int64(0); off < x.Size && err == nil; {
			var n int
			if n, err = io.ReadFull(r, buf[:min(int64(len(buf)), x.Size-off)]); err == nil {
				_, err = f.WriteAt(buf[:n], off)
			}
			off += int64(n)
		}
		if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
			return errors.Join(err, t.fs.Remove(tableName(x.Num)))
		}
		o, err := openTable(t.fs, x)
		if err != nil {
			return errors.Join(err, t.fs.Remove(tableName(x.Num)))
		}
		c.open, c.Tables = append(c.open, o), append(c.Tables, x)
		return o.check()
	}
	// The first table of level 0 is the newest, so it gets the highest number.
	last := t.nextNum.Add(uint64(len(tables)))
	for i, x := range tables {
		x.Num = last - uint64(i)
		if err := one(x); err != nil {
			c.Drop()
			return nil, err
		}
	}
	if err := t.fs.SyncDir(); err != nil {
		c.Drop()
		return nil, err
	}
	return c, nil
}
