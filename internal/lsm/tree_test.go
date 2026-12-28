package lsm

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/tonywonguf/keel/internal/disk"
)

// Small tables, so that a short test has several levels.
var small = Options{MemtableSize: 4000, TableSize: 1500, Level1Size: 6000}

// model is a tree next to a plain map with the same content.
type model struct {
	t    *testing.T
	rnd  *rand.Rand
	fs   *disk.Sim
	tree *Tree
	seq  uint64
	data map[string]string

	// What the log of a store has: the tables, and what they cover.
	tables  []Table
	covered map[string]string
	frozen  map[string]string
}

func newModel(t *testing.T, seed uint64) *model {
	m := &model{t: t, rnd: rand.New(rand.NewPCG(seed, 1)), fs: disk.NewSim(), data: map[string]string{}, covered: map[string]string{}}
	m.open()
	return m
}

func (m *model) open() {
	m.t.Helper()
	tree, err := Open(m.fs, m.tables, small)
	if err != nil {
		m.t.Fatal(err)
	}
	m.tree = tree
}

func (m *model) key() string { return fmt.Sprintf("key%03d", m.rnd.IntN(300)) }

func (m *model) write() {
	m.seq++
	k := m.key()
	if m.rnd.IntN(4) == 0 {
		m.tree.Delete(k, m.seq)
		delete(m.data, k)
	} else {
		v := fmt.Sprintf("%d-%s", m.seq, strings.Repeat("v", m.rnd.IntN(60)))
		m.tree.Put(k, []byte(v), m.seq)
		m.data[k] = v
	}
	if m.tree.Full() {
		m.freeze()
	}
}

func (m *model) freeze() {
	m.tree.Freeze()
	m.frozen = maps.Clone(m.data)
}

func (m *model) install(j *Job) {
	m.tables = m.tree.After(j)
	if j.mem != nil {
		m.covered = m.frozen
	}
	m.tree.Install(j)
	said, is := slices.Clone(m.tables), m.tree.List()
	for _, l := range [][]Table{said, is} {
		slices.SortFunc(l, func(a, b Table) int { return int(a.Num) - int(b.Num) })
	}
	if !slices.Equal(said, is) {
		m.t.Fatalf("After said %v, then the tree has %v", said, is)
	}
}

// job does one job completely. It returns false if there is none.
func (m *model) job() bool {
	m.t.Helper()
	j := m.tree.NextJob()
	if j == nil {
		return false
	}
	if err := j.Run(); err != nil {
		m.t.Fatal(err)
	}
	m.install(j)
	return true
}

func checkView(t *testing.T, v *View, want map[string]string, start string) {
	t.Helper()
	var keys []string
	err := v.Scan(start, func(k string, val []byte) bool {
		keys = append(keys, k)
		if want[k] != string(val) {
			t.Fatalf("scan: %s = %q, want %q", k, val, want[k])
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	wantKeys := slices.DeleteFunc(slices.Sorted(maps.Keys(want)), func(k string) bool { return k < start })
	if !slices.Equal(keys, wantKeys) {
		t.Fatalf("scan from %q gives %d keys, want %d", start, len(keys), len(wantKeys))
	}
	for i := range 300 {
		k := fmt.Sprintf("key%03d", i)
		got, ok, err := v.Get(k)
		w, wok := want[k]
		if err != nil || ok != wok || string(got) != w {
			t.Fatalf("get %s = %q, %v, %v, want %q, %v", k, got, ok, err, w, wok)
		}
	}
}

// checkShape checks what every reader relies on.
func (m *model) checkShape() {
	m.t.Helper()
	names, err := m.fs.List()
	if err != nil || len(names) != len(m.tree.List()) {
		m.t.Fatalf("files %v, tables %v, %v", names, m.tree.List(), err)
	}
	for n, level := range m.tree.cur.levels {
		for i, x := range level {
			if x.first > x.last || x.Level != n {
				m.t.Fatalf("table %+v from %s to %s in level %d", x.Table, x.first, x.last, n)
			}
			if i > 0 && n == 0 && level[i-1].Num <= x.Num || i > 0 && n > 0 && level[i-1].last >= x.first {
				m.t.Fatalf("level %d is not in order at %d", n, i)
			}
		}
	}
}

// Random writes, flushes, merges, restarts and long-lived views, compared with
// a map after each step.
func TestTreeAgainstMap(t *testing.T) {
	deepest := 0
	for seed := range uint64(40) {
		m := newModel(t, seed)
		type held struct {
			v    *View
			want map[string]string
		}
		var views []held
		for step := range 3000 {
			switch x := m.rnd.IntN(200); {
			case x < 180:
				m.write()
			case x < 194:
				m.job()
			case x < 196 && len(views) < 4:
				views = append(views, held{m.tree.View(m.seq), maps.Clone(m.data)})
			case x < 198 && len(views) > 0:
				checkView(t, views[0].v, views[0].want, m.key())
				views[0].v.Release()
				views = views[1:]
			case x == 199 && step%7 == 0:
				// A new process has what the list covers, and nothing else.
				for _, h := range views {
					h.v.Release()
				}
				views = nil
				m.tree.Close()
				m.fs = m.fs.PowerLoss(m.rnd)
				m.data = maps.Clone(m.covered)
				m.open()
			}
		}
		for _, h := range views {
			checkView(t, h.v, h.want, "")
			h.v.Release()
		}
		for m.job() {
		}
		v := m.tree.View(m.seq)
		checkView(t, v, m.data, "")
		v.Release()
		m.checkShape()
		for n, level := range m.tree.cur.levels {
			if len(level) > 0 {
				deepest = max(deepest, n)
			}
		}
	}
	if deepest < 2 {
		t.Errorf("the deepest level was %d, the test shows little", deepest)
	}
}

// When every key is deleted, no data and no delete marker stays for ever.
func TestDeletedDataGoes(t *testing.T) {
	m := newModel(t, 1)
	for range 2000 {
		m.write()
		m.job()
	}
	if len(m.tree.List()) == 0 {
		t.Fatal("no tables")
	}
	// Enough flushes of delete markers to start a merge of level 0, and no
	// room in any level, so that everything goes down to the last one.
	for range level0Full {
		for i := range 300 {
			m.seq++
			m.tree.Delete(fmt.Sprintf("key%03d", i), m.seq)
		}
		m.freeze()
		m.job()
	}
	m.tree.opts.Level1Size = 0
	for m.job() {
	}
	if got := m.tree.List(); len(got) != 0 {
		t.Errorf("tables = %v, want none", got)
	}
}

func TestNewestVersionWins(t *testing.T) {
	m := newModel(t, 1)
	for i := range 6 { // the same key in level 0 several times, and in memory
		m.seq++
		m.tree.Put("k", fmt.Append(nil, i), m.seq)
		if i < 3 {
			m.freeze()
			m.job()
		}
	}
	v := m.tree.View(m.seq)
	defer v.Release()
	if got, ok, err := v.Get("k"); string(got) != "5" || !ok || err != nil {
		t.Errorf("get = %q, %v, %v", got, ok, err)
	}
	if n := len(m.tree.cur.levels[0]); n != 3 {
		t.Errorf("%d tables in level 0", n)
	}
	old := *v
	old.seq = 4
	if got, _, _ := old.Get("k"); string(got) != "3" {
		t.Errorf("get at 4 = %q", got)
	}
}

func filled(t *testing.T) *model {
	m := newModel(t, 5)
	for range 1500 {
		m.write()
		m.job()
	}
	for m.job() {
	}
	return m
}

// Every bit of a table file is covered by a checksum or a check.
func TestEveryBitFlipOfATable(t *testing.T) {
	m := filled(t)
	x := m.tables[0]
	name := tableName(x.Num)
	b, err := m.fs.ReadDisk(name)
	if err != nil {
		t.Fatal(err)
	}
	for bit := range len(b) * 8 {
		if testing.Short() && bit%11 != 0 {
			continue
		}
		fs := disk.NewSim()
		f, _ := fs.Create(name)
		b[bit/8] ^= 1 << (bit % 8)
		_, _ = f.WriteAt(b, 0)
		b[bit/8] ^= 1 << (bit % 8)
		o, err := openTable(fs, x)
		if err == nil {
			err = o.check()
		}
		if !errors.Is(err, ErrDamaged) {
			t.Fatalf("bit %d of %d: err = %v", bit, len(b)*8, err)
		}
	}
	for _, size := range []int{0, 1, footerSize - 1, footerSize, len(b) - 1} {
		fs := disk.NewSim()
		f, _ := fs.Create(name)
		_, _ = f.WriteAt(b[:size], 0)
		for _, s := range []int64{x.Size, int64(size)} {
			if _, err := openTable(fs, Table{Num: x.Num, Size: s}); !errors.Is(err, ErrDamaged) {
				t.Errorf("file cut to %d, size %d: %v", size, s, err)
			}
		}
	}
	if _, err := Open(disk.NewSim(), m.tables, small); !errors.Is(err, ErrDamaged) || !errors.Is(err, os.ErrNotExist) {
		t.Errorf("open without the files: %v", err)
	}
}

func TestDamageShowsInReadsAndMerges(t *testing.T) {
	m := filled(t)
	for _, x := range m.tables {
		if err := m.fs.Change(tableName(x.Num), func(b []byte) []byte { b[10] ^= 1; return b }); err != nil {
			t.Fatal(err)
		}
	}
	tree, err := Open(m.fs, m.tables, Options{MemtableSize: 1, Level1Size: 1})
	if err != nil {
		t.Fatal(err)
	}
	v := tree.View(m.seq)
	defer v.Release()
	if _, _, err := v.Get(tree.cur.tables()[0].first); !errors.Is(err, ErrDamaged) {
		t.Errorf("get: %v", err)
	}
	if err := v.Scan("", func(string, []byte) bool { return true }); !errors.Is(err, ErrDamaged) {
		t.Errorf("scan: %v", err)
	}
	j := tree.NextJob()
	if err := j.Run(); !errors.Is(err, ErrDamaged) {
		t.Errorf("merge: %v", err)
	}
	before := tree.List()
	tree.Drop(j)
	if !slices.Equal(before, tree.List()) || tree.NextJob() == nil {
		t.Error("the tree changed, or a failed job is not tried again")
	}
}

// A read error is no proof of damage, so it must show its cause.
func TestReadErrorShowsItsCause(t *testing.T) {
	m := filled(t)
	tree, err := Open(m.fs, m.tables, small)
	if err != nil {
		t.Fatal(err)
	}
	v := tree.View(m.seq)
	defer v.Release()
	m.fs.PowerOffAt = m.fs.Ops() + 1
	_ = m.fs.SyncDir()
	if _, _, err := v.Get(tree.cur.tables()[0].first); !errors.Is(err, disk.ErrPower) {
		t.Errorf("get: %v", err)
	}
	if err := v.Scan("", func(string, []byte) bool { return true }); !errors.Is(err, disk.ErrPower) {
		t.Errorf("scan: %v", err)
	}
}

func TestSendAndReceive(t *testing.T) {
	m := filled(t)
	v := m.tree.View(m.seq)
	defer v.Release()
	tables, r := v.Tables(), v.Files()
	stream, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	to := newModel(t, 9)
	for range 500 { // other content, which must go
		to.write()
	}
	running := to.tree.NextJob()
	if running == nil {
		t.Fatal("no job")
	}
	for name, bad := range map[string]string{"cut": string(stream[:len(stream)-1]), "changed": "X" + string(stream[1:])} {
		before, _ := to.fs.List()
		if _, err := to.tree.Receive(tables, strings.NewReader(bad)); err == nil {
			t.Errorf("%s stream: no error", name)
		}
		if after, _ := to.fs.List(); !slices.Equal(before, after) {
			t.Errorf("%s stream: files %v stay", name, after)
		}
	}
	got, err := to.tree.Receive(tables, strings.NewReader(string(stream)))
	if err != nil {
		t.Fatal(err)
	}
	if err := running.Run(); err != nil {
		t.Fatal(err)
	}
	to.tree.Replace(got)
	to.tree.Install(running) // too late, only its files must go
	w := to.tree.View(m.seq)
	defer w.Release()
	// The memory table of the sender is not part of the files.
	checkView(t, w, m.covered, "")
	to.checkShape()
}

// The numbers of tables in level 0 give their age, also after a copy.
func TestReceiveKeepsTheAgeOfTables(t *testing.T) {
	from, to := newModel(t, 1), newModel(t, 2)
	for i := range level0Full - 1 {
		from.seq++
		from.data["key000"] = fmt.Sprint(i)
		from.tree.Put("key000", []byte(fmt.Sprint(i)), from.seq)
		from.freeze()
		from.job()
	}
	v := from.tree.View(from.seq)
	defer v.Release()
	got, err := to.tree.Receive(v.Tables(), v.Files())
	if err != nil {
		t.Fatal(err)
	}
	to.tree.Replace(got)
	w := to.tree.View(from.seq)
	defer w.Release()
	checkView(t, w, from.data, "")
}

func TestBusyDuringMerge(t *testing.T) {
	m := newModel(t, 3)
	for len(m.tree.cur.levels[0]) < level0Full {
		m.write()
		if m.tree.frozen != nil {
			m.job()
		}
	}
	j := m.tree.NextJob()
	if j == nil || j.Flush() || !m.tree.Busy() {
		t.Fatalf("job %v, want a merge", j)
	}
	m.tree.Drop(j)
	if m.tree.Busy() {
		t.Error("busy after the merge was dropped")
	}
}

func TestBehind(t *testing.T) {
	m := newModel(t, 3)
	for !m.tree.Behind() {
		m.write()
	}
	if m.tree.frozen == nil || m.tree.mem.size < small.MemtableSize {
		t.Error("behind too early")
	}
	m.job()
	if m.tree.Behind() {
		t.Error("behind after the flush")
	}
}

func TestFullDiskJobCanBeTriedAgain(t *testing.T) {
	m := newModel(t, 3)
	for m.tree.frozen == nil {
		m.write()
	}
	m.fs.Capacity = 100
	j := m.tree.NextJob()
	if !m.tree.Busy() {
		t.Error("not busy during a flush")
	}
	if err := j.Run(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("%v on a full disk", err)
	}
	m.tree.Drop(j)
	if m.tree.Busy() {
		t.Error("busy after the flush was dropped")
	}
	if names, _ := m.fs.List(); len(names) != 0 {
		t.Errorf("files %v stay", names)
	}
	m.fs.Capacity = 0
	if !m.job() {
		t.Error("no second try")
	}
	v := m.tree.View(m.seq)
	defer v.Release()
	checkView(t, v, m.data, "")
}

func TestBloomFilter(t *testing.T) {
	var hashes []uint64
	for i := range 10000 {
		hashes = append(hashes, hash(fmt.Sprint("in", i)))
	}
	b := newBloom(hashes)
	for _, h := range hashes {
		if !bloomHas(b, h) {
			t.Fatal("a key is missing")
		}
	}
	wrong := 0
	for i := range 10000 {
		if bloomHas(b, hash(fmt.Sprint("out", i))) {
			wrong++
		}
	}
	if wrong > 200 {
		t.Errorf("%d of 10000 missing keys pass, want about 100", wrong)
	}
}

// Readers in other goroutines while one goroutine writes and another one runs
// the jobs. Run it with -race.
func TestReadersBesideWriter(t *testing.T) {
	real, err := disk.OS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tree, err := Open(real, nil, small)
	if err != nil {
		t.Fatal(err)
	}
	defer tree.Close()
	const keys = 50
	var readers sync.WaitGroup
	done := make(chan *Job, 2) // one flush and one merge
	limit := make(chan bool, 4)
	for seq := uint64(1); seq <= 20000; seq++ {
		// Each round writes its number to all keys.
		tree.Put(fmt.Sprintf("key%02d", seq%keys), fmt.Append(nil, (seq-1)/keys), seq)
		if tree.Full() {
			tree.Freeze()
		}
		if j := tree.NextJob(); j != nil {
			go func() {
				if err := j.Run(); err != nil {
					t.Error(err)
				}
				done <- j
			}()
		}
		select {
		case j := <-done:
			tree.Install(j)
		default:
		}
		if seq%200 == 0 {
			limit <- true
			v, round := tree.View(seq), (seq-1)/keys
			readers.Go(func() {
				defer func() { v.Release(); <-limit }()
				n := 0
				err := v.Scan("", func(k string, val []byte) bool {
					n++
					if string(val) != fmt.Sprint(round) {
						t.Errorf("%s = %s in a view of round %d", k, val, round)
					}
					return true
				})
				if err != nil || n != keys {
					t.Errorf("scan: %d keys, %v", n, err)
				}
			})
		}
	}
	readers.Wait()
	for tree.Busy() {
		tree.Install(<-done)
	}
}

// A flush and a merge run at the same time and end in any order, with writes
// and power losses in between.
func TestFlushBesideMerge(t *testing.T) {
	flushFirst, mergeFirst := 0, 0
	for seed := range uint64(50) {
		m := newModel(t, seed)
		var open []*Job
		for range 6000 {
			switch m.rnd.IntN(60) {
			case 0, 1:
				if j := m.tree.NextJob(); j != nil {
					if err := j.Run(); err != nil {
						t.Fatal(err)
					}
					open = append(open, j)
				}
			case 2:
				if len(open) == 0 {
					continue
				}
				i := m.rnd.IntN(len(open))
				if len(open) == 2 {
					if open[i].Flush() {
						flushFirst++
					} else {
						mergeFirst++
					}
				}
				m.install(open[i])
				open = slices.Delete(open, i, i+1)
				if len(open) == 0 {
					m.checkShape()
				}
			case 3:
				if m.rnd.IntN(20) == 0 {
					m.fs = m.fs.PowerLoss(m.rnd)
					m.data, open = maps.Clone(m.covered), nil
					m.open()
				}
			default:
				m.write()
			}
		}
		v := m.tree.View(m.seq)
		checkView(t, v, m.data, "")
		v.Release()
	}
	if flushFirst == 0 || mergeFirst == 0 {
		t.Errorf("the flush ended first %d times, the merge %d times", flushFirst, mergeFirst)
	}
}

// flushOne fills one memory table and writes it to level 0, without a merge.
func (m *model) flushOne() {
	m.t.Helper()
	for m.tree.frozen == nil {
		m.write()
	}
	j := m.tree.NextJob()
	if j == nil || !j.Flush() {
		m.t.Fatal("no flush")
	}
	if err := j.Run(); err != nil {
		m.t.Fatal(err)
	}
	if want := max(0, 1-m.tree.Debt()/8); j.rest != want {
		m.t.Errorf("the flush rests %v with a debt of %v, want %v", j.rest, m.tree.Debt(), want)
	}
	m.install(j)
}

// The size of one merge has a limit: it takes the oldest tables of level 0, not
// all, and only when level 1 has room again.
func TestMergeGoesIntoALevelWithRoom(t *testing.T) {
	m := newModel(t, 8)
	for range level0Full + 2 {
		m.flushOne()
	}
	newest := slices.Clone(m.tree.cur.levels[0][:2])
	if d := m.tree.Debt(); d != level0Full+2 {
		t.Errorf("debt %v, want one for each table of level 0", d)
	}
	m.job()
	if got := m.tree.cur.levels[0]; !slices.Equal(got, newest) {
		t.Fatalf("%d tables stay in level 0, want the newest two", len(got))
	}
	for range level0Full {
		m.flushOne()
	}
	m.tree.opts.Level1Size = m.tree.cur.size(1)
	if d := m.tree.Debt(); d != level0Full+2 {
		t.Errorf("debt %v with a full level 1, want only the tables of level 0", d)
	}
	m.tree.opts.Level1Size -= int64(small.MemtableSize / 2)
	if d := m.tree.Debt(); d != level0Full+2.5 {
		t.Errorf("debt %v, want half a memory table more for level 1", d)
	}
	for m.tree.cur.size(1) > m.tree.opts.Level1Size {
		before := len(m.tree.cur.levels[1])
		m.job()
		if len(m.tree.cur.levels[1]) != before-1 || len(m.tree.cur.levels[0]) != level0Full+2 {
			t.Fatal("this merge did not take one table out of level 1")
		}
	}
	if m.job(); len(m.tree.cur.levels[0]) != 2 {
		t.Errorf("%d tables in level 0 after level 1 had room", len(m.tree.cur.levels[0]))
	}
	v := m.tree.View(m.seq)
	defer v.Release()
	checkView(t, v, m.data, "")
}

// With very many tables in level 0, a flush waits for a merge.
func TestLevel0HasALimit(t *testing.T) {
	m := newModel(t, 9)
	for range level0Stop {
		m.flushOne()
	}
	for m.tree.frozen == nil {
		m.write()
	}
	if m.tree.Behind() {
		t.Error("behind with room in memory")
	}
	j := m.tree.NextJob()
	if j == nil || j.Flush() {
		t.Fatalf("job %v, want a merge", j)
	}
	if j := m.tree.NextJob(); j != nil {
		t.Fatal("a second job")
	}
	if err := j.Run(); err != nil {
		t.Fatal(err)
	}
	m.install(j)
	if j := m.tree.NextJob(); j == nil || !j.Flush() {
		t.Fatalf("job %v, want the flush", j)
	}
}
