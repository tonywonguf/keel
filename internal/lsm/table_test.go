package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tonywonguf/keel/internal/disk"
)

func bigValue(i, size int) string {
	return strings.Repeat(fmt.Sprintf("%05d", i), size/5)
}

// runJobs does all jobs that wait.
func runJobs(t *testing.T, tree *Tree) (n int) {
	t.Helper()
	for j := tree.NextJob(); j != nil; j = tree.NextJob() {
		if err := j.Run(); err != nil {
			t.Fatal(err)
		}
		tree.Install(j)
		n++
	}
	return n
}

func openTree(t *testing.T, fs disk.FS, tables []Table, opts Options) *Tree {
	t.Helper()
	tree, err := Open(fs, tables, opts)
	if err != nil {
		t.Fatal(err)
	}
	return tree
}

// A flush of several megabytes: many blocks, written in several pieces, and
// sent to another member in several pieces.
func TestLargeTable(t *testing.T) {
	const keys = 9000
	fs := disk.NewSim()
	tree := openTree(t, fs, nil, Options{TableSize: 1000})
	want := map[string]string{}
	for i := range keys {
		k := fmt.Sprintf("k%05d", i*2) // the odd ones do not exist
		want[k] = bigValue(i, 400)
		tree.Put(k, []byte(want[k]), uint64(i+1))
	}
	tree.Freeze()
	runJobs(t, tree)

	// A flush is one table, also above the size of merged tables, because the
	// tables of level 0 overlap and only their order says which one is newer.
	if got := tree.List(); len(got) != 1 || got[0].Size < 3*writeSize {
		t.Fatalf("tables %v", got)
	}
	if fs.LargestSync > disk.StepSize+disk.SectorSize { // the ends of a step can share a sector
		t.Errorf("one sync had %d bytes, want %d", fs.LargestSync, disk.StepSize)
	}
	x := tree.cur.levels[0][0]
	next := int64(0)
	for i, b := range x.blocks {
		if b.off != next || b.size > blockSize+500 || b.size < blockSize && i < len(x.blocks)-1 {
			t.Fatalf("block %d of %d: %+v, want the offset %d", i, len(x.blocks), b, next)
		}
		next += int64(b.size)
	}

	check := func(tree *Tree) {
		t.Helper()
		v := tree.View(keys)
		defer v.Release()
		for i := range 2 * keys {
			k := fmt.Sprintf("k%05d", i)
			if got, ok, err := v.Get(k); err != nil || ok != (i%2 == 0) || string(got) != want[k] {
				t.Fatalf("get %s = %.10q, %v, %v", k, got, ok, err)
			}
		}
		for i := 0; i < 2*keys; i += 97 {
			n := 0
			if err := v.Scan(fmt.Sprintf("k%05d", i), func(k string, val []byte) bool {
				if k != fmt.Sprintf("k%05d", i+i%2+2*n) || string(val) != want[k] {
					t.Fatalf("scan from %d: %s at place %d", i, k, n)
				}
				n++
				return n < 100
			}); err != nil || n != min(100, keys-(i+1)/2) {
				t.Fatalf("scan from %d: %d keys, %v", i, n, err)
			}
		}
	}
	check(tree)
	check(openTree(t, fs, tree.List(), Options{}))

	v := tree.View(keys)
	defer v.Release()
	otherFS := disk.NewSim()
	other := openTree(t, otherFS, nil, Options{})
	got, err := other.Receive(v.Tables(), v.Files())
	if err != nil {
		t.Fatal(err)
	}
	if otherFS.LargestSync != disk.StepSize {
		t.Errorf("one sync of a received table had %d bytes, want %d", otherFS.LargestSync, disk.StepSize)
	}
	other.Replace(got)
	check(other)
}

type noReads struct{ disk.Reader }

func (noReads) ReadAt([]byte, int64) (int, error) { return 0, errors.New("a read") }

// Get reads no block for a key that the table cannot have.
func TestGetWithoutARead(t *testing.T) {
	tree := openTree(t, disk.NewSim(), nil, Options{})
	for i := range 1000 {
		tree.Put(fmt.Sprintf("m%04d", i*2), nil, uint64(i+1))
	}
	tree.Freeze()
	runJobs(t, tree)
	x := tree.cur.levels[0][0]
	x.f = noReads{x.f}
	if _, err := x.get("m0010", hash("m0010")); err == nil {
		t.Fatal("no read for a key that exists")
	}
	reads := 0
	for i := range 1000 {
		if k := fmt.Sprintf("m%04d", i*2+1); k < x.last {
			if _, err := x.get(k, hash(k)); err != nil {
				reads++
			}
		}
		for _, k := range []string{fmt.Sprint("a", i), fmt.Sprint("z", i)} {
			if _, err := x.get(k, hash(k)); err != nil {
				t.Fatalf("a read for %s, which is outside of the table", k)
			}
		}
	}
	if reads > 50 {
		t.Errorf("%d reads for 1000 keys that do not exist, want about 10", reads)
	}
}

func TestOpenDefaults(t *testing.T) {
	want := Options{MemtableSize: 64 << 20, TableSize: 16 << 20, Level1Size: 256 << 20}
	if got := openTree(t, disk.NewSim(), nil, Options{}).opts; got != want {
		t.Errorf("defaults %+v, want %+v", got, want)
	}
	if got := openTree(t, disk.NewSim(), nil, small).opts; got != small {
		t.Errorf("options %+v, want %+v", got, small)
	}
}

func writeFile(t *testing.T, fs disk.FS, name string, content []byte) {
	t.Helper()
	f, err := fs.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(content, 0); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Sync(), f.Close(), fs.SyncDir()); err != nil {
		t.Fatal(err)
	}
}

// Open deletes only the files that are its own.
func TestOpenDeletesOnlyTables(t *testing.T) {
	fs := disk.NewSim()
	for _, name := range []string{"5.tbl", "x.tbl", "0000000000000006.tbl.bak", "wal-1.seg", tableName(7)} {
		writeFile(t, fs, name, []byte("x"))
	}
	openTree(t, fs, nil, Options{})
	if names, _ := fs.List(); len(names) != 4 || slices.Contains(names, tableName(7)) {
		t.Errorf("files %v", names)
	}
}

func TestOpenWrongTables(t *testing.T) {
	fs := disk.NewSim()
	m := &tableWriter{f: must(fs.Create(tableName(1)))}
	if err := m.add(&entry{key: "a", seq: 1, value: []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if err := m.finish(); err != nil {
		t.Fatal(err)
	}
	empty := &tableWriter{f: must(fs.Create(tableName(2)))}
	if err := empty.finish(); err != nil {
		t.Fatal(err)
	}
	writeFile(t, fs, tableName(3), bytes.Repeat([]byte("x"), footerSize-1))
	writeFile(t, fs, tableName(4), bytes.Repeat([]byte("x"), footerSize))
	for _, tc := range []struct {
		x  Table
		ok bool
	}{
		{Table{Num: 1, Level: 0, Size: m.size()}, true},
		{Table{Num: 1, Level: maxLevel, Size: m.size()}, true},
		{Table{Num: 1, Level: -1, Size: m.size()}, false},
		{Table{Num: 1, Level: maxLevel + 1, Size: m.size()}, false},
		{Table{Num: 1, Size: m.size() - 1}, false},
		{Table{Num: 2, Size: empty.size()}, false}, // a table without an entry
		{Table{Num: 3, Size: footerSize - 1}, false},
		{Table{Num: 4, Size: footerSize}, false},
		{Table{Num: 9, Size: m.size()}, false}, // no file
	} {
		open, err := openTables(fs, []Table{tc.x})
		if tc.ok != (err == nil) || err != nil && !errors.Is(err, ErrDamaged) {
			t.Errorf("%+v: %v", tc.x, err)
		}
		for _, o := range open {
			_ = o.f.Close()
		}
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func TestReader(t *testing.T) {
	r := reader{b: appendString(appendString(nil, "ab"), "")}
	if a, b := string(r.bytes()), r.bytes(); a != "ab" || len(b) != 0 || r.bad {
		t.Errorf("%q, %q, bad %v", a, b, r.bad)
	}
	if r.uvarint(); !r.bad {
		t.Error("a number from nothing")
	}
	for _, b := range [][]byte{{}, {0x80}, {3, 'a', 'b'}, bytes.Repeat([]byte{0xff}, 11)} {
		if r := (reader{b: b}); r.bytes() != nil || !r.bad || r.b != nil {
			t.Errorf("% x: bad %v", b, r.bad)
		}
	}
}

// A merge that fails after its first table must say so.
func TestMergeFailsLate(t *testing.T) {
	fs := disk.NewSim()
	tree := openTree(t, fs, nil, Options{TableSize: 40_000})
	for n := range level0Full {
		for i := range 500 {
			tree.Put(fmt.Sprintf("k%05d", i*level0Full+n), []byte(bigValue(i, 200)), uint64(n*500+i+1))
		}
		tree.Freeze()
		j := tree.NextJob()
		if err := j.Run(); err != nil {
			t.Fatal(err)
		}
		tree.Install(j)
	}
	x := tree.cur.levels[0][0]
	last := x.blocks[len(x.blocks)-1]
	f := must(fs.OpenWrite(tableName(x.Num)))
	if _, err := f.WriteAt([]byte{0xff, 0xff, 0xff}, last.off+10); err != nil {
		t.Fatal(err)
	}
	j := tree.NextJob()
	if err := j.Run(); !errors.Is(err, ErrDamaged) || len(j.outputs) == 0 {
		t.Fatalf("%v after %d tables, want an error after some", err, len(j.outputs))
	}
	before := len(must(fs.List()))
	tree.Drop(j)
	if after := len(must(fs.List())); after != before-len(j.files) {
		t.Errorf("%d files, then %d, and %d belong to the job", before, after, len(j.files))
	}
}

// The shape after all merges: the levels keep their sizes, the merged tables
// too, and each merge takes only the tables that overlap.
func TestMergesKeepTheShape(t *testing.T) {
	opts := Options{MemtableSize: 200_000, TableSize: 40_000, Level1Size: 100_000}
	tree := openTree(t, disk.NewSim(), nil, opts)
	var seq uint64
	var cursors []string
	for round := range 40 {
		for i := range 700 {
			seq++
			tree.Put(fmt.Sprintf("k%06d", (int(seq)*7919)%100_000), []byte(bigValue(i, 200)), seq)
		}
		tree.Freeze()
		for j := tree.NextJob(); j != nil; j = tree.NextJob() {
			if !j.Flush() {
				from, own := j.inputs[0], 1
				if j.level == 1 {
					own = level0Full
				} else if j.level == 2 {
					cursors = append(cursors, from.first)
				}
				first, last := from.first, from.last
				for _, x := range j.inputs[:own] {
					first, last = min(first, x.first), max(last, x.last)
				}
				for _, x := range j.inputs[own:] {
					if x.Level != j.level || x.last < first || x.first > last {
						t.Fatalf("round %d: %s to %s does not overlap %s to %s", round, x.first, x.last, first, last)
					}
				}
			}
			if err := j.Run(); err != nil {
				t.Fatal(err)
			}
			if !j.Flush() {
				for i, x := range j.outputs {
					if x.Size > opts.TableSize+blockSize || i < len(j.outputs)-1 && x.Size < opts.TableSize {
						t.Fatalf("merged table %d of %d has %d bytes", i, len(j.outputs), x.Size)
					}
				}
			}
			tree.Install(j)
		}
		limit := opts.Level1Size
		for n := 1; n < maxLevel; n++ {
			var size int64
			for _, x := range tree.cur.levels[n] {
				size += x.Size
			}
			if size > limit {
				t.Fatalf("level %d has %d bytes, limit %d", n, size, limit)
			}
			limit *= 10
		}
	}
	if len(tree.cur.levels[2]) == 0 || len(tree.cur.levels[3]) == 0 {
		t.Fatalf("tables %v do not fill level 3", tree.List())
	}
	// The merges of level 1 go through all keys in turn.
	wraps := 0
	for i := 1; i < len(cursors); i++ {
		if cursors[i] <= cursors[i-1] {
			wraps++
		}
	}
	if wraps == 0 || wraps > len(cursors)/3 {
		t.Errorf("%d merges of level 1 start again %d times", len(cursors), wraps)
	}
}

// The deepest level has no limit.
func TestDeepestLevel(t *testing.T) {
	tree := openTree(t, disk.NewSim(), nil, Options{MemtableSize: 1, TableSize: 1000, Level1Size: 1})
	for i := range 3000 {
		tree.Put(fmt.Sprintf("k%06d", i), []byte(bigValue(i, 500)), uint64(i+1))
		if i%100 == 99 {
			tree.Freeze()
			runJobs(t, tree)
		}
	}
	if n := len(tree.cur.levels[maxLevel]); n == 0 {
		t.Fatalf("no table in the deepest level: %v", tree.List())
	}
	v := tree.View(3000)
	defer v.Release()
	n := 0
	if err := v.Scan("", func(string, []byte) bool { n++; return true }); err != nil || n != 3000 {
		t.Errorf("%d keys, %v", n, err)
	}
}

// A delete marker stays exactly as long as an older version can be below it.
func TestHasOlder(t *testing.T) {
	x := func(level int, first, last string) *table {
		return &table{Table: Table{Level: level}, first: first, last: last}
	}
	v := newVersion([]*table{x(0, "a", "z"), x(1, "b", "d"), x(2, "f", "h"), x(3, "k", "m")})
	merge, flush := &Job{level: 2, deeper: v}, &Job{level: 0, deeper: v, mem: newMemtable()}
	deep := &Job{level: 1, deeper: v}
	for _, tc := range []struct {
		j    *Job
		key  string
		want bool
	}{
		{merge, "b", false}, {merge, "f", false}, {merge, "k", true}, {merge, "l", true}, {merge, "m", true},
		{merge, "j", false}, {merge, "n", false},
		{deep, "c", false}, {deep, "f", true}, {deep, "i", false},
		{flush, "a", true}, {flush, "zz", false},
	} {
		if got := tc.j.hasOlder(tc.key); got != tc.want {
			t.Errorf("job to level %d, flush %v, key %s: %v", tc.j.level, tc.j.mem != nil, tc.key, got)
		}
	}
}
