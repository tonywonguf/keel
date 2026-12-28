package wal

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
)

// Small segments, so that a short test fills several of them. Work that runs
// in the background in production runs at once, so each run is the same.
var small = Options{SegmentSize: 4 * blockSize, Go: func(f func()) { f() }}

func state(term, vote, commit uint64) *pb.HardState {
	return &pb.HardState{Term: new(term), Vote: new(vote), Commit: new(commit)}
}

// entries returns entries first to last of one term. The data tells which
// save wrote them.
func entries(term, first, last uint64, data string) []*pb.Entry {
	var out []*pb.Entry
	for i := first; i <= last; i++ {
		out = append(out, &pb.Entry{Term: new(term), Index: new(i), Type: pb.EntryNormal.Enum(), Data: fmt.Appendf(nil, "%s-%d", data, i)})
	}
	return out
}

// script is a member's life: elections, replaced entries, snapshots of its own
// and from a leader, a frame with zero sectors in it, a frame larger than a
// segment.
func script() []Save {
	zeros := strings.Repeat("\x00", 3*disk.SectorSize)
	huge := strings.Repeat("h", 5*blockSize)
	return []Save{
		{State: state(1, 0, 3), Entries: entries(1, 1, 3, "boot")},
		{State: state(2, 1, 3)},
		{Entries: entries(2, 4, 9, "a")},
		{State: state(2, 1, 6), Entries: entries(2, 10, 12, zeros)},
		{State: state(3, 2, 6)},
		{State: state(3, 2, 8), Entries: entries(3, 9, 10, "replaces")},
		{Entries: entries(3, 11, 20, strings.Repeat("b", 900))},
		{State: state(3, 2, 18), Mark: &Mark{Index: 15, Term: 3, Data: "files"}},
		{Entries: entries(3, 21, 22, huge)},
		{Entries: entries(3, 23, 30, strings.Repeat("c", 900))},
		{Mark: &Mark{Index: 18, Term: 3}},
		{Mark: &Mark{Index: 18, Term: 3, Data: "merged"}, Entries: entries(3, 31, 31, "d")},
		{State: state(5, 0, 40), Mark: &Mark{Index: 40, Term: 5, Received: true}},
		{Entries: entries(5, 41, 44, "e")},
		{State: state(5, 0, 25), Mark: &Mark{Index: 27, Term: 5, Received: true}, Entries: entries(5, 28, 33, "f")},
		{State: state(6, 3, 33)},
		{Entries: entries(6, 34, 36, "last")},
	}
}

// expect is the reference: the state after each number of saves.
func expect(saves []Save) []State {
	out := []State{{HardState: &pb.HardState{}}}
	for _, s := range saves {
		old := out[len(out)-1]
		st := State{HardState: old.HardState, Mark: old.Mark, Entries: slices.Clone(old.Entries)}
		if s.State != nil {
			st.HardState = s.State
		}
		if s.Mark != nil {
			st.Mark = *s.Mark
			st.Entries = slices.DeleteFunc(st.Entries, func(e *pb.Entry) bool { return s.Mark.Received || e.GetIndex() <= s.Mark.Index })
		}
		if len(s.Entries) > 0 {
			st.Entries = slices.DeleteFunc(st.Entries, func(e *pb.Entry) bool { return e.GetIndex() >= s.Entries[0].GetIndex() })
			st.Entries = append(st.Entries, s.Entries...)
		}
		out = append(out, st)
	}
	return out
}

func same(a, b State) bool {
	ha, hb := proto.Clone(a.HardState).(*pb.HardState), proto.Clone(b.HardState).(*pb.HardState)
	ha.Commit, hb.Commit = new(max(ha.GetCommit(), a.Mark.Index)), new(max(hb.GetCommit(), b.Mark.Index))
	ha.Term, hb.Term = new(ha.GetTerm()), new(hb.GetTerm())
	ha.Vote, hb.Vote = new(ha.GetVote()), new(hb.GetVote())
	return proto.Equal(ha, hb) && a.Mark == b.Mark &&
		slices.EqualFunc(a.Entries, b.Entries, func(x, y *pb.Entry) bool { return proto.Equal(x, y) })
}

func (s State) String() string {
	out := fmt.Sprintf("term %d vote %d commit %d mark %+v entries", s.HardState.GetTerm(), s.HardState.GetVote(), s.HardState.GetCommit(), s.Mark)
	for _, e := range s.Entries {
		out += fmt.Sprintf(" %d/%d:%.4q", e.GetIndex(), e.GetTerm(), e.GetData())
	}
	return out
}

func open(t *testing.T, fs disk.FS) (*Log, State) {
	t.Helper()
	l, st, err := Open(fs, small)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return l, st
}

// run opens the log and does the saves until one fails. It returns how many
// were confirmed.
func run(fs disk.FS, saves []Save) (int, error) {
	l, _, err := Open(fs, small)
	if err != nil {
		return 0, err
	}
	for i, s := range saves {
		if err := l.Save(s); err != nil {
			return i, err
		}
	}
	return len(saves), nil
}

// written returns a directory with the complete script in it.
func written(t *testing.T) *disk.Sim {
	t.Helper()
	fs := disk.NewSim()
	if _, err := run(fs, script()); err != nil {
		t.Fatal(err)
	}
	return fs
}

// checkGoesOn opens fs, which must have the state after done or done+1 saves,
// does the other saves and opens it again.
func checkGoesOn(t *testing.T, fs *disk.Sim, done int, what string) {
	t.Helper()
	saves, want := script(), expect(script())
	l, st, err := Open(fs, small)
	if err != nil {
		t.Fatalf("%s: %d saves were confirmed, open: %v", what, done, err)
	}
	if !same(st, want[done]) {
		if done++; done >= len(want) || !same(st, want[done]) {
			t.Fatalf("%s: got  %v\nwant %v", what, st, want[done-1])
		}
	}
	for _, s := range saves[done:] {
		if err := l.Save(s); err != nil {
			t.Fatalf("%s: save after the restart: %v", what, err)
		}
	}
	if _, st, err := Open(fs.PowerLoss(nil), small); err != nil || !same(st, want[len(saves)]) {
		t.Fatalf("%s: second restart: %v %v", what, st, err)
	}
}

func TestOpenReturnsWhatWasSaved(t *testing.T) {
	want := expect(script())
	fs := disk.NewSim()
	for i, s := range script() {
		l, st := open(t, fs)
		if !same(st, want[i]) {
			t.Fatalf("after %d saves:\ngot  %v\nwant %v", i, st, want[i])
		}
		if st.Empty() != (i == 0) {
			t.Errorf("after %d saves: Empty = %v", i, st.Empty())
		}
		if err := errors.Join(l.Save(s), l.Close()); err != nil {
			t.Fatal(err)
		}
	}
	if _, st := open(t, fs); !same(st, want[len(want)-1]) {
		t.Errorf("at the end:\ngot  %v\nwant %v", st, want[len(want)-1])
	}
}

// The power goes at each single disk operation. What is not synced is there or
// not, in many combinations.
func TestPowerLossAtEveryOperation(t *testing.T) {
	total := written(t).Ops()
	if total < 60 {
		t.Fatalf("the script has only %d operations", total)
	}
	for op := 1; op <= total; op++ {
		for seed := range uint64(20) {
			fs := disk.NewSim()
			fs.PowerOffAt = op
			done, err := run(fs, script())
			if op < total && err == nil {
				t.Fatalf("operation %d: no error", op)
			}
			rnd := rand.New(rand.NewPCG(seed, uint64(op)))
			if seed == 0 {
				rnd = nil
			}
			checkGoesOn(t, fs.PowerLoss(rnd), done, fmt.Sprintf("power off at operation %d, seed %d", op, seed))
		}
	}
}

// Power goes a second time while the first restart repairs the log.
func TestPowerLossDuringOpen(t *testing.T) {
	total := written(t).Ops()
	for op := 1; op <= total; op += 3 {
		for seed := range uint64(6) {
			for second := 1; second <= 4; second++ {
				rnd := rand.New(rand.NewPCG(seed, uint64(op)))
				fs := disk.NewSim()
				fs.PowerOffAt = op
				done, _ := run(fs, script())
				fs = fs.PowerLoss(rnd)
				before, _, err := Open(fs.Restart(), small)
				_ = before
				if err != nil {
					t.Fatal(err)
				}
				fs.PowerOffAt = second
				_, _, _ = Open(fs, small)
				checkGoesOn(t, fs.PowerLoss(rnd), done, fmt.Sprintf("power off at operations %d and %d, seed %d", op, second, seed))
			}
		}
	}
}

// Only the process dies. What it wrote is readable but maybe not durable, so
// Open must make durable what it returns.
func TestProcessCrashThenPowerLoss(t *testing.T) {
	total := written(t).Ops()
	for op := 1; op <= total; op++ {
		fs := disk.NewSim()
		fs.PowerOffAt = op
		done, _ := run(fs, script())
		fs = fs.Restart()
		_, st := open(t, fs)
		fs = fs.PowerLoss(nil)
		if _, again := open(t, fs); !same(st, again) {
			t.Fatalf("operation %d: Open returned\n%v\nand after a power loss\n%v", op, st, again)
		}
		checkGoesOn(t, fs, done, fmt.Sprintf("process crash at operation %d", op))
	}
}

// After a failed sync nothing more is confirmed, although the next sync would
// succeed, and the restart does not trust the page cache.
func TestSyncErrorIsFinal(t *testing.T) {
	total := written(t).Ops()
	failed := 0
	for op := 1; op <= total; op++ {
		fs := disk.NewSim()
		fs.FailSyncAt = op
		l, _, err := Open(fs, small)
		done := 0
		if err == nil {
			for _, s := range script() {
				if err = l.Save(s); err != nil {
					break
				}
				done++
			}
		}
		if err == nil {
			continue // the operation was not a sync
		}
		failed++
		if !errors.Is(err, disk.ErrSync) {
			t.Fatalf("operation %d: %v", op, err)
		}
		if l != nil {
			if err := l.Save(Save{State: state(9, 9, 0)}); !errors.Is(err, ErrFailed) {
				t.Fatalf("operation %d: a save after the failure = %v", op, err)
			}
			if l.Err() == nil {
				t.Fatalf("operation %d: Err is nil after the failure", op)
			}
		}
		fs = fs.Restart()
		_, st := open(t, fs)
		fs = fs.PowerLoss(nil)
		if _, again := open(t, fs); !same(st, again) {
			t.Fatalf("operation %d: Open returned data that is not on the disk\n%v\n%v", op, st, again)
		}
		checkGoesOn(t, fs, done, fmt.Sprintf("sync error at operation %d", op))
	}
	if failed < 30 {
		t.Errorf("only %d syncs failed", failed)
	}
}

// used returns for each segment the end of the last frame.
func used(t *testing.T, fs *disk.Sim) map[string]int {
	t.Helper()
	names, err := fs.List()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for _, name := range names {
		b, err := fs.ReadDisk(name)
		if err != nil {
			t.Fatal(err)
		}
		off := 0
		for {
			h, _, ok := parseFrame(b[off:])
			if !ok {
				break
			}
			off += h.size
		}
		if off > 0 {
			out[name] = off
		}
	}
	return out
}

// Flip each single bit of the used part. The start must return everything or
// refuse. It must never return less.
func TestEveryBitFlip(t *testing.T) {
	saves := []Save{
		{State: state(1, 1, 0), Entries: entries(1, 1, 4, "a")},
		{State: state(1, 1, 4), Entries: entries(1, 5, 5, strings.Repeat("\x00", 2*disk.SectorSize))},
		{State: state(1, 1, 5), Entries: entries(1, 6, 7, "c")},
	}
	base := disk.NewSim()
	if _, err := run(base, saves); err != nil {
		t.Fatal(err)
	}
	flips := 0
	for name, end := range used(t, base) {
		for bit := range end * 8 {
			if testing.Short() && bit%7 != 0 {
				continue
			}
			flips++
			fs := base.Restart()
			if err := fs.Change(name, func(b []byte) []byte { b[bit/8] ^= 1 << (bit % 8); return b }); err != nil {
				t.Fatal(err)
			}
			if _, _, err := Open(fs, small); !errors.Is(err, ErrDamaged) {
				t.Fatalf("bit %d of %s: err = %v, want damaged", bit, name, err)
			}
		}
	}
	t.Logf("%d flips, all found", flips)
}

// A sector that reads as zeros is damage, except in the last frame: there one
// member cannot tell it from a torn write (known limit). Then exactly that
// frame is gone.
func TestEveryZeroedSector(t *testing.T) {
	base := written(t)
	want := expect(script())
	all, butLast := want[len(want)-1], want[len(want)-2]
	refused, dropped, total := 0, 0, 0
	for name, end := range used(t, base) {
		for sec := range end / disk.SectorSize {
			total++
			fs := base.Restart()
			if err := fs.Change(name, func(b []byte) []byte { clear(b[sec*disk.SectorSize:][:disk.SectorSize]); return b }); err != nil {
				t.Fatal(err)
			}
			_, st, err := Open(fs, small)
			switch {
			case errors.Is(err, ErrDamaged):
				refused++
			case err != nil:
				t.Fatal(err)
			case same(st, butLast):
				dropped++
			case !same(st, all):
				t.Fatalf("%s sector %d: silent loss: %v", name, sec, st)
			}
		}
	}
	if perFrame := blockSize / disk.SectorSize; dropped != perFrame || refused != total-perFrame || refused == 0 {
		t.Errorf("%d sectors: %d refused, %d times the last frame dropped, want %d", total, refused, dropped, perFrame)
	}
}

func TestDamagedFiles(t *testing.T) {
	type change struct {
		name string
		do   func(t *testing.T, fs *disk.Sim, segments []string)
		want string // part of the error
	}
	edit := func(i int, f func(b []byte) []byte) func(*testing.T, *disk.Sim, []string) {
		return func(t *testing.T, fs *disk.Sim, segments []string) {
			if err := fs.Change(segments[i], f); err != nil {
				t.Fatal(err)
			}
		}
	}
	remove := func(i int) func(*testing.T, *disk.Sim, []string) {
		return func(t *testing.T, fs *disk.Sim, segments []string) {
			if err := fs.Remove(segments[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, c := range []change{
		{"oldest segment is missing", remove(0), segmentName(1) + " is missing"},
		{"middle segment is missing", remove(1), segmentName(2) + " is missing"},
		{"oldest segment is empty", edit(0, func(b []byte) []byte { return nil }), "but frame 6 was written"},
		{"oldest segment is zero", edit(0, func(b []byte) []byte { clear(b); return b }), "but frame 6 was written"},
		{"middle segment is zero", edit(1, func(b []byte) []byte { clear(b); return b }), "frame 9 follows frame 4"},
		{"oldest segment is cut", edit(0, func(b []byte) []byte { return b[:blockSize+100] }), "data behind the end"},
		{"garbage directly behind the last frame", edit(2, func(b []byte) []byte { b[blockSize] = 1; return b }), "header is wrong"},
		{"garbage in the prepared segment", edit(3, func(b []byte) []byte { b[0] = 1; return b }), "header is wrong"},
		{"first frame is there two times", edit(2, func(b []byte) []byte { copy(b[blockSize:], b[:blockSize]); return b }), "frame 9 follows frame 9"},
	} {
		t.Run(c.name, func(t *testing.T) {
			fs := disk.NewSim()
			var saves []Save
			for i := uint64(1); i <= 9; i++ { // 4 frames in each segment
				saves = append(saves, Save{State: state(1, 1, i), Entries: entries(1, i, i, "x")})
			}
			if _, err := run(fs, saves); err != nil {
				t.Fatal(err)
			}
			segments, _ := fs.List()
			if len(segments) != 4 {
				t.Fatalf("segments %v, want 3 and a prepared one", segments)
			}
			c.do(t, fs, segments)
			before := fs.Ops()
			if _, st, err := Open(fs, small); !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want %q, state %v", err, c.want, st)
			}
			if fs.Ops() != before {
				t.Error("Open changed a damaged log")
			}
		})
	}
}

// Data behind an empty header sector looks like a torn write. Nothing there was
// ever confirmed, so it is dropped and the log is complete.
func TestTornWriteWithoutHeader(t *testing.T) {
	saves := script()[:1]
	for _, name := range []string{segmentName(1), segmentName(2)} {
		fs := disk.NewSim()
		if _, err := run(fs, saves); err != nil {
			t.Fatal(err)
		}
		if err := fs.Change(name, func(b []byte) []byte { b[len(b)-1] = 1; return b }); err != nil {
			t.Fatal(err)
		}
		if _, st := open(t, fs); !same(st, expect(saves)[1]) {
			t.Errorf("%s: state = %v", name, st)
		}
		if b, err := fs.ReadDisk(name); err != nil || b[len(b)-1] != 0 {
			t.Errorf("%s: the garbage is still there (%v)", name, err)
		}
	}
}

// The parts of the log must fit together.
func TestContradictions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		saves []Save
	}{
		{"commit above the last entry", []Save{{State: state(1, 1, 4), Entries: entries(1, 1, 3, "a")}}},
		{"gap between entries", []Save{{Entries: entries(1, 1, 3, "a")}, {Entries: entries(1, 5, 5, "a")}}},
		{"gap behind the snapshot", []Save{{Mark: &Mark{Index: 5, Term: 1, Received: true}, Entries: entries(1, 7, 7, "a")}}},
		{"log starts late", []Save{{Entries: entries(1, 2, 3, "a")}}},
		{"snapshot of another term", []Save{{Entries: entries(1, 1, 3, "a")}, {Mark: &Mark{Index: 2, Term: 2}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := disk.NewSim()
			if _, err := run(fs, tc.saves); err != nil {
				t.Fatal(err)
			}
			if _, st, err := Open(fs, small); !errors.Is(err, ErrDamaged) {
				t.Errorf("err = %v, state %v", err, st)
			}
		})
	}
}

// Raft does not save a commit index alone. A snapshot at 5 proves that 5 was
// committed, also when the saved commit index is 3.
func TestCommitIndexIsAtLeastTheMark(t *testing.T) {
	fs := disk.NewSim()
	if _, err := run(fs, []Save{{State: state(1, 1, 3), Entries: entries(1, 1, 6, "a")}, {Mark: &Mark{Index: 5, Term: 1}}}); err != nil {
		t.Fatal(err)
	}
	l, st := open(t, fs)
	if st.HardState.GetCommit() != 5 || len(st.Entries) != 1 {
		t.Errorf("state = %v, want commit 5 and entry 6", st)
	}
	if err := l.Save(Save{Mark: &Mark{Index: 6, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, st := open(t, fs); st.HardState.GetCommit() != 6 || len(st.Entries) != 0 {
		t.Errorf("state = %v, want commit 6 and no entries", st)
	}
}

// Several saves in one call share one sync, and are all or nothing.
func TestSavesShareOneSync(t *testing.T) {
	fs := disk.NewSim()
	l, _ := open(t, fs)
	before := fs.Ops()
	if err := l.Save(script()[:6]...); err != nil {
		t.Fatal(err)
	}
	if n := fs.Ops() - before; n != 2 {
		t.Errorf("%d operations, want one write and one sync", n)
	}
	if _, st := open(t, fs.PowerLoss(nil)); !same(st, expect(script())[6]) {
		t.Errorf("state = %v", st)
	}
}

// The next segment is prepared beside the writes of the clients. A sync of the
// whole segment would hold up their syncs.
func TestSegmentIsPreparedInSteps(t *testing.T) {
	fs := disk.NewSim()
	l, _, err := Open(fs, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if fs.LargestSync != disk.StepSize {
		t.Errorf("one sync had %d bytes, want %d", fs.LargestSync, disk.StepSize)
	}
}

func TestOldSegmentsAreDeleted(t *testing.T) {
	fs := written(t)
	names, _ := fs.List()
	// The last marks are in the last segments: at most those and a spare stay.
	if len(names) > 4 || slices.Contains(names, segmentName(1)) {
		t.Errorf("segments = %v", names)
	}
	// An own snapshot keeps the entries behind it.
	fs = disk.NewSim()
	l, _ := open(t, fs)
	for i := uint64(1); i <= 12; i++ {
		if err := l.Save(Save{Entries: entries(1, i, i, "x")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Save(Save{Mark: &Mark{Index: 6, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	names, _ = fs.List()
	if want := []string{segmentName(2), segmentName(3), segmentName(4), segmentName(5)}; !slices.Equal(names, want) {
		t.Errorf("segments = %v, want %v", names, want)
	}
}

// Elections alone can fill a segment. It has no entry, but without a mark it
// is still part of the log.
func TestSegmentWithoutEntriesStays(t *testing.T) {
	fs := disk.NewSim()
	l, _ := open(t, fs)
	for term := uint64(1); term <= 5; term++ {
		if err := l.Save(Save{State: state(term, 1, 0)}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if _, st := open(t, fs); st.HardState.GetTerm() != 5 {
			t.Errorf("state = %v, want term 5", st)
		}
	}
}

// A full disk must not lose anything and must not stop the member for ever.
func TestFullDisk(t *testing.T) {
	fs := disk.NewSim()
	fs.Capacity = 7 * small.SegmentSize / 2
	filler, err := fs.Create("filler")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := filler.WriteAt(make([]byte, 2*small.SegmentSize), 0); err != nil {
		t.Fatal(err)
	}
	l, _, err := Open(fs, Options{SegmentSize: small.SegmentSize, Retry: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "no space", l.NoSpace)
	for i := uint64(1); i <= 4; i++ { // the rest of the first segment
		if err := l.Save(Save{Entries: entries(1, i, i, "x")}); err != nil {
			t.Fatal(err)
		}
	}
	saved := make(chan error, 1)
	go func() { saved <- l.Save(Save{Entries: entries(1, 5, 5, "x")}) }()
	select {
	case err := <-saved:
		t.Fatalf("a save with no room returned %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := fs.Remove("filler"); err != nil {
		t.Fatal(err)
	}
	if err := <-saved; err != nil {
		t.Fatal(err)
	}
	waitFor(t, "space", func() bool { return !l.NoSpace() })
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, st := open(t, fs); len(st.Entries) != 5 {
		t.Errorf("state = %v, want 5 entries", st)
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 2000 {
		if ok() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("no %s after 2 s", what)
}

func TestClose(t *testing.T) {
	fs := disk.NewSim()
	fs.Capacity = small.SegmentSize // no room for a second segment
	l, _, err := Open(fs, Options{SegmentSize: small.SegmentSize, Retry: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Save(Save{}); !errors.Is(err, ErrFailed) {
		t.Errorf("save after close = %v", err)
	}
}

// The real file system, with the background work in goroutines.
func TestRealDisk(t *testing.T) {
	fs, err := disk.OS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{SegmentSize: 8 * blockSize}
	var want State
	for round := range uint64(4) {
		l, st, err := Open(fs, opts)
		if err != nil {
			t.Fatal(err)
		}
		if round > 0 && !same(st, want) {
			t.Fatalf("round %d:\ngot  %v\nwant %v", round, st, want)
		}
		var saves []Save
		for i := round*50 + 1; i <= round*50+50; i++ {
			saves = append(saves, Save{State: state(1, 1, i), Entries: entries(1, i, i, "x")})
			if i%20 == 0 {
				saves = append(saves, Save{Mark: &Mark{Index: i - 5, Term: 1}})
			}
		}
		for _, s := range saves {
			if err := l.Save(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		all := expect(saves)
		want = all[len(all)-1]
	}
	names, _ := fs.List()
	if len(names) > 8 || !strings.HasPrefix(names[0], "wal-") || names[0] == segmentName(1) {
		t.Errorf("files = %v", names)
	}
}

func BenchmarkSave(b *testing.B) {
	dir := b.TempDir()
	if d := os.Getenv("WAL_BENCH_DIR"); d != "" {
		dir = d
	}
	fs, err := disk.OS(dir)
	if err != nil {
		b.Fatal(err)
	}
	l, _, err := Open(fs, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	s := Save{State: state(1, 1, 0), Entries: entries(1, 1, 1, strings.Repeat("x", 256))}
	for b.Loop() {
		if err := l.Save(s); err != nil {
			b.Fatal(err)
		}
	}
}
