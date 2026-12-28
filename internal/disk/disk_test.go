package disk

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func write(t *testing.T, fs FS, name string, off int64, data string) File {
	t.Helper()
	f, err := fs.OpenWrite(name)
	if errors.Is(err, os.ErrNotExist) {
		f, err = fs.Create(name)
	}
	if err != nil {
		t.Fatal(err)
	}
	if n, err := f.WriteAt([]byte(data), off); err != nil || n != len(data) {
		t.Fatalf("write = %d, %v", n, err)
	}
	return f
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func content(t *testing.T, fs FS, name string) string {
	t.Helper()
	r, err := fs.Open(name)
	must(t, err)
	b, err := io.ReadAll(r)
	must(t, errors.Join(err, r.Close()))
	return string(b)
}

// Both directories must behave the same while nothing fails.
func TestSameBehavior(t *testing.T) {
	real, err := OS(t.TempDir() + "/new")
	must(t, err)
	for name, fs := range map[string]FS{"os": real, "sim": NewSim()} {
		t.Run(name, func(t *testing.T) {
			big := strings.Repeat("x", 3*pageSize)
			f := write(t, fs, "b", 0, big)
			must(t, f.Sync())
			must(t, f.Close())
			must(t, write(t, fs, "b", 5000, "yy").Close())
			want := big[:5000] + "yy" + big[5002:]
			if got := content(t, fs, "b"); got != want {
				t.Errorf("content after a write at an offset is wrong, length %d", len(got))
			}
			if got, err := fs.ReadDisk("b"); err != nil || string(got) != want {
				t.Errorf("ReadDisk: length %d, %v", len(got), err)
			}
			must(t, write(t, fs, "a", 3, "z").Close())
			if got, err := fs.ReadDisk("a"); err != nil || string(got) != "\x00\x00\x00z" {
				t.Errorf("ReadDisk of a short file = %q, %v", got, err)
			}
			f, err := fs.Create("a")
			must(t, err)
			must(t, f.Close())
			if got, err := fs.ReadDisk("a"); err != nil || len(got) != 0 {
				t.Errorf("Create did not empty the file: %q, %v", got, err)
			}
			must(t, fs.Rename("a", "c"))
			must(t, fs.SyncDir())
			if got, err := fs.List(); err != nil || !slices.Equal(got, []string{"b", "c"}) {
				t.Errorf("List = %v, %v", got, err)
			}
			must(t, fs.Remove("b"))
			for op, err := range map[string]error{
				"remove": fs.Remove("b"), "rename": fs.Rename("b", "d"),
				"open": second(fs.Open("b")), "write": second(fs.OpenWrite("b")), "read": second(fs.ReadDisk("b")),
			} {
				if !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s of a missing file: %v", op, err)
				}
			}
		})
	}
}

func second[T any](_ T, err error) error { return err }

func TestPowerLossKeepsWhatIsSynced(t *testing.T) {
	s := NewSim()
	f := write(t, s, "a", 0, strings.Repeat("a", 2*SectorSize))
	must(t, f.Sync())
	must(t, s.SyncDir())
	write(t, s, "a", 0, "bb")
	must(t, s.Rename("a", "a2"))
	write(t, s, "new", 0, "n")

	after := s.PowerLoss(nil)
	if names, _ := after.List(); !slices.Equal(names, []string{"a"}) {
		t.Errorf("names = %v, want only the synced one", names)
	}
	if got := content(t, after, "a"); got != strings.Repeat("a", 2*SectorSize) {
		t.Errorf("content = %.10q (%d bytes), want what was synced", got, len(got))
	}
	if _, err := f.WriteAt([]byte("x"), 0); !errors.Is(err, ErrPower) {
		t.Errorf("write after the power loss: %v", err)
	}
	if err := errors.Join(second(s.List()), second(s.Create("x"))); !errors.Is(err, ErrPower) {
		t.Errorf("the old directory still works: %v", err)
	}
}

// Every combination of sectors and names that were not synced must be possible.
func TestPowerLossKeepsAnySubset(t *testing.T) {
	seen := map[string]bool{}
	for seed := range uint64(300) {
		s := NewSim()
		must(t, write(t, s, "a", 0, "").Sync())
		must(t, s.SyncDir())
		write(t, s, "a", 0, strings.Repeat("x", 2*SectorSize))
		write(t, s, "b", 0, "")
		after := s.PowerLoss(rand.New(rand.NewPCG(seed, 0)))
		got := content(t, after, "a")
		key := ""
		for i := range 2 {
			sec := sector([]byte(got), i)
			key += map[bool]string{true: "x", false: "-"}[bytes.Contains(sec, []byte("x"))]
		}
		names, _ := after.List()
		seen[key+strings.Join(names, "")] = true
	}
	if len(seen) != 8 {
		t.Errorf("%d outcomes, want 8 (2 sectors and 1 name): %v", len(seen), seen)
	}
}

func TestPowerOffDuringAnOperation(t *testing.T) {
	s := NewSim()
	f := write(t, s, "a", 0, strings.Repeat("a", 2*SectorSize)) // operations 1 and 2
	must(t, f.Sync())
	must(t, s.SyncDir())
	if s.Ops() != 4 {
		t.Fatalf("%d operations, want 4", s.Ops())
	}
	s.PowerOffAt = 5
	if _, err := f.WriteAt([]byte(strings.Repeat("b", 2*SectorSize)), 0); !errors.Is(err, ErrPower) {
		t.Fatalf("write = %v", err)
	}
	if err := f.Sync(); !errors.Is(err, ErrPower) {
		t.Fatalf("sync = %v", err)
	}
	seen := map[string]bool{}
	for seed := range uint64(50) {
		got := content(t, s.PowerLoss(rand.New(rand.NewPCG(seed, 0))), "a")
		seen[got[:1]+got[SectorSize:SectorSize+1]] = true
	}
	if len(seen) != 4 {
		t.Errorf("outcomes of a cut write: %v, want aa, ab, ba, bb", seen)
	}
}

// After a failed sync the data is visible and a second sync succeeds, but the
// data never gets to the disk.
func TestFailedSync(t *testing.T) {
	s := NewSim()
	f := write(t, s, "a", 0, "old")
	must(t, f.Sync())
	must(t, s.SyncDir())
	s.FailSyncAt = s.Ops() + 2
	write(t, s, "a", 0, "new")
	if err := f.Sync(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("sync = %v, want an I/O error", err)
	}
	must(t, f.Sync())
	r := s.Restart()
	if got := content(t, r, "a"); got != "new" {
		t.Errorf("page cache = %q, want new", got)
	}
	if got, _ := r.ReadDisk("a"); string(got) != "old" {
		t.Errorf("disk = %q, want old", got)
	}
	if got := content(t, r.PowerLoss(rand.New(rand.NewPCG(1, 1))), "a"); got != "old" {
		t.Errorf("after a power loss = %q, want old", got)
	}
	r2 := NewSim()
	r2.FailSyncAt = 1
	if err := r2.SyncDir(); !errors.Is(err, ErrSync) {
		t.Errorf("SyncDir = %v", err)
	}
}

func TestFullDisk(t *testing.T) {
	s := NewSim()
	s.Capacity = 10
	f := write(t, s, "a", 0, "12345678")
	if _, err := f.WriteAt([]byte("123"), 8); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("write = %v, want no space", err)
	}
	if _, err := f.WriteAt([]byte("1234"), 0); err != nil {
		t.Errorf("write in place on a full disk: %v", err)
	}
	must(t, s.Remove("a"))
	write(t, s, "b", 0, "1234567890")
}

func TestRemoveBeside(t *testing.T) {
	s := NewSim()
	write(t, s, "a", 0, "1")
	write(t, s, "b", 0, "2")
	var later []func()
	fs := RemoveBeside(s, func(f func()) { later = append(later, f) })
	must(t, fs.Remove("a"))
	if got := content(t, fs, "a"); got != "1" || len(later) != 1 {
		t.Fatalf("content = %q with %d jobs, want that the file is still there", got, len(later))
	}
	later[0]()
	if names, err := fs.List(); err != nil || !slices.Equal(names, []string{"b"}) {
		t.Errorf("files = %v, %v", names, err)
	}
}

func TestInSteps(t *testing.T) {
	var want []byte
	for _, last := range []bool{false, true} {
		s := NewSim()
		f, err := s.Create("a")
		must(t, errors.Join(err, s.SyncDir()))
		big := InSteps(f, 0)
		want = nil
		for i, n := range []int{100, StepSize, 3 * StepSize, StepSize - 100, 7} {
			p := bytes.Repeat([]byte{byte('a' + i)}, n)
			if got, err := big.WriteAt(p, int64(len(want))); got != n || err != nil {
				t.Fatalf("write %d = %d, %v", i, got, err)
			}
			want = append(want, p...)
		}
		durable := want[:5*StepSize] // 5 steps are full, and 7 bytes wait for the caller
		if last {
			must(t, big.Sync())
			durable = want
		}
		if s.LargestSync != StepSize {
			t.Errorf("one sync had %d bytes, want %d", s.LargestSync, StepSize)
		}
		if got := content(t, s.PowerLoss(nil), "a"); got != string(durable) {
			t.Errorf("%d bytes are durable, want %d", len(got), len(durable))
		}
	}
	// A failed step is an error of the write, and an error says how far it came.
	s := NewSim()
	f, err := s.Create("a")
	must(t, err)
	s.FailSyncAt = s.Ops() + 2
	if n, err := InSteps(f, 0).WriteAt(want, 0); n != StepSize || !errors.Is(err, ErrSync) {
		t.Errorf("write with a failed sync = %d, %v", n, err)
	}
	s.Capacity = StepSize + 10
	if n, err := InSteps(f, 0).WriteAt(want, 0); n != StepSize || !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("write on a full disk = %d, %v", n, err)
	}
}

func TestChange(t *testing.T) {
	s := NewSim()
	write(t, s, "a", 0, "abc")
	must(t, s.Change("a", func(b []byte) []byte { b[1] = 'X'; return b }))
	if got := content(t, s.PowerLoss(nil), "a"); got != "aXc" {
		t.Errorf("content = %q", got)
	}
}

func TestLock(t *testing.T) {
	dir := t.TempDir() + "/new"
	first, err := Lock(dir, 0)
	must(t, err)
	start := time.Now()
	if _, err := Lock(dir, 30*time.Millisecond); !errors.Is(err, ErrLocked) {
		t.Fatalf("second lock: %v", err)
	}
	if d := time.Since(start); d < 30*time.Millisecond || d > 5*time.Second {
		t.Errorf("the second lock waited %v, want 30ms", d)
	}
	if _, err := Lock(dir, 0); !errors.Is(err, ErrLocked) {
		t.Fatalf("lock with no wait: %v", err)
	}
	time.AfterFunc(20*time.Millisecond, func() { _ = first.Close() })
	second, err := Lock(dir, 10*time.Second)
	must(t, err)
	must(t, second.Close())
	must(t, os.WriteFile(dir+"/file", nil, 0o600))
	if _, err := Lock(dir+"/file", time.Minute); err == nil || errors.Is(err, ErrLocked) {
		t.Errorf("lock in a file: %v", err)
	}
}

type slowSync struct{ File }

func (s slowSync) Sync() error {
	time.Sleep(2 * time.Millisecond)
	return s.File.Sync()
}

// Between two steps the disk is free for others.
func TestInStepsRests(t *testing.T) {
	f, err := NewSim().Create("a")
	must(t, err)
	const steps = 5
	for _, rest := range []float64{0, 1, 3} {
		begin := time.Now()
		_, err := InSteps(slowSync{f}, rest).WriteAt(make([]byte, steps*StepSize), 0)
		must(t, err)
		if least := time.Duration((1 + rest) * steps * 2 * float64(time.Millisecond)); time.Since(begin) < least {
			t.Errorf("rest %v: %d steps in %v, want %v or more", rest, steps, time.Since(begin), least)
		}
	}
}
