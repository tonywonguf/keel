package kv

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func ent(index, term uint64, data string) *pb.Entry {
	return &pb.Entry{Index: new(index), Term: new(term), Type: pb.EntryNormal.Enum(), Data: []byte(data)}
}

func hs(term, vote, commit uint64) *pb.HardState {
	return &pb.HardState{Term: new(term), Vote: new(vote), Commit: new(commit)}
}

func snapAt(index, term uint64, data string) *pb.Snapshot {
	return &pb.Snapshot{
		Data: []byte(data),
		Metadata: &pb.SnapshotMetadata{
			Index:     new(index),
			Term:      new(term),
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
}

type entKey struct{ index, term uint64 }

func keys(ents []*pb.Entry) []entKey {
	out := make([]entKey, 0, len(ents))
	for _, e := range ents {
		out = append(out, entKey{e.GetIndex(), e.GetTerm()})
	}
	return out
}

func equalKeys(a, b []entKey) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func mustOpen(t *testing.T, dir string) (*WAL, *WALState) {
	t.Helper()
	w, st, err := OpenWAL(dir)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	return w, st
}

// batch is one Save call.
type batch struct {
	hs   *pb.HardState
	ents []*pb.Entry
}

func TestWALReplay(t *testing.T) {
	tests := []struct {
		name     string
		batches  []batch
		snap     *pb.Snapshot
		wantEnts []entKey
		wantHS   *pb.HardState
		wantErr  error
	}{
		{
			name:     "empty",
			wantEnts: []entKey{},
			wantHS:   &pb.HardState{},
		},
		{
			name:     "hardstate and entries",
			batches:  []batch{{hs(1, 1, 0), []*pb.Entry{ent(1, 1, "a"), ent(2, 1, "b")}}, {hs(1, 1, 2), nil}},
			wantEnts: []entKey{{1, 1}, {2, 1}},
			wantHS:   hs(1, 1, 2),
		},
		{
			name: "later record overwrites the tail",
			batches: []batch{
				{nil, []*pb.Entry{ent(1, 1, ""), ent(2, 1, ""), ent(3, 1, ""), ent(4, 1, "")}},
				{hs(2, 2, 2), []*pb.Entry{ent(3, 2, ""), ent(4, 2, "")}},
			},
			wantEnts: []entKey{{1, 1}, {2, 1}, {3, 2}, {4, 2}},
			wantHS:   hs(2, 2, 2),
		},
		{
			name: "overwrite from the first index",
			batches: []batch{
				{nil, []*pb.Entry{ent(1, 1, ""), ent(2, 1, "")}},
				{nil, []*pb.Entry{ent(1, 3, "")}},
			},
			wantEnts: []entKey{{1, 3}},
			wantHS:   &pb.HardState{},
		},
		{
			name:    "gap is corruption",
			batches: []batch{{nil, []*pb.Entry{ent(1, 1, ""), ent(3, 1, "")}}},
			wantErr: ErrCorrupt,
		},
		{
			name:     "entries covered by snapshot are dropped and commit is raised",
			batches:  []batch{{hs(2, 1, 1), []*pb.Entry{ent(1, 1, ""), ent(2, 2, ""), ent(3, 2, ""), ent(4, 2, "")}}},
			snap:     snapAt(2, 2, ""),
			wantEnts: []entKey{{3, 2}, {4, 2}},
			wantHS:   hs(2, 1, 2),
		},
		{
			name:     "tail from a log the snapshot replaced is dropped",
			batches:  []batch{{hs(1, 1, 1), []*pb.Entry{ent(1, 1, ""), ent(2, 1, ""), ent(3, 1, "")}}},
			snap:     snapAt(2, 3, ""),
			wantEnts: []entKey{},
			wantHS:   hs(3, 1, 2),
		},
		{
			name:     "log written right after the snapshot is kept",
			batches:  []batch{{hs(3, 1, 5), []*pb.Entry{ent(6, 3, ""), ent(7, 3, "")}}},
			snap:     snapAt(5, 3, ""),
			wantEnts: []entKey{{6, 3}, {7, 3}},
			wantHS:   hs(3, 1, 5),
		},
		{
			name:    "log that starts after a gap past the snapshot",
			batches: []batch{{nil, []*pb.Entry{ent(9, 3, "")}}},
			snap:    snapAt(5, 3, ""),
			wantErr: ErrCorrupt,
		},
		{
			name:     "snapshot and a WAL with no entries",
			batches:  []batch{{hs(3, 1, 5), nil}},
			snap:     snapAt(5, 3, ""),
			wantEnts: []entKey{},
			wantHS:   hs(3, 1, 5),
		},
		{
			name:     "log that starts at the snapshot index",
			batches:  []batch{{hs(3, 1, 5), []*pb.Entry{ent(5, 3, ""), ent(6, 3, ""), ent(7, 3, "")}}},
			snap:     snapAt(5, 3, ""),
			wantEnts: []entKey{{6, 3}, {7, 3}},
			wantHS:   hs(3, 1, 5),
		},
		{
			name:     "log that starts at the snapshot index with another term",
			batches:  []batch{{hs(2, 1, 4), []*pb.Entry{ent(5, 2, ""), ent(6, 2, "")}}},
			snap:     snapAt(5, 3, ""),
			wantEnts: []entKey{},
			wantHS:   hs(3, 1, 5),
		},
		{
			name:     "empty hardstate is not saved",
			batches:  []batch{{hs(1, 1, 1), []*pb.Entry{ent(1, 1, "")}}, {&pb.HardState{}, nil}},
			wantEnts: []entKey{{1, 1}},
			wantHS:   hs(1, 1, 1),
		},
		{
			name:     "commit past the log is clamped",
			batches:  []batch{{hs(1, 1, 9), []*pb.Entry{ent(1, 1, "")}}},
			wantEnts: []entKey{{1, 1}},
			wantHS:   hs(1, 1, 1),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			w, _ := mustOpen(t, dir)
			for _, b := range tc.batches {
				if err := w.Save(b.hs, b.ents, true); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.snap != nil {
				if err := saveSnapshotFile(dir, tc.snap); err != nil {
					t.Fatal(err)
				}
			}
			w2, st, err := OpenWAL(dir)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer w2.Close()
			if got := keys(st.Entries); !equalKeys(got, tc.wantEnts) {
				t.Errorf("entries = %v, want %v", got, tc.wantEnts)
			}
			if !proto.Equal(st.HardState, tc.wantHS) {
				t.Errorf("hardstate = %v, want %v", st.HardState, tc.wantHS)
			}
			if (tc.snap == nil) != (st.Snapshot == nil) {
				t.Errorf("snapshot = %v, want %v", st.Snapshot, tc.snap)
			}
		})
	}
}

func TestWALEntryDataRoundTrip(t *testing.T) {
	dir := t.TempDir()
	w, st := mustOpen(t, dir)
	if !st.Empty() {
		t.Fatalf("fresh dir not empty: %+v", st)
	}
	want := []*pb.Entry{ent(1, 1, "hello"), ent(2, 1, ""), ent(3, 2, string(make([]byte, 100000)))}
	if err := w.Save(hs(2, 1, 3), want, true); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	w, st = mustOpen(t, dir)
	defer w.Close()
	if st.Empty() {
		t.Fatal("state empty after write")
	}
	for i := range want {
		if !proto.Equal(want[i], st.Entries[i]) {
			t.Fatalf("entry %d = %v, want %v", i, st.Entries[i], want[i])
		}
	}
}

// TestWALTornTail cuts the file at every byte offset inside the last record.
// Each cut must drop only that record, and new writes must follow it cleanly.
func TestWALTornTail(t *testing.T) {
	base := t.TempDir()
	w, _ := mustOpen(t, base)
	if err := w.Save(hs(1, 1, 1), []*pb.Entry{ent(1, 1, "keep")}, true); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	path := filepath.Join(base, walFileName)
	good, _ := os.ReadFile(path)
	w, _ = mustOpen(t, base)
	if err := w.Save(nil, []*pb.Entry{ent(2, 1, "torn-record-payload")}, true); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	full, _ := os.ReadFile(path)

	for cut := len(good) + 1; cut < len(full); cut++ {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, walFileName), full[:cut], 0o640); err != nil {
			t.Fatal(err)
		}
		w, st, err := OpenWAL(dir)
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if got := keys(st.Entries); !equalKeys(got, []entKey{{1, 1}}) {
			t.Fatalf("cut %d: entries = %v", cut, got)
		}
		if err := w.Save(nil, []*pb.Entry{ent(2, 2, "after")}, true); err != nil {
			t.Fatal(err)
		}
		_ = w.Close()
		w, st = mustOpen(t, dir)
		_ = w.Close()
		if got := keys(st.Entries); !equalKeys(got, []entKey{{1, 1}, {2, 2}}) {
			t.Fatalf("cut %d: after rewrite entries = %v", cut, got)
		}
	}
}

func TestWALCRCMismatch(t *testing.T) {
	dir := t.TempDir()
	w, _ := mustOpen(t, dir)
	if err := w.Save(hs(1, 1, 0), []*pb.Entry{ent(1, 1, "aaaa"), ent(2, 1, "bbbb"), ent(3, 1, "cccc")}, true); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	path := filepath.Join(dir, walFileName)
	b, _ := os.ReadFile(path)
	// Flip a payload byte of a middle record ("bbbb").
	i := bytes.Index(b, []byte("bbbb"))
	if i < 0 {
		t.Fatal("payload not found")
	}
	b[i] ^= 0xff
	if err := os.WriteFile(path, b, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenWAL(dir); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("err = %v, want ErrCRCMismatch", err)
	}
	// A whole last record with a bad checksum is also corruption, not a torn write.
	b[i] ^= 0xff
	j := bytes.Index(b, []byte("cccc"))
	b[j] ^= 0xff
	_ = os.WriteFile(path, b, 0o640)
	if _, _, err := OpenWAL(dir); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("last record: err = %v, want ErrCRCMismatch", err)
	}
}

func TestWALBadLength(t *testing.T) {
	dir := t.TempDir()
	w, _ := mustOpen(t, dir)
	_ = w.Save(nil, []*pb.Entry{ent(1, 1, "a"), ent(2, 1, "b")}, true)
	_ = w.Close()
	path := filepath.Join(dir, walFileName)
	b, _ := os.ReadFile(path)
	// Zero the length of the first record: corruption, because data follows.
	copy(b[0:4], []byte{0, 0, 0, 0})
	_ = os.WriteFile(path, b, 0o640)
	if _, _, err := OpenWAL(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	// A zero header at the very end is a torn write.
	dir2 := t.TempDir()
	w, _ = mustOpen(t, dir2)
	_ = w.Save(nil, []*pb.Entry{ent(1, 1, "a")}, true)
	_ = w.Close()
	f, _ := os.OpenFile(filepath.Join(dir2, walFileName), os.O_APPEND|os.O_WRONLY, 0)
	_, _ = f.Write(make([]byte, recHeaderSize))
	_ = f.Close()
	w, st := mustOpen(t, dir2)
	_ = w.Close()
	if got := keys(st.Entries); !equalKeys(got, []entKey{{1, 1}}) {
		t.Fatalf("entries = %v", got)
	}
}

func TestWALRewrite(t *testing.T) {
	dir := t.TempDir()
	w, _ := mustOpen(t, dir)
	var ents []*pb.Entry
	for i := uint64(1); i <= 100; i++ {
		ents = append(ents, ent(i, 1, "x"))
	}
	_ = w.Save(hs(1, 1, 100), ents, true)
	before, _ := os.Stat(filepath.Join(dir, walFileName))
	if err := saveSnapshotFile(dir, snapAt(90, 1, "")); err != nil {
		t.Fatal(err)
	}
	if err := w.Rewrite(hs(1, 1, 100), ents[85:]); err != nil {
		t.Fatal(err)
	}
	// Writes after a rewrite go to the new file.
	_ = w.Save(nil, []*pb.Entry{ent(101, 1, "y")}, true)
	_ = w.Close()
	after, _ := os.Stat(filepath.Join(dir, walFileName))
	if after.Size() >= before.Size() {
		t.Errorf("wal did not shrink: %d -> %d", before.Size(), after.Size())
	}
	w, st := mustOpen(t, dir)
	_ = w.Close()
	if st.Snapshot.GetMetadata().GetIndex() != 90 {
		t.Fatalf("snapshot index = %d", st.Snapshot.GetMetadata().GetIndex())
	}
	if n := len(st.Entries); n != 11 || st.Entries[0].GetIndex() != 91 || st.Entries[n-1].GetIndex() != 101 {
		t.Fatalf("entries = %v", keys(st.Entries))
	}
	if _, err := os.Stat(filepath.Join(dir, walFileName+".tmp")); !os.IsNotExist(err) {
		t.Errorf("temp file left behind: %v", err)
	}
}

func TestSnapshotFiles(t *testing.T) {
	dir := t.TempDir()
	if s, err := loadNewestSnapshot(dir); err != nil || s != nil {
		t.Fatalf("empty dir: %v %v", s, err)
	}
	for _, idx := range []uint64{10, 20, 30} {
		if err := saveSnapshotFile(dir, snapAt(idx, 1, "d")); err != nil {
			t.Fatal(err)
		}
	}
	names, _ := snapNames(dir)
	if len(names) != snapKeep {
		t.Fatalf("kept %d files, want %d: %v", len(names), snapKeep, names)
	}
	s, err := loadNewestSnapshot(dir)
	if err != nil || s.GetMetadata().GetIndex() != 30 {
		t.Fatalf("newest = %v, %v", s.GetMetadata().GetIndex(), err)
	}
	// Damage the newest: fall back to the older one.
	p := filepath.Join(dir, snapName(30))
	b, _ := os.ReadFile(p)
	b[len(b)-1] ^= 0xff
	_ = os.WriteFile(p, b, 0o640)
	if _, err := readSnapshotFile(p); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("read damaged: %v", err)
	}
	s, err = loadNewestSnapshot(dir)
	if err != nil || s.GetMetadata().GetIndex() != 20 {
		t.Fatalf("fallback = %v, %v", s.GetMetadata().GetIndex(), err)
	}
	// All damaged: error.
	p20 := filepath.Join(dir, snapName(20))
	_ = os.WriteFile(p20, []byte{1, 2}, 0o640)
	if _, err := loadNewestSnapshot(dir); !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("all damaged: %v", err)
	}
}

func TestWALCloseStopsWrites(t *testing.T) {
	w, _ := mustOpen(t, t.TempDir())
	if err := w.Save(hs(1, 1, 0), []*pb.Entry{ent(1, 1, "a")}, true); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	if err := w.Save(nil, []*pb.Entry{ent(2, 1, "b")}, true); err == nil {
		t.Fatal("Save after Close succeeded")
	}
}

func TestWALSaveSync(t *testing.T) {
	w, _ := mustOpen(t, t.TempDir())
	t.Cleanup(func() { _ = w.Close() })
	original := syncFile
	t.Cleanup(func() { syncFile = original })
	calls := 0
	syncFile = func(f *os.File) error {
		if f != w.f {
			t.Error("Save synced the wrong file")
		}
		calls++
		return nil
	}

	if err := w.Save(hs(1, 1, 0), nil, false); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Errorf("Save with sync=false made %d sync calls, want 0", calls)
	}
	calls = 0
	if err := w.Save(hs(1, 1, 0), nil, true); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("Save with sync=true made %d sync calls, want 1", calls)
	}
}

func TestWALFileSyncError(t *testing.T) {
	w, _ := mustOpen(t, t.TempDir())
	t.Cleanup(func() { _ = w.Close() })
	want := errors.New("file sync failed")
	original := syncFile
	t.Cleanup(func() { syncFile = original })
	syncFile = func(*os.File) error { return want }

	if err := w.Save(hs(1, 1, 0), nil, true); !errors.Is(err, want) {
		t.Errorf("Save error = %v, want %v", err, want)
	}
	if err := w.Close(); !errors.Is(err, want) {
		t.Errorf("Close error = %v, want %v", err, want)
	}
}

func TestWALRewriteDirSync(t *testing.T) {
	dir := t.TempDir()
	w, _ := mustOpen(t, dir)
	t.Cleanup(func() { _ = w.Close() })
	before, err := w.f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("directory sync failed")
	original := syncDirFn
	t.Cleanup(func() { syncDirFn = original })
	calls := 0
	syncDirFn = func(path string) error {
		calls++
		if path != dir {
			t.Errorf("sync directory = %q, want %q", path, dir)
		}
		after, err := os.Stat(filepath.Join(dir, walFileName))
		if err != nil {
			t.Errorf("stat renamed WAL: %v", err)
		} else if os.SameFile(before, after) {
			t.Error("directory sync ran before the WAL was replaced")
		}
		return want
	}

	if err := w.Rewrite(hs(1, 1, 0), nil); !errors.Is(err, want) {
		t.Errorf("Rewrite error = %v, want %v", err, want)
	}
	if calls != 1 {
		t.Errorf("Rewrite made %d directory sync calls, want 1", calls)
	}
}

// After the rename the old file has no name. A record written to it is gone
// after a restart, so no later write may report success unless it is on disk.
func TestWALSaveAfterRewriteDirSyncFails(t *testing.T) {
	dir := t.TempDir()
	w, _ := mustOpen(t, dir)
	t.Cleanup(func() { _ = w.Close() })
	first := []*pb.Entry{ent(1, 1, "a")}
	if err := w.Save(hs(1, 1, 0), first, true); err != nil {
		t.Fatal(err)
	}
	want := errors.New("directory sync failed")
	original := syncDirFn
	t.Cleanup(func() { syncDirFn = original })
	syncDirFn = func(string) error { return want }
	if err := w.Rewrite(hs(1, 1, 1), first); !errors.Is(err, want) {
		t.Fatalf("Rewrite error = %v, want %v", err, want)
	}
	syncDirFn = original

	saveErr := w.Save(hs(1, 1, 1), []*pb.Entry{ent(2, 1, "b")}, true)
	rewriteErr := w.Rewrite(hs(1, 1, 1), first)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w2, st := mustOpen(t, dir)
	t.Cleanup(func() { _ = w2.Close() })
	if saveErr == nil && len(st.Entries) != 2 {
		t.Errorf("Save reported success, but reopen found %d entries, want 2", len(st.Entries))
	}
	// The WAL cannot know which file a crash would keep, so it stays failed.
	if !errors.Is(saveErr, want) {
		t.Errorf("later Save error = %v, want %v", saveErr, want)
	}
	if !errors.Is(rewriteErr, want) {
		t.Errorf("later Rewrite error = %v, want %v", rewriteErr, want)
	}
	if len(st.Entries) != 1 {
		t.Errorf("reopen found %d entries, want the 1 that was rewritten", len(st.Entries))
	}
}

func TestWALSyncDir(t *testing.T) {
	dir := t.TempDir()
	t.Run("missing directory", func(t *testing.T) {
		if err := syncDir(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("syncDir error = %v, want %v", err, os.ErrNotExist)
		}
	})
	t.Run("sync error", func(t *testing.T) {
		want := errors.New("directory sync failed")
		original := syncFile
		t.Cleanup(func() { syncFile = original })
		syncFile = func(*os.File) error { return want }

		if err := syncDir(dir); !errors.Is(err, want) {
			t.Errorf("syncDir error = %v, want %v", err, want)
		}
	})
}

func TestWALStateEmpty(t *testing.T) {
	tests := []struct {
		name string
		st   WALState
		want bool
	}{
		{"nothing", WALState{}, true},
		{"zero hardstate", WALState{HardState: &pb.HardState{}}, true},
		{"hardstate with a term", WALState{HardState: hs(2, 1, 0)}, false},
		{"entries", WALState{HardState: &pb.HardState{}, Entries: []*pb.Entry{ent(1, 1, "")}}, false},
		{"snapshot", WALState{Snapshot: snapAt(3, 1, "")}, false},
	}
	for _, tc := range tests {
		if got := tc.st.Empty(); got != tc.want {
			t.Errorf("%s: Empty() = %v, want %v", tc.name, got, tc.want)
		}
	}
}
