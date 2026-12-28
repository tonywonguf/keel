package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/wal"
)

func testHeader(index uint64) snapHeader {
	return snapHeader{
		Index: index, Term: 3, Voters: []uint64{1, 2, 3}, Learner: []uint64{4},
		Members: map[uint64]string{1: "http://a", 2: "http://b", 3: "http://c", 4: "http://d"}, Removed: []uint64{5, 6},
	}
}

func snapshotBytes(t *testing.T, h snapHeader, data map[string]string) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := writeSnapshot(&b, h, data); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestSnapshotRoundTrip(t *testing.T) {
	big := map[string]string{"": "empty key", "empty value": "", "large": strings.Repeat("x", 3*snapBlock)}
	for i := range 5000 {
		big[fmt.Sprintf("key%d", i)] = strings.Repeat("v", i%300)
	}
	for name, data := range map[string]map[string]string{"empty": {}, "one": {"a": "b"}, "several blocks": big} {
		t.Run(name, func(t *testing.T) {
			b := snapshotBytes(t, testHeader(7), data)
			got := map[string]string{}
			h, err := readSnapshot(bytes.NewReader(b), got)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(h, testHeader(7)) || !maps.Equal(got, data) {
				t.Errorf("header %+v, %d keys, want %d", h, len(got), len(data))
			}
			if _, err := readSnapshot(bytes.NewReader(b), nil); err != nil {
				t.Errorf("check without data: %v", err)
			}
			if !bytes.Equal(b, snapshotBytes(t, testHeader(7), data)) {
				t.Error("the same state gave two different files")
			}
		})
	}
	st := testHeader(7).raftSnapshot().GetMetadata()
	if st.GetIndex() != 7 || st.GetTerm() != 3 || !slices.Equal(st.GetConfState().GetVoters(), []uint64{1, 2, 3}) || !slices.Equal(st.GetConfState().GetLearners(), []uint64{4}) {
		t.Errorf("raft snapshot = %v", st)
	}
}

// Every changed bit and every shorter or longer file must be found.
func TestSnapshotDamage(t *testing.T) {
	b := snapshotBytes(t, testHeader(7), map[string]string{"a": "1", "b": "2"})
	for bit := range len(b) * 8 {
		c := bytes.Clone(b)
		c[bit/8] ^= 1 << (bit % 8)
		if _, err := readSnapshot(bytes.NewReader(c), map[string]string{}); !errors.Is(err, errSnapshot) {
			t.Fatalf("bit %d: %v", bit, err)
		}
	}
	for n := range len(b) {
		if _, err := readSnapshot(bytes.NewReader(b[:n]), nil); !errors.Is(err, errSnapshot) {
			t.Fatalf("cut at %d of %d: %v", n, len(b), err)
		}
	}
	if _, err := readSnapshot(bytes.NewReader(append(bytes.Clone(b), 0)), nil); !errors.Is(err, errSnapshot) {
		t.Fatalf("one byte more: %v", err)
	}
	// Blocks that are good but do not belong together.
	head, _, _ := bytes.Cut(b, []byte("\x05\x00\x00\x00"))
	keys := b[len(head):]
	for name, c := range map[string][]byte{
		"no header":   append([]byte(snapMagic), keys...),
		"two headers": append(append([]byte{}, head...), b[len(snapMagic):]...),
		"keys twice":  append(append([]byte{}, b[:len(b)-10]...), keys...),
	} {
		if _, err := readSnapshot(bytes.NewReader(c), nil); !errors.Is(err, errSnapshot) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCutString(t *testing.T) {
	for _, tc := range []struct {
		in, s, rest string
		ok          bool
	}{
		{"\x02abc", "ab", "c", true}, {"\x03abc", "abc", "", true}, {"\x00", "", "", true},
		{"\x04abc", "", "", false}, {"\x05abc", "", "", false}, {"", "", "", false}, {"\x80", "", "", false},
	} {
		s, rest, ok := cutString([]byte(tc.in))
		if s != tc.s || string(rest) != tc.rest || ok != tc.ok {
			t.Errorf("cutString(%q) = %q, %q, %v", tc.in, s, rest, ok)
		}
	}
}

// Blocks with a good checksum and wrong content.
func TestSnapshotForgedBlocks(t *testing.T) {
	block := func(payload string) string {
		b := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
		b = binary.LittleEndian.AppendUint32(b, crc32.Checksum([]byte(payload), crcTable))
		return string(b) + payload
	}
	start := snapMagic + block(`H{"index":1,"term":1}`)
	for _, tc := range []struct {
		name, file string
		ok         bool
	}{
		{"good", start + block("K\x01a\x01b") + block("E\x01"), true},
		{"key without a value", start + block("K\x01a") + block("E\x01"), false},
		{"value longer than the block", start + block("K\x01a\x02b") + block("E\x01"), false},
		{"wrong count", start + block("K\x01a\x01b") + block("E\x02"), false},
		{"no count", start + block("K") + block("E"), false},
		{"empty block", start + block("") + block("E\x00"), false},
		{"unknown block", start + block("X") + block("E\x00"), false},
		{"two headers", start + block(`H{"index":1,"term":1}`) + block("E\x00"), false},
	} {
		if _, err := readSnapshot(strings.NewReader(tc.file), nil); (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func names(t *testing.T, fs disk.FS) []string {
	t.Helper()
	n, err := fs.List()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// A saved or received file is complete after a power loss, or it is not there
// under its name. A mark in the log is written only after save returned.
func TestSnapshotFileSurvivesPowerLoss(t *testing.T) {
	data := map[string]string{"a": "1", "large": strings.Repeat("x", 2*snapBlock)}
	h := testHeader(7)
	mark := *h.mark(false)
	stream := snapshotBytes(t, h, data)
	for name, store := range map[string]func(s *snapshots) error{
		"save":    func(s *snapshots) error { _, err := s.save(h, data); return err },
		"receive": func(s *snapshots) error { return s.receive(bytes.NewReader(stream), h.Index, h.Term) },
	} {
		t.Run(name, func(t *testing.T) {
			for op := 1; ; op++ {
				fs := disk.NewSim()
				fs.PowerOffAt = op
				err := store(&snapshots{fs: fs})
				after := &snapshots{fs: fs.PowerLoss(nil)}
				if err == nil {
					if h2, got, err := after.load(mark); err != nil || !maps.Equal(got, data) || h2.Index != 7 {
						t.Fatalf("stored, then a power loss: %v", err)
					}
					if op < 6 {
						t.Fatalf("only %d operations", op-1)
					}
					return
				}
				for seed := range uint64(10) {
					after := &snapshots{fs: fs.PowerLoss(rand.New(rand.NewPCG(seed, uint64(op))))}
					if err := after.clean(wal.Mark{}, true); err != nil {
						t.Fatal(err)
					}
					if left := names(t, after.fs); len(left) > 0 {
						t.Fatalf("operation %d: files without a mark are still there: %v", op, left)
					}
				}
			}
		})
	}
}

func TestReceiveRefusesBadStreams(t *testing.T) {
	good := snapshotBytes(t, testHeader(7), map[string]string{"a": "1"})
	s := &snapshots{fs: disk.NewSim()}
	for name, r := range map[string]io.Reader{
		"cut":         bytes.NewReader(good[:len(good)-3]),
		"other index": bytes.NewReader(snapshotBytes(t, testHeader(8), nil)),
		"broken link": io.MultiReader(bytes.NewReader(good[:20]), errReader{}),
	} {
		if err := s.receive(r, 7, 3); !errors.Is(err, errSnapshot) {
			t.Errorf("%s: %v", name, err)
		}
		if left := names(t, s.fs); len(left) != 0 {
			t.Errorf("%s: files %v", name, left)
		}
	}
	if err := s.receive(bytes.NewReader(good), 7, 3); err != nil {
		t.Fatal(err)
	}
	if left := names(t, s.fs); !slices.Equal(left, []string{snapName(7, 3)}) {
		t.Errorf("files %v", left)
	}
	s.receiving.Lock()
	if err := s.receive(bytes.NewReader(good), 7, 3); err == nil {
		t.Error("two transfers at once")
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("link broken") }

func TestLoadRefusesTheWrongFile(t *testing.T) {
	fs := disk.NewSim()
	s := &snapshots{fs: fs}
	if _, err := s.save(testHeader(7), nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.load(wal.Mark{Index: 8, Term: 3}); !errors.Is(err, wal.ErrDamaged) || !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing file: %v", err)
	}
	if err := fs.Rename(snapName(7, 3), snapName(8, 3)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.load(wal.Mark{Index: 8, Term: 3}); !errors.Is(err, wal.ErrDamaged) {
		t.Errorf("file with another index: %v", err)
	}
}

func TestCleanKeepsNewerFiles(t *testing.T) {
	s := &snapshots{fs: disk.NewSim()}
	for _, i := range []uint64{5, 7, 9} {
		if _, err := s.save(testHeader(i), nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{"received" + tmpSuffix, "wal-1.seg"} {
		if _, err := s.fs.Create(n); err != nil {
			t.Fatal(err)
		}
	}
	// 9 can be a file from the leader that raft did not see yet.
	mark := *testHeader(7).mark(true)
	for _, step := range []struct {
		all  bool
		want []string
	}{
		{false, []string{"received" + tmpSuffix, snapName(7, 3), snapName(9, 3), "wal-1.seg"}},
		{true, []string{snapName(7, 3), "wal-1.seg"}},
	} {
		if err := s.clean(mark, step.all); err != nil {
			t.Fatal(err)
		}
		if got := names(t, s.fs); !slices.Equal(got, step.want) {
			t.Errorf("all=%v: %v, want %v", step.all, got, step.want)
		}
	}
}

func TestSaveOnFullDisk(t *testing.T) {
	fs := disk.NewSim()
	fs.Capacity = 100
	s := &snapshots{fs: fs}
	if _, err := s.save(testHeader(7), map[string]string{"a": strings.Repeat("x", 200)}); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("err = %v", err)
	}
	if left := names(t, fs); len(left) != 0 {
		t.Errorf("the rest of the file still uses space: %v", left)
	}
}
