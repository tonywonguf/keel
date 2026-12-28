package wal

import (
	"bytes"
	"errors"
	"hash/crc32"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/tonywonguf/keel/internal/disk"
)

// forge returns a segment that starts with a frame with this header. Its
// checksums are right.
func forge(h header, body []byte, segmentSize int) []byte {
	b := make([]byte, segmentSize)
	copy(b[headerSize:], body)
	if end := min(h.size, len(b)); end > headerSize {
		h.bodyCRC = crc32.Checksum(b[headerSize:end], crcTable)
	}
	putHeader(b, h)
	return b
}

// A checksum proves that the bytes are the ones that were written. The sizes
// must make sense too, so that no header can make the reader leave the segment.
func TestParseFrameChecksSizes(t *testing.T) {
	const size = blockSize
	for _, tc := range []struct {
		name string
		h    header
		ok   bool
	}{
		{"good", header{seq: 1, size: size, records: 10}, true},
		{"records fill the frame", header{seq: 1, size: size, records: size - headerSize}, true},
		{"records leave the frame", header{seq: 1, size: size, records: size - headerSize + 1}, false},
		{"frame fills the segment", header{seq: 1, size: 2 * size, records: 10}, true},
		{"frame leaves the segment", header{seq: 1, size: 3 * size, records: 10}, false},
		{"size is not a number of blocks", header{seq: 1, size: size + disk.SectorSize, records: 10}, false},
		{"no size", header{seq: 1}, false},
	} {
		b := forge(tc.h, []byte("0123456789"), 2*size)
		h, records, ok := parseFrame(b)
		if ok != tc.ok || ok && (len(records) != tc.h.records || h.size != tc.h.size || !bytes.HasPrefix(records, []byte("0123456789"))) {
			t.Errorf("%s: %+v, %d bytes, %v", tc.name, h, len(records), ok)
		}
	}
	good := forge(header{seq: 1, size: size}, nil, size)
	for _, n := range []int{0, headerSize - 1, headerSize} {
		if _, ok := parseHeader(good[:n]); ok != (n == headerSize) {
			t.Errorf("header in %d bytes: %v", n, ok)
		}
	}
}

func TestEachRecordChecksLengths(t *testing.T) {
	collect := func(b []byte) (out []string, err error) {
		err = eachRecord(b, func(typ byte, payload []byte) error {
			out = append(out, string(typ)+string(payload))
			return nil
		})
		return out, err
	}
	if got, err := collect([]byte("a\x02xyb\x00c\x01z")); err != nil || !slices.Equal(got, []string{"axy", "b", "cz"}) {
		t.Errorf("records = %q, %v", got, err)
	}
	for _, bad := range []string{"a", "a\x01", "a\x03xy", "a\x80", "a\xff\xff\xff\xff\xff\xff\xff\xff\xff\x7f"} {
		if got, err := collect([]byte(bad)); err == nil {
			t.Errorf("%q gave %q and no error", bad, got)
		}
	}
	stop := errors.New("stop")
	if err := eachRecord([]byte("a\x00b\x00"), func(byte, []byte) error { return stop }); err != stop {
		t.Errorf("the error of the callback is lost: %v", err)
	}
}

// The rules that separate a torn write from damage, one by one.
func TestTornSize(t *testing.T) {
	const size = 2 * blockSize
	torn := func(edit func(b []byte)) []byte {
		body := bytes.Repeat([]byte{7}, size-headerSize)
		b := forge(header{seq: 6, size: size, records: 100}, body, 4*blockSize)
		edit(b)
		return b
	}
	sector := func(b []byte, i int) []byte { return b[i*disk.SectorSize:][:disk.SectorSize] }
	for _, tc := range []struct {
		name string
		b    []byte
		want int // 0: damage
	}{
		{"one sector is missing", torn(func(b []byte) { clear(sector(b, 5)) }), size},
		{"only the header is there", torn(func(b []byte) { clear(b[disk.SectorSize:]) }), blockSize},
		{"only the header is missing", torn(func(b []byte) { clear(sector(b, 0)) }), size},
		{"nothing is missing but the checksum is wrong", torn(func(b []byte) { b[600] ^= 1 }), 0},
		{"the header is damaged", torn(func(b []byte) { b[9] ^= 1; clear(sector(b, 5)) }), 0},
		{"data behind the end of the frame", torn(func(b []byte) { clear(sector(b, 5)); b[size] = 1 }), 0},
		{"a later frame", torn(func(b []byte) {
			clear(sector(b, 5))
			copy(b[size:], forge(header{seq: 7, size: blockSize}, nil, blockSize))
		}), 0},
		{"a later frame, the header is missing", torn(func(b []byte) {
			clear(sector(b, 0))
			copy(b[3*blockSize:], forge(header{seq: 7, size: blockSize}, nil, blockSize))
		}), 0},
		{"another number", torn(func(b []byte) {
			clear(sector(b, 5))
			putHeader(b, header{seq: 7, size: size, records: 100})
		}), 0},
		{"larger than the segment", torn(func(b []byte) {
			clear(sector(b, 5))
			putHeader(b, header{seq: 6, size: 5 * blockSize, records: 100})
		}), 0},
	} {
		got, err := tornSize(tc.b, 5)
		if got != tc.want || (err == nil) != (tc.want > 0) {
			t.Errorf("%s: %d, %v, want %d", tc.name, got, err, tc.want)
		}
	}
}

func TestEmpty(t *testing.T) {
	for _, tc := range []struct {
		st   State
		want bool
	}{
		{State{HardState: &pb.HardState{}}, true},
		{State{HardState: state(1, 0, 0)}, false},
		{State{HardState: &pb.HardState{}, Mark: Mark{Index: 1}}, false},
		{State{HardState: &pb.HardState{}, Entries: entries(1, 1, 1, "x")}, false},
	} {
		if got := tc.st.Empty(); got != tc.want {
			t.Errorf("Empty(%v) = %v", tc.st, got)
		}
	}
}

func TestDefaultOptions(t *testing.T) {
	fs := disk.NewSim()
	for _, name := range []string{"wal-1.seg", "wal-0000000000000009.segx"} { // other names are not segments
		if _, err := fs.Create(name); err != nil {
			t.Fatal(err)
		}
	}
	l, st, err := Open(fs, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if !st.Empty() || l.opts.SegmentSize != 16<<20 || l.opts.Retry != time.Second || l.opts.Go == nil {
		t.Errorf("state %v, options %+v", st, l.opts)
	}
}
