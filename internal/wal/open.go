package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
)

// Open reads the log in fs, or starts a new one. It returns ErrDamaged if
// confirmed data is missing or wrong.
func Open(fs disk.FS, opts Options) (*Log, State, error) {
	if opts.SegmentSize == 0 {
		opts.SegmentSize = 16 << 20
	}
	if opts.Go == nil {
		opts.Go = func(f func()) { go f() }
	}
	if opts.Retry == 0 {
		opts.Retry = time.Second
	}
	l := &Log{fs: fs, opts: opts, closing: make(chan struct{})}
	numbers, err := listSegments(fs)
	if err != nil {
		return nil, State{}, err
	}
	if len(numbers) == 0 {
		if err := prepare(fs, 1, opts.SegmentSize); err != nil {
			return nil, State{}, err
		}
		numbers = []uint64{1}
	}
	r := &replay{}
	torn, err := l.read(numbers, r)
	if err != nil {
		return nil, State{}, err
	}
	st, err := r.finish(numbers[0])
	if err != nil {
		return nil, State{}, err
	}
	l.state = proto.Clone(st.HardState).(*pb.HardState)
	// The log is good. Only now it is changed.
	if torn != nil {
		if err := torn.wipe(fs); err != nil {
			return nil, State{}, err
		}
	}
	if l.file, err = fs.OpenWrite(segmentName(l.current().number)); err != nil {
		return nil, State{}, err
	}
	// After a crash of the process the last frame can be readable and not yet
	// durable. The caller will act on it, so it must be durable first.
	if err := errors.Join(l.file.Sync(), fs.SyncDir()); err != nil {
		return nil, State{}, errors.Join(fmt.Errorf("wal: sync: %w", err), l.file.Close())
	}
	l.prepareSpare()
	l.prune()
	return l, st, nil
}

func listSegments(fs disk.FS) ([]uint64, error) {
	names, err := fs.List()
	if err != nil {
		return nil, err
	}
	var numbers []uint64
	for _, name := range names {
		var n uint64
		if _, err := fmt.Sscanf(name, "wal-%d.seg", &n); err != nil || name != segmentName(n) {
			continue
		}
		if k := len(numbers); k > 0 && numbers[k-1]+1 != n {
			return nil, fmt.Errorf("%w: %s is missing", ErrDamaged, segmentName(n-1))
		}
		numbers = append(numbers, n)
	}
	return numbers, nil
}

// read replays all frames and finds the end of the log. It returns the torn
// write at the end, if there is one, and changes nothing on the disk.
func (l *Log) read(numbers []uint64, r *replay) (*tornWrite, error) {
	var torn *tornWrite // everything behind it must be zero
	for i, number := range numbers {
		b, err := l.fs.ReadDisk(segmentName(number))
		if err != nil {
			return nil, err
		}
		if n := len(b) % blockSize; n > 0 {
			b = append(b, zeroBlock[n:]...)
		}
		if i == 0 {
			l.addSegment(number, len(b))
		}
		off := 0
		for torn == nil {
			h, records, ok := parseFrame(b[off:])
			if !ok {
				break
			}
			if i == 0 && off == 0 && number > 1 {
				l.seq = h.seq - 1 // the segments with the older frames were deleted
			}
			if h.seq != l.seq+1 {
				break
			}
			if i > 0 && off == 0 {
				l.addSegment(number, len(b))
			}
			if err := r.frame(records, l); err != nil {
				return nil, damaged(number, off, err.Error())
			}
			l.seq = h.seq
			off += h.size
			l.off = off
		}
		switch {
		case isZero(b[off:]):
			// Either the next frame did not fit here, or this is the end.
		case torn != nil:
			return nil, damaged(number, off, "there is data behind the end of the log")
		default:
			size, err := tornSize(b[off:], l.seq)
			if err != nil {
				return nil, damaged(number, off, err.Error())
			}
			torn = &tornWrite{number, off, size}
		}
	}
	return torn, nil
}

func damaged(number uint64, off int, why string) error {
	return fmt.Errorf("%w: %s at %d: %s", ErrDamaged, segmentName(number), off, why)
}

// tornSize looks at the bytes b behind the last good frame seq, which are not
// all zero. If they are a write that a power loss cut short, it returns how
// many bytes of b it used. Otherwise confirmed data is damaged.
func tornSize(b []byte, seq uint64) (int, error) {
	h, headerOK := parseHeader(b)
	for off := max(h.size, blockSize); off < len(b); off += blockSize {
		if later, ok := parseHeader(b[off:]); ok {
			return 0, fmt.Errorf("there is no good frame after frame %d, but frame %d was written", seq, later.seq)
		}
	}
	end := len(b)
	for isZero(b[end-blockSize : end]) {
		end -= blockSize
	}
	switch {
	case isZero(b[:disk.SectorSize]):
		return end, nil // the sector with the header was never written
	case !headerOK:
		return 0, errors.New("the frame header is wrong, and a disk writes a sector completely or not at all")
	case h.seq != seq+1:
		return 0, fmt.Errorf("frame %d follows frame %d", h.seq, seq)
	case h.size < end || h.size > len(b):
		return 0, errors.New("the last frame has a wrong size")
	case zeroSectors(b[:h.size]) <= h.zeros:
		return 0, errors.New("the checksum is wrong, but every sector was written")
	}
	return end, nil
}

type tornWrite struct {
	number    uint64
	off, size int
}

// wipe fills the torn write with zeros, so that the log can go on there.
func (t tornWrite) wipe(fs disk.FS) error {
	f, err := fs.OpenWrite(segmentName(t.number))
	if err != nil {
		return err
	}
	_, err = f.WriteAt(make([]byte, t.size), int64(t.off))
	return errors.Join(err, f.Sync(), f.Close())
}

// replay does with the records what raft did with its storage.
type replay struct {
	state pb.HardState
	mark  Mark
	ents  []*pb.Entry
}

func (r *replay) frame(records []byte, l *Log) error {
	return eachRecord(records, func(typ byte, payload []byte) error {
		switch typ {
		case recState:
			return proto.Unmarshal(payload, &r.state)
		case recEntry:
			e := &pb.Entry{}
			if err := proto.Unmarshal(payload, e); err != nil {
				return err
			}
			l.addEntry(e.GetIndex())
			return r.entry(e)
		case recMark:
			if len(payload) < markSize {
				return fmt.Errorf("a mark has %d bytes", len(payload))
			}
			m := Mark{binary.LittleEndian.Uint64(payload), binary.LittleEndian.Uint64(payload[8:]), payload[16] == 1, string(payload[markSize:])}
			l.setMark(m)
			return r.setMark(m)
		}
		return fmt.Errorf("unknown record type %d", typ)
	})
}

func (r *replay) entry(e *pb.Entry) error {
	i := e.GetIndex()
	if len(r.ents) > 0 {
		first, last := r.ents[0].GetIndex(), r.ents[len(r.ents)-1].GetIndex()
		if i > last+1 {
			return fmt.Errorf("entry %d follows entry %d", i, last)
		}
		r.ents = r.ents[:max(i, first)-first]
	}
	r.ents = append(r.ents, e)
	return nil
}

func (r *replay) setMark(m Mark) error {
	r.mark = m
	if m.Received {
		r.ents = nil
		return nil
	}
	for len(r.ents) > 0 && r.ents[0].GetIndex() <= m.Index {
		if e := r.ents[0]; e.GetIndex() == m.Index && e.GetTerm() != m.Term {
			return fmt.Errorf("the snapshot at %d has term %d, the entry has term %d", m.Index, m.Term, e.GetTerm())
		}
		r.ents = r.ents[1:]
	}
	return nil
}

// finish checks that the entries follow the snapshot and reach the commit
// index. first is the number of the oldest segment.
func (r *replay) finish(first uint64) (State, error) {
	if first > 1 && r.mark.Index == 0 {
		return State{}, fmt.Errorf("%w: %s is missing", ErrDamaged, segmentName(first-1))
	}
	last := r.mark.Index
	if len(r.ents) > 0 {
		if i := r.ents[0].GetIndex(); i != r.mark.Index+1 {
			return State{}, fmt.Errorf("%w: the snapshot ends at %d and the log starts at %d", ErrDamaged, r.mark.Index, i)
		}
		last = r.ents[len(r.ents)-1].GetIndex()
	}
	st := State{HardState: &r.state, Mark: r.mark, Entries: r.ents}
	if c := r.state.GetCommit(); c > last {
		return State{}, fmt.Errorf("%w: entry %d is committed and the log ends at %d", ErrDamaged, c, last)
	}
	// The commit index is not saved alone, so it can be behind the snapshot.
	if r.state.GetCommit() < r.mark.Index {
		r.state.Commit = proto.Uint64(r.mark.Index)
	}
	return st, nil
}
