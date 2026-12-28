// Package wal is the write-ahead log of one member: its term, its vote, its
// commit index, its log entries, and marks for complete snapshot files.
//
// The log is a chain of frames in segment files. One Save is one frame, one
// write and one sync. Frame n+1 is written only after frame n is synced, so a
// good frame n+1 proves that frame n was on the disk. Open uses this to tell a
// torn write, which it drops, from damage to confirmed data, which it reports.
// See openspec/changes/archive/2026-12-27-durable-log/design.md.
package wal

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
)

var (
	// ErrDamaged means that the log lost confirmed data. The member must not
	// start with what is left.
	ErrDamaged = errors.New("wal: damaged")
	// ErrFailed means that an earlier write or sync failed. The log stays
	// closed for writes until the next Open.
	ErrFailed = errors.New("wal: an earlier write failed")
)

// Mark says that the state up to this index is complete and durable in other
// files. The newest mark counts.
type Mark struct {
	Index, Term uint64
	// Received is set for a state from the leader. It replaces the log: the
	// entries before it can be from a leader that lost its term.
	Received bool
	// Data belongs to the caller: it says which files have the state.
	Data string
}

// Save is one change that must be durable. The parts apply in the order in
// which they stand here.
type Save struct {
	State   *pb.HardState // nil: no change
	Mark    *Mark         // nil: no new one
	Entries []*pb.Entry   // the first one replaces everything from its index on
}

// State is what Open found.
type State struct {
	HardState *pb.HardState
	Mark      Mark        // the newest one, zero if there is none
	Entries   []*pb.Entry // all entries after Mark.Index
}

// Empty is true for a new data directory.
func (s State) Empty() bool {
	return s.Mark.Index == 0 && len(s.Entries) == 0 && proto.Equal(s.HardState, &pb.HardState{})
}

// Options configures a Log. The zero value is good for production.
type Options struct {
	SegmentSize int           // default 16 MiB
	Retry       time.Duration // time between two tries on a full disk, default 1 s
	// Go runs f in the background. A simulation can run it at once.
	Go func(f func())
}

// Log is an open log. Save must not be called by two goroutines at once.
type Log struct {
	fs   disk.FS
	opts Options

	seq      uint64 // of the last frame
	state    *pb.HardState
	segments []segment // oldest first; the last one gets the next frame
	file     disk.File // of the last segment
	off      int       // in the last segment
	mark     Mark
	buf      []byte

	spare      chan error // result of the preparation of the next segment
	noSpace    atomic.Bool
	closing    chan struct{}
	background sync.WaitGroup
	pruning    sync.WaitGroup // at most one prune runs

	mu  sync.Mutex
	err error // the first failure; final
}

type segment struct {
	number uint64
	size   int
	last   uint64 // highest entry index in it
	marked bool   // it has the newest mark
}

func segmentName(number uint64) string { return fmt.Sprintf("wal-%016d.seg", number) }

func (l *Log) fail(err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == nil {
		l.err = err
	}
	return err
}

// Err returns the failure that closed the log for writes, if any.
func (l *Log) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// NoSpace is true while the disk has no room for the next segment. The log
// still has the rest of the present one. After that, Save waits for room.
func (l *Log) NoSpace() bool { return l.noSpace.Load() }

// Save makes all saves durable with one write and one sync. After an error
// none of them can be confirmed to anyone, and every later Save fails.
func (l *Log) Save(saves ...Save) error {
	if err := l.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrFailed, err)
	}
	state := l.state
	for _, s := range saves {
		if s.State != nil {
			state = s.State
		}
	}
	b, err := encodeFrame(l.buf, l.seq+1, state, saves)
	if err != nil {
		return l.fail(err)
	}
	l.buf = b
	if l.off+len(b) > l.current().size {
		if err := l.nextSegment(len(b)); err != nil {
			return l.fail(fmt.Errorf("wal: next segment: %w", err))
		}
	}
	if _, err := l.file.WriteAt(b, int64(l.off)); err != nil {
		return l.fail(fmt.Errorf("wal: write: %w", err))
	}
	if err := l.file.Sync(); err != nil {
		return l.fail(fmt.Errorf("wal: sync: %w", err))
	}
	l.seq++
	l.off += len(b)
	l.state = proto.Clone(state).(*pb.HardState)
	marked := false
	for _, s := range saves {
		if s.Mark != nil {
			l.setMark(*s.Mark)
			marked = true
		}
		for _, e := range s.Entries {
			l.addEntry(e.GetIndex())
		}
	}
	if marked {
		l.prune()
	}
	return nil
}

func (l *Log) current() *segment { return &l.segments[len(l.segments)-1] }

func (l *Log) addSegment(number uint64, size int) {
	l.segments = append(l.segments, segment{number: number, size: size})
	l.off = 0
}

func (l *Log) addEntry(index uint64) { l.current().last = max(l.current().last, index) }

func (l *Log) setMark(m Mark) {
	for i := range l.segments {
		l.segments[i].marked = false
	}
	l.current().marked = true
	l.mark = m
}

// nextSegment goes on in the segment that was prepared in the background.
func (l *Log) nextSegment(need int) error {
	if need > l.opts.SegmentSize {
		<-l.spare
		l.startPrepare(need)
	}
	if err := <-l.spare; err != nil {
		return err
	}
	number := l.current().number + 1
	f, err := l.fs.OpenWrite(segmentName(number))
	if err != nil {
		return err
	}
	if err := l.file.Close(); err != nil {
		return err
	}
	l.file = f
	l.addSegment(number, max(need, l.opts.SegmentSize))
	l.prepareSpare()
	return nil
}

func (l *Log) prepareSpare() { l.startPrepare(l.opts.SegmentSize) }

func (l *Log) startPrepare(size int) {
	number, result := l.current().number+1, make(chan error, 1)
	l.spare = result
	l.run(func() { result <- l.prepareWhenRoom(number, size) })
}

func (l *Log) run(f func()) {
	l.background.Add(1)
	l.opts.Go(func() { defer l.background.Done(); f() })
}

// prepareWhenRoom tries until the disk has room. Nothing confirmed depends on
// this file yet, so it can start again from the beginning.
func (l *Log) prepareWhenRoom(number uint64, size int) error {
	for {
		err := prepare(l.fs, number, size)
		full := errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
		l.noSpace.Store(full)
		if !full {
			return err
		}
		select {
		case <-l.closing:
			return err
		case <-time.After(l.opts.Retry):
		}
	}
}

// prepare makes a segment of zeros durable, with its name. After that a frame
// needs no new block and no new file size, so its sync does not have to write
// the journal of the file system. A full disk shows here and not in a frame.
func prepare(fs disk.FS, number uint64, size int) error {
	f, err := fs.Create(segmentName(number))
	if err != nil {
		return err
	}
	f = disk.InSteps(f, 0)
	zeros := make([]byte, min(size, disk.StepSize))
	for off := 0; off < size && err == nil; off += len(zeros) {
		_, err = f.WriteAt(zeros[:min(len(zeros), size-off)], int64(off))
	}
	if err != nil {
		return errors.Join(err, f.Close(), fs.Remove(segmentName(number)))
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return fs.SyncDir()
}

// prune deletes the segments that the newest mark made unnecessary.
func (l *Log) prune() {
	var old []uint64
	for !l.segments[0].marked && l.mark.Index > 0 && (l.mark.Received || l.segments[0].last <= l.mark.Index) {
		old = append(old, l.segments[0].number)
		l.segments = l.segments[1:]
	}
	if len(old) == 0 {
		return
	}
	l.pruning.Wait()
	l.pruning.Add(1)
	l.run(func() {
		defer l.pruning.Done()
		// One at a time, the oldest first, so that a power loss leaves no gap.
		for _, number := range old {
			if err := errors.Join(l.fs.Remove(segmentName(number)), l.fs.SyncDir()); err != nil {
				_ = l.fail(fmt.Errorf("wal: delete a segment: %w", err))
				return
			}
		}
	})
}

// Close closes the log. Everything that Save confirmed is durable already.
func (l *Log) Close() error {
	close(l.closing)
	l.background.Wait()
	_ = l.fail(errors.New("wal: closed"))
	return l.file.Close()
}
