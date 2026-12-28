package disk

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"syscall"
)

// SectorSize is the unit that a disk writes completely or not at all.
const SectorSize = 512

var (
	// ErrPower is the error of every operation after the power is gone.
	ErrPower = errors.New("disk: the power is off")
	// ErrSync is the error of a sync that a test lets fail.
	ErrSync = fmt.Errorf("disk: injected sync error: %w", syscall.EIO)
)

// Sim is a directory in memory that knows what a power loss keeps.
//
// The model: a write goes to the page cache. Sync brings the content of one
// file to the disk, SyncDir brings the names. A power loss keeps any subset of
// the sectors that were not synced, and any subset of the name changes that
// were not synced. After a failed Sync the cache still shows the data, but it
// will never reach the disk (what Linux does). All methods can be used by
// several goroutines.
type Sim struct {
	mu    sync.Mutex
	names map[string]*inode // what a running process sees
	disk  map[string]*inode // the names that are durable
	ops   int
	off   bool

	// PowerOffAt cuts the power instead of doing the operation with this
	// number (the first is 1). 0 means never.
	PowerOffAt int
	// FailSyncAt lets the operation with this number fail, if it is a Sync or
	// a SyncDir. 0 means never.
	FailSyncAt int
	// LieAboutSync lets every sync report success and do nothing. A test uses
	// it to show that it can see a loss.
	LieAboutSync bool
	// Capacity is the number of bytes that all files can have. 0: no limit.
	Capacity int
	// LargestSync is the most bytes that one Sync had to write.
	LargestSync int
}

type inode struct {
	cache []byte       // what a running process sees
	disk  []byte       // what is durable
	dirty map[int]bool // sectors that are written and not synced
	lost  map[int]bool // sectors that a failed sync gave up
}

// NewSim returns an empty directory.
func NewSim() *Sim { return &Sim{names: map[string]*inode{}, disk: map[string]*inode{}} }

// Ops returns how many operations that change something were done.
func (s *Sim) Ops() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ops
}

// step counts an operation that changes something, with s.mu held.
func (s *Sim) step() error {
	if s.off {
		return ErrPower
	}
	s.ops++
	if s.ops == s.PowerOffAt {
		s.off = true
		return ErrPower
	}
	return nil
}

func (s *Sim) read() error {
	if s.off {
		return ErrPower
	}
	return nil
}

// Create implements FS.
func (s *Sim) Create(name string) (File, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return nil, err
	}
	// A new inode also for a name that exists: the old content can come back
	// after a power loss.
	n := &inode{dirty: map[int]bool{}, lost: map[int]bool{}}
	s.names[name] = n
	return &simFile{s, n}, nil
}

func (s *Sim) find(name string) (*inode, error) {
	n, ok := s.names[name]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return n, nil
}

// OpenWrite implements FS.
func (s *Sim) OpenWrite(name string) (File, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.read(); err != nil {
		return nil, err
	}
	n, err := s.find(name)
	if err != nil {
		return nil, err
	}
	return &simFile{s, n}, nil
}

// Open implements FS.
func (s *Sim) Open(name string) (Reader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.read(); err != nil {
		return nil, err
	}
	n, err := s.find(name)
	if err != nil {
		return nil, err
	}
	r := &simReader{s: s, n: n, size: int64(len(n.cache))}
	r.Reader = io.NewSectionReader(r, 0, r.size)
	return r, nil
}

// ReadDisk implements FS. Like O_DIRECT it first writes the dirty sectors
// back, so it shows them, but not the sectors that a failed sync gave up.
func (s *Sim) ReadDisk(name string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.read(); err != nil {
		return nil, err
	}
	n, err := s.find(name)
	if err != nil {
		return nil, err
	}
	out := bytes.Clone(n.cache)
	for sec := range n.lost {
		b := sector(out, sec)
		clear(b)
		copy(b, sector(n.disk, sec))
	}
	return out, nil
}

// Rename implements FS.
func (s *Sim) Rename(from, to string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return err
	}
	n, err := s.find(from)
	if err != nil {
		return err
	}
	delete(s.names, from)
	s.names[to] = n
	return nil
}

// Remove implements FS.
func (s *Sim) Remove(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return err
	}
	if _, err := s.find(name); err != nil {
		return err
	}
	delete(s.names, name)
	return nil
}

// List implements FS.
func (s *Sim) List() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.read(); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(s.names)), nil
}

// SyncDir implements FS.
func (s *Sim) SyncDir() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.step(); err != nil {
		return err
	}
	if s.ops == s.FailSyncAt {
		return ErrSync
	}
	if !s.LieAboutSync {
		s.disk = maps.Clone(s.names)
	}
	return nil
}

// PowerOff cuts the power now. Every later operation fails.
func (s *Sim) PowerOff() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.off = true
}

// PowerLoss returns the directory as the next start finds it. rnd chooses
// which sectors and names that were not synced are there. A nil rnd keeps
// none of them. s cannot be used after that.
func (s *Sim) PowerLoss(rnd *rand.Rand) *Sim {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.off = true
	keep := func() bool { return rnd != nil && rnd.IntN(2) == 0 }
	out := NewSim()
	out.Capacity = s.Capacity
	all := map[string]bool{}
	for name := range s.names {
		all[name] = true
	}
	for name := range s.disk {
		all[name] = true
	}
	after := map[*inode]*inode{}
	for _, name := range slices.Sorted(maps.Keys(all)) {
		n := s.disk[name]
		if now := s.names[name]; now != n && keep() {
			n = now
		}
		if n == nil {
			continue
		}
		if after[n] == nil {
			after[n] = n.powerLoss(keep)
		}
		out.names[name] = after[n]
		out.disk[name] = after[n]
	}
	return out
}

// Restart returns the directory for a new process on a machine that kept its
// power: the page cache is still there, and so are the sectors that a failed
// sync gave up.
func (s *Sim) Restart() *Sim {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.off = true
	return &Sim{names: maps.Clone(s.names), disk: maps.Clone(s.disk), Capacity: s.Capacity}
}

// Change edits the durable and the visible bytes of a file, to model damage.
func (s *Sim) Change(name string, f func(b []byte) []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, err := s.find(name)
	if err != nil {
		return err
	}
	b := f(bytes.Clone(n.cache))
	fresh := &inode{cache: b, disk: bytes.Clone(b), dirty: map[int]bool{}, lost: map[int]bool{}}
	s.names[name], s.disk[name] = fresh, fresh
	return nil
}

func (n *inode) powerLoss(keep func() bool) *inode {
	b := bytes.Clone(n.disk)
	for _, sec := range slices.Sorted(maps.Keys(n.dirty)) {
		if !keep() {
			continue
		}
		src := sector(n.cache, sec)
		if need := sec*SectorSize + len(src); need > len(b) {
			b = append(b, make([]byte, need-len(b))...)
		}
		copy(b[sec*SectorSize:], src)
	}
	return &inode{cache: b, disk: bytes.Clone(b), dirty: map[int]bool{}, lost: map[int]bool{}}
}

// sector returns the part of b that lies in sector sec.
func sector(b []byte, sec int) []byte {
	lo := min(sec*SectorSize, len(b))
	return b[lo:min(lo+SectorSize, len(b))]
}

func (s *Sim) used() int {
	seen := map[*inode]bool{}
	var sum int
	for _, n := range s.names {
		if !seen[n] {
			seen[n] = true
			sum += len(n.cache)
		}
	}
	return sum
}

type simReader struct {
	io.Reader
	s    *Sim
	n    *inode
	size int64
}

func (r *simReader) Size() int64 { return r.size }

func (r *simReader) ReadAt(p []byte, off int64) (int, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if err := r.s.read(); err != nil {
		return 0, err
	}
	return bytes.NewReader(r.n.cache).ReadAt(p, off)
}

func (r *simReader) Close() error { return nil }

type simFile struct {
	s *Sim
	n *inode
}

func (f *simFile) WriteAt(p []byte, off int64) (int, error) {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if f.s.off {
		return 0, ErrPower
	}
	// When the power goes during this write, a part of it can be on the disk.
	// So the write is done, and PowerLoss chooses the sectors.
	cut := f.s.step()
	end := int(off) + len(p)
	if grow := end - len(f.n.cache); grow > 0 {
		if f.s.Capacity > 0 && f.s.used()+grow > f.s.Capacity {
			return 0, syscall.ENOSPC
		}
		f.n.cache = append(f.n.cache, make([]byte, grow)...)
	}
	copy(f.n.cache[off:], p)
	for sec := int(off) / SectorSize; sec*SectorSize < end; sec++ {
		f.n.dirty[sec] = true
		delete(f.n.lost, sec)
	}
	if cut != nil {
		return 0, cut
	}
	return len(p), nil
}

func (f *simFile) Sync() error {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if err := f.s.step(); err != nil {
		return err
	}
	if f.s.ops == f.s.FailSyncAt {
		maps.Copy(f.n.lost, f.n.dirty)
		clear(f.n.dirty)
		return ErrSync
	}
	if f.s.LieAboutSync {
		return nil
	}
	f.s.LargestSync = max(f.s.LargestSync, len(f.n.dirty)*SectorSize)
	for sec := range f.n.dirty {
		src := sector(f.n.cache, sec)
		if need := sec*SectorSize + len(src); need > len(f.n.disk) {
			f.n.disk = append(f.n.disk, make([]byte, need-len(f.n.disk))...)
		}
		copy(f.n.disk[sec*SectorSize:], src)
	}
	clear(f.n.dirty)
	return nil
}

func (f *simFile) Close() error { return nil }
