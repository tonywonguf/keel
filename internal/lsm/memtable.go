package lsm

import (
	"math/rand/v2"
	"sync/atomic"
)

// entry is one version of a key.
type entry struct {
	key   string
	seq   uint64 // raft index of the write
	value []byte
	del   bool // a delete marker, with no value
}

// size is about what the entry needs in memory.
func (e *entry) size() int { return len(e.key) + len(e.value) + 100 }

// before is the order of all sorted data: by key, and for one key the newest
// version first.
func (e *entry) before(key string, seq uint64) bool {
	return e.key < key || e.key == key && e.seq > seq
}

const maxHeight = 16

// memtable is a skip list. One goroutine adds entries, and any number of
// goroutines read at the same time without a lock. A new node gets its links
// from the lowest level up. So a reader that finds it at one level finds its
// links at all lower levels too.
type memtable struct {
	head *node
	size int // only for the goroutine that adds
	rnd  *rand.Rand
}

type node struct {
	entry
	next []atomic.Pointer[node]
}

func newMemtable() *memtable {
	return &memtable{head: &node{next: make([]atomic.Pointer[node], maxHeight)}, rnd: rand.New(rand.NewPCG(1, 2))}
}

func (m *memtable) add(e entry) {
	height := 1
	for height < maxHeight && m.rnd.IntN(4) == 0 {
		height++
	}
	n := &node{entry: e, next: make([]atomic.Pointer[node], height)}
	var before [maxHeight]*node // the last node before n at each level
	at := m.head
	for level := maxHeight - 1; level >= 0; level-- {
		for next := at.next[level].Load(); next != nil && next.before(e.key, e.seq); next = at.next[level].Load() {
			at = next
		}
		before[level] = at
	}
	for level := range height {
		n.next[level].Store(before[level].next[level].Load())
		before[level].next[level].Store(n)
	}
	m.size += e.size()
}

// seek returns the first node that is not before (key, seq). So it is the
// newest version of key that is not newer than seq, if there is one.
func (m *memtable) seek(key string, seq uint64) *node {
	at := m.head
	var next *node
	for level := maxHeight - 1; level >= 0; level-- {
		for next = at.next[level].Load(); next != nil && next.before(key, seq); next = at.next[level].Load() {
			at = next
		}
	}
	// Not at.next[0] again: a new node can be there since the comparison.
	return next
}

// memSource reads a memtable in order and leaves out versions after seq.
type memSource struct {
	n   *node
	seq uint64
	e   entry
}

func (m *memtable) source(start string, seq uint64) source {
	return &memSource{n: m.seek(start, seq), seq: seq}
}

func (s *memSource) next() (*entry, error) {
	for s.n != nil && s.n.seq > s.seq {
		s.n = s.n.next[0].Load()
	}
	if s.n == nil {
		return nil, nil
	}
	s.e = s.n.entry
	s.n = s.n.next[0].Load()
	return &s.e, nil
}
