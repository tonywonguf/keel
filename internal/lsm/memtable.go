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
// goroutines read at the same time without a lock: a new node is complete
// before a pointer to it becomes visible.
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
	at := m.head
	for level := maxHeight - 1; level >= 0; level-- {
		next := at.next[level].Load()
		for next != nil && next.before(e.key, e.seq) {
			at, next = next, next.next[level].Load()
		}
		if level < height {
			n.next[level].Store(next)
			at.next[level].Store(n)
		}
	}
	m.size += e.size()
}

// seek returns the first node that is not before (key, seq). So it is the
// newest version of key that is not newer than seq, if there is one.
func (m *memtable) seek(key string, seq uint64) *node {
	at := m.head
	for level := maxHeight - 1; level >= 0; level-- {
		for next := at.next[level].Load(); next != nil && next.before(key, seq); next = at.next[level].Load() {
			at = next
		}
	}
	return at.next[0].Load()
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
