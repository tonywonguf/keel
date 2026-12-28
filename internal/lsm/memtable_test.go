package lsm

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// A read must find a key at each moment while another goroutine adds other
// keys, here always directly before the key of the read. The race detector does
// not see a mistake in this code, because all pointers are atomic. The
// simulation does not see it, because it has one goroutine.
func TestMemtableReadDuringAdd(t *testing.T) {
	const keys = 200_000
	m := newMemtable()
	m.add(entry{key: "z", seq: 1, value: []byte("old")})
	var ended atomic.Bool
	go func() {
		defer ended.Store(true)
		for i := range uint64(keys) {
			m.add(entry{key: fmt.Sprintf("k%06d", i), seq: i + 2})
		}
	}()
	reads, missed := 0, 0
	for !ended.Load() {
		reads++
		if n := m.seek("z", 1); n == nil || n.key != "z" {
			missed++
		}
	}
	if missed > 0 {
		t.Fatalf("%d of %d reads did not find a key that is there", missed, reads)
	}
	for i := range keys {
		key := fmt.Sprintf("k%06d", i)
		if n := m.seek(key, keys+2); n == nil || n.key != key {
			t.Fatalf("%s is not there", key)
		}
	}
}
