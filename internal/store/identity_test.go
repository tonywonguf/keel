package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tonywonguf/keel/internal/lsm"
)

func TestMemberID(t *testing.T) {
	c := newTestClusterOn(t, 3, lsm.Options{}, simDisks(3))
	lead := c.waitLeader()
	ctx := ctxT(t, 20*time.Second)
	dir := t.TempDir()
	const self = "http://pod-3:2380"
	peers := []string{"http://127.0.0.1:1", c.peers[1], c.peers[2], c.peers[3]} // the first one is dead

	// Before the member is added, nobody knows it.
	short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if _, err := MemberID(short, dir, peers, self); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("before the add: %v", err)
	}
	got := make(chan uint64, 1)
	go func() {
		id, err := MemberID(ctx, dir, peers, self)
		if err != nil {
			t.Error(err)
		}
		got <- id
	}()
	if err := c.client(lead).AddMember(ctx, 0, self, true); err != nil {
		t.Fatal(err)
	}
	if id := <-got; id != 4 {
		t.Fatalf("id = %d, want 4", id)
	}
	for _, id := range []uint64{0, 9} { // the answer to the first call was lost, for example
		if err := c.client(lead).AddMember(ctx, id, self, true); err == nil {
			t.Errorf("a second member at one address with id %d", id)
		}
	}
	// The next process at this address has another id, but this one keeps its own.
	if err := c.client(lead).RemoveMember(ctx, 4); err != nil {
		t.Fatal(err)
	}
	if err := c.client(lead).AddMember(ctx, 0, self, true); err != nil {
		t.Fatal(err)
	}
	if id, err := MemberID(ctx, dir, nil, self); id != 4 || err != nil {
		t.Errorf("second start: %d, %v, want 4", id, err)
	}
	if id, err := MemberID(ctx, t.TempDir(), peers, self); id != 5 || err != nil {
		t.Errorf("new process: %d, %v, want 5", id, err)
	}
	// The power went before the content was on the disk.
	if err := os.WriteFile(filepath.Join(dir, idFile), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if id, err := MemberID(ctx, dir, peers, self); id != 5 || err != nil {
		t.Errorf("empty file: %d, %v, want 5", id, err)
	}
	// A log without an id belongs to some other member.
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "wal-0000000000000001.seg"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := MemberID(ctx, other, peers, self); !errors.Is(err, ErrInvalid) {
		t.Errorf("log without an id: %v", err)
	}
}

// Ids of members grow, also when the one with the highest id is gone.
func TestNextID(t *testing.T) {
	c := newTestClusterOn(t, 3, lsm.Options{}, simDisks(3))
	cl, ctx := c.client(c.waitLeader()), ctxT(t, 10*time.Second)
	for want := uint64(4); want <= 6; want++ {
		if err := cl.AddMember(ctx, 0, "http://127.0.0.1:1", true); err != nil {
			t.Fatal(err)
		}
		st, err := cl.Status(ctx)
		if err != nil || len(st.Members) != 4 || st.Members[3].ID != want {
			t.Fatalf("members %+v, want the new id %d, %v", st.Members, want, err)
		}
		if err := cl.RemoveMember(ctx, want); err != nil {
			t.Fatal(err)
		}
	}
}
