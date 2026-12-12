package kv

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestStateMachineApply(t *testing.T) {
	tests := []struct {
		name    string
		start   map[string]string
		cmd     command
		want    applyResult
		wantMap map[string]string
		wantErr bool
	}{
		{"put new", nil, command{Op: opPut, Key: "a", Value: "1"}, applyResult{OK: true, Value: "1"}, map[string]string{"a": "1"}, false},
		{"put overwrite", map[string]string{"a": "1"}, command{Op: opPut, Key: "a", Value: "2"}, applyResult{OK: true, Value: "2"}, map[string]string{"a": "2"}, false},
		{"put empty value", nil, command{Op: opPut, Key: "a"}, applyResult{OK: true}, map[string]string{"a": ""}, false},
		{"cas match", map[string]string{"a": "1"}, command{Op: opCAS, Key: "a", Old: "1", New: "2"}, applyResult{OK: true, Value: "2"}, map[string]string{"a": "2"}, false},
		{"cas mismatch", map[string]string{"a": "1"}, command{Op: opCAS, Key: "a", Old: "9", New: "2"}, applyResult{OK: false, Value: "1"}, map[string]string{"a": "1"}, false},
		{"cas missing key as empty", nil, command{Op: opCAS, Key: "a", Old: "", New: "x"}, applyResult{OK: true, Value: "x"}, map[string]string{"a": "x"}, false},
		{"cas missing key mismatch", nil, command{Op: opCAS, Key: "a", Old: "y", New: "x"}, applyResult{OK: false, Value: ""}, map[string]string{}, false},
		{"unknown op", nil, command{Op: "del", Key: "a"}, applyResult{}, map[string]string{}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sm := newStateMachine()
			maps.Copy(sm.data, tc.start)
			got, err := sm.apply(tc.cmd)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("result = %+v, want %+v", got, tc.want)
			}
			if !maps.Equal(sm.data, tc.wantMap) {
				t.Errorf("map = %v, want %v", sm.data, tc.wantMap)
			}
		})
	}
}

func TestSnapshotDataRoundTrip(t *testing.T) {
	kv := map[string]string{"a": "1", "b/c": "2"}
	peers := map[uint64]string{1: "http://a:2380", 4: "http://d:2380"}
	b, err := encodeSnapshot(kv, peers, map[uint64]bool{5: true, 2: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err := decodeSnapshot(b)
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(d.KV, kv) || !maps.Equal(d.Peers, peers) || len(d.Removed) != 2 || d.Removed[0] != 2 || d.Removed[1] != 5 {
		t.Fatalf("round trip = %+v", d)
	}
	d, err = decodeSnapshot(nil)
	if err != nil || d.KV == nil || d.Peers == nil {
		t.Fatalf("empty = %+v, %v", d, err)
	}
	d, err = decodeSnapshot([]byte(`{}`))
	if err != nil || d.KV == nil || d.Peers == nil {
		t.Fatalf("{} = %+v, %v", d, err)
	}
	if _, err := decodeSnapshot([]byte("not json")); err == nil {
		t.Fatal("want error for bad data")
	}
	sm := newStateMachine()
	sm.data["x"] = "y"
	c := sm.clone()
	c["x"] = "z"
	if sm.data["x"] != "y" {
		t.Fatal("clone shares the map")
	}
}

func TestReady(t *testing.T) {
	for _, c := range []struct {
		name                     string
		removed, stopped         bool
		lead, applied, commit, m uint64
		want                     bool
	}{
		{"caught up", false, false, 1, 10, 10, 5, true},
		{"lag at limit", false, false, 1, 5, 10, 5, true},
		{"lag over limit", false, false, 1, 4, 10, 5, false},
		{"no leader", false, false, 0, 10, 10, 5, false},
		{"removed", true, false, 1, 10, 10, 5, false},
		{"stopped", false, true, 1, 10, 10, 5, false},
	} {
		if got := ready(c.removed, c.stopped, c.lead, c.applied, c.commit, c.m); got != c.want {
			t.Errorf("%s: ready = %v, want %v", c.name, got, c.want)
		}
	}
	var cfg Config
	cfg.setDefaults()
	if cfg.ReadyMaxLag != 1000 {
		t.Errorf("default ReadyMaxLag = %d", cfg.ReadyMaxLag)
	}
	cfg = Config{ReadyMaxLag: 7}
	cfg.setDefaults()
	if cfg.ReadyMaxLag != 7 {
		t.Errorf("ReadyMaxLag overridden to %d", cfg.ReadyMaxLag)
	}
}

func TestConfigDefaults(t *testing.T) {
	var c Config
	c.setDefaults()
	if c.ClientAddr != ":8080" || c.PeerAddr != ":2380" || c.SnapshotEvery != 10000 ||
		c.TickInterval != 100*time.Millisecond || c.ElectionTick != 10 || c.HeartbeatTick != 1 ||
		c.RequestTimeout != 5*time.Second || c.Logger == nil {
		t.Fatalf("defaults = %+v", c)
	}
	set := Config{ClientAddr: "a", PeerAddr: "b", SnapshotEvery: 3, TickInterval: time.Second,
		ElectionTick: 4, HeartbeatTick: 2, RequestTimeout: time.Minute}
	got := set
	got.setDefaults()
	got.Logger = nil
	if got.ClientAddr != "a" || got.PeerAddr != "b" || got.SnapshotEvery != 3 || got.TickInterval != time.Second ||
		got.ElectionTick != 4 || got.HeartbeatTick != 2 || got.RequestTimeout != time.Minute {
		t.Fatalf("set values changed: %+v", got)
	}
}

func TestCtxErr(t *testing.T) {
	n := &Node{stopc: make(chan struct{})}
	live := context.Background()
	other := errors.New("other")
	if got := n.ctxErr(live, other); got != other {
		t.Fatalf("live ctx, other error: got %v", got)
	}
	if got := n.ctxErr(live, context.DeadlineExceeded); got != ErrTimeout {
		t.Fatalf("deadline error: got %v", got)
	}
	if got := n.ctxErr(live, raft.ErrStopped); got != ErrStopped {
		t.Fatalf("raft stopped: got %v", got)
	}
	done, cancel := context.WithCancel(live)
	cancel()
	if got := n.ctxErr(done, other); got != ErrTimeout {
		t.Fatalf("done ctx: got %v", got)
	}
	close(n.stopc)
	if got := n.ctxErr(live, other); got != ErrStopped {
		t.Fatalf("stopped node: got %v", got)
	}
}

// TestStoredEntries: the entries in raft storage that a WAL rewrite keeps,
// also when there is exactly one.
func TestStoredEntries(t *testing.T) {
	n := &Node{storage: raft.NewMemoryStorage()}
	if ents, err := n.storedEntries(); err != nil || len(ents) != 0 {
		t.Fatalf("empty storage: %v %v", ents, err)
	}
	if err := n.storage.Append([]*pb.Entry{ent(1, 1, "a")}); err != nil {
		t.Fatal(err)
	}
	if ents, err := n.storedEntries(); err != nil || len(ents) != 1 || ents[0].GetIndex() != 1 {
		t.Fatalf("one entry: %v %v", ents, err)
	}
	if err := n.storage.Append([]*pb.Entry{ent(2, 1, "b"), ent(3, 1, "c")}); err != nil {
		t.Fatal(err)
	}
	if ents, err := n.storedEntries(); err != nil || len(ents) != 3 {
		t.Fatalf("three entries: %v %v", ents, err)
	}
}
