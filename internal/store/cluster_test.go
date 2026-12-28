package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
	"github.com/tonywonguf/keel/internal/wal"
)

// testCluster runs n nodes on loopback ports in this process.
type testCluster struct {
	t          *testing.T
	mu         sync.Mutex
	nodes      map[uint64]*Node
	peers      map[uint64]string // peer URLs
	clientAddr map[uint64]string
	peerAddr   map[uint64]string
	dirs       map[uint64]string
	tree       lsm.Options
	hc         *http.Client
	disks      map[uint64]*disk.Sim // set: members use these instead of dirs
	change     func(*Config)        // set: the last word on the config of a member
}

const (
	testTick     = 20 * time.Millisecond
	testElection = 10
)

func listenLoopback(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func newTestCluster(t *testing.T, n int, tree lsm.Options) *testCluster {
	t.Helper()
	return newTestClusterOn(t, n, tree, nil)
}

func newTestClusterOn(t *testing.T, n int, tree lsm.Options, disks map[uint64]*disk.Sim) *testCluster {
	t.Helper()
	return newTestClusterWith(t, n, tree, disks, func(*testCluster) {})
}

// prepare runs when all addresses exist and before the first member starts.
func newTestClusterWith(t *testing.T, n int, tree lsm.Options, disks map[uint64]*disk.Sim, prepare func(*testCluster)) *testCluster {
	t.Helper()
	c := &testCluster{
		disks: disks,
		t:     t, nodes: map[uint64]*Node{}, peers: map[uint64]string{},
		clientAddr: map[uint64]string{}, peerAddr: map[uint64]string{}, dirs: map[uint64]string{},
		tree: tree,
		hc:   &http.Client{Timeout: 3 * time.Second},
	}
	pls := map[uint64]net.Listener{}
	cls := map[uint64]net.Listener{}
	for i := 1; i <= n; i++ {
		id := uint64(i)
		pls[id], cls[id] = listenLoopback(t), listenLoopback(t)
		c.peerAddr[id] = pls[id].Addr().String()
		c.clientAddr[id] = cls[id].Addr().String()
		c.peers[id] = "http://" + c.peerAddr[id]
		c.dirs[id] = filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id))
	}
	prepare(c)
	for id := range pls {
		c.startNode(id, false, pls[id], cls[id])
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *testCluster) config(id uint64, join bool) Config {
	peers := map[uint64]string{}
	for k, v := range c.peers {
		peers[k] = v
	}
	var fs disk.FS
	if s := c.disks[id]; s != nil {
		fs = s
	}
	cfg := Config{
		fs: fs, segmentSize: 256 << 10, // small, because tests start many members
		ID: id, Peers: peers, Join: join, DataDir: c.dirs[id],
		ClientAddr: c.clientAddr[id], PeerAddr: c.peerAddr[id],
		Tree: c.tree, TickInterval: testTick, ElectionTick: testElection,
		RequestTimeout: 3 * time.Second,
	}
	if c.change != nil {
		c.change(&cfg)
	}
	return cfg
}

func (c *testCluster) startNode(id uint64, join bool, pl, cl net.Listener) {
	c.t.Helper()
	cfg := c.config(id, join)
	cfg.PeerListener, cfg.ClientListener = pl, cl
	var n *Node
	var err error
	// A just-closed port can take a moment to be free again.
	for range 50 {
		if n, err = Start(cfg); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("start node %d: %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
}

// addNode prepares addresses for a new member and returns its peer URL.
func (c *testCluster) addNode(id uint64) (string, net.Listener, net.Listener) {
	pl, cl := listenLoopback(c.t), listenLoopback(c.t)
	c.peerAddr[id], c.clientAddr[id] = pl.Addr().String(), cl.Addr().String()
	c.peers[id] = "http://" + c.peerAddr[id]
	c.dirs[id] = filepath.Join(c.t.TempDir(), fmt.Sprintf("n%d", id))
	return c.peers[id], pl, cl
}

func (c *testCluster) node(id uint64) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *testCluster) live() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for id := range c.nodes {
		ids = append(ids, id)
	}
	return ids
}

func (c *testCluster) kill(id uint64) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		if err := n.Stop(); err != nil {
			c.t.Errorf("stop %d: %v", id, err)
		}
	}
}

func (c *testCluster) restart(id uint64) { c.startNode(id, false, nil, nil) }

func (c *testCluster) stopAll() {
	for _, id := range c.live() {
		c.kill(id)
	}
}

func (c *testCluster) client(id uint64) *Client {
	return &Client{BaseURL: "http://" + c.clientAddr[id], HTTP: c.hc}
}

// waitLeader waits until every live node (except the ignored ones) agrees on
// one leader that is itself live.
func (c *testCluster) waitLeader(ignore ...uint64) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	skip := map[uint64]bool{}
	for _, id := range ignore {
		skip[id] = true
	}
	for time.Now().Before(deadline) {
		var lead uint64
		agree := true
		for _, id := range c.live() {
			if skip[id] {
				continue
			}
			st := c.node(id)
			if st == nil {
				agree = false
				break
			}
			l := st.lead.Load()
			if l == 0 || (lead != 0 && l != lead) {
				agree = false
				break
			}
			lead = l
		}
		if agree && lead != 0 && c.node(lead) != nil && !skip[lead] {
			return lead
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("no agreed leader")
	return 0
}

// waitApplied waits until node id has applied at least index.
func (c *testCluster) waitApplied(id, index uint64) {
	c.t.Helper()
	waitFor(c.t, fmt.Sprintf("entry %d on member %d", index, id), func() bool { return c.node(id).Status().Applied >= index })
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %s", what)
		}
	}
}

// localValue reads the tree of one member, without raft.
func (c *testCluster) localValue(id uint64, key string) (v string, ok bool) {
	c.t.Helper()
	var err error
	if e := c.node(id).ask(func(m *member) {
		var b []byte
		b, ok, err = m.tree.Get(key)
		v = string(b)
	}); e != nil || err != nil {
		c.t.Fatal(e, err)
	}
	return v, ok
}

// tiny makes a flush after about 20 small writes.
var tiny = lsm.Options{MemtableSize: 2000, TableSize: 2000, Level1Size: 6000}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestClusterPutGet(t *testing.T) {
	for _, n := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d nodes", n), func(t *testing.T) {
			c := newTestCluster(t, n, lsm.Options{})
			c.waitLeader()
			ctx := ctxT(t, 20*time.Second)
			for i := uint64(1); i <= uint64(n); i++ {
				// Writes through every node, including followers (forwarded by raft).
				if err := c.client(i).Put(ctx, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
					t.Fatalf("put via %d: %v", i, err)
				}
			}
			for i := uint64(1); i <= uint64(n); i++ {
				for j := uint64(1); j <= uint64(n); j++ {
					v, err := c.client(j).Get(ctx, fmt.Sprintf("k%d", i))
					if err != nil || v != fmt.Sprintf("v%d", i) {
						t.Fatalf("get k%d via %d = %q, %v", i, j, v, err)
					}
				}
			}
			ok, cur, err := c.client(2).CAS(ctx, "k1", "v1", "w1")
			if err != nil || !ok || cur != "w1" {
				t.Fatalf("cas = %v %q %v", ok, cur, err)
			}
			ok, cur, err = c.client(3).CAS(ctx, "k1", "v1", "z")
			if err != nil || ok || cur != "w1" {
				t.Fatalf("stale cas = %v %q %v", ok, cur, err)
			}
			if _, err := c.client(1).Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing = %v", err)
			}
			st, err := c.client(1).Status(ctx)
			if err != nil || len(st.Members) != n || st.Leader == 0 || st.Term == 0 || st.Commit == 0 {
				t.Fatalf("status = %+v, %v", st, err)
			}
			for i := uint64(1); i <= uint64(n); i++ {
				deadline := time.Now().Add(5 * time.Second)
				for !c.node(i).Ready() {
					if time.Now().After(deadline) {
						t.Fatalf("node %d never ready", i)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		})
	}
}

func putN(t *testing.T, c *testCluster, via uint64, prefix string, n int) {
	t.Helper()
	ctx := ctxT(t, 60*time.Second)
	for i := range n {
		if err := c.client(via).Put(ctx, fmt.Sprintf("%s%d", prefix, i), fmt.Sprintf("val%d", i)); err != nil {
			t.Fatalf("put %s%d via %d: %v", prefix, i, via, err)
		}
	}
}

func checkN(t *testing.T, c *testCluster, via uint64, prefix string, n int) {
	t.Helper()
	ctx := ctxT(t, 60*time.Second)
	for i := range n {
		v, err := c.client(via).Get(ctx, fmt.Sprintf("%s%d", prefix, i))
		if err != nil || v != fmt.Sprintf("val%d", i) {
			t.Fatalf("get %s%d via %d = %q, %v", prefix, i, via, v, err)
		}
	}
}

func otherThan(ids []uint64, not ...uint64) uint64 {
	for _, id := range ids {
		ok := true
		for _, x := range not {
			if id == x {
				ok = false
			}
		}
		if ok {
			return id
		}
	}
	return 0
}

func TestLeaderKill(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d nodes", size), func(t *testing.T) {
			c := newTestCluster(t, size, lsm.Options{})
			lead := c.waitLeader()
			putN(t, c, otherThan(c.live(), lead), "a", 20)

			// Kill leaders until only a bare majority is left.
			var killed []uint64
			for len(c.live()) > size/2+1 {
				lead = c.waitLeader()
				c.kill(lead)
				killed = append(killed, lead)
				newLead := c.waitLeader()
				if newLead == lead {
					t.Fatalf("leader did not change")
				}
				putN(t, c, newLead, fmt.Sprintf("b%d-", len(killed)), 10)
			}
			for _, id := range c.live() {
				checkN(t, c, id, "a", 20)
			}
			// Restart the killed nodes; they must catch up from their WAL and the leader.
			for _, id := range killed {
				c.restart(id)
			}
			lead = c.waitLeader()
			commit := c.node(lead).Status().Commit
			for _, id := range killed {
				c.waitApplied(id, commit)
				if v, ok := c.localValue(id, "a19"); !ok || v != "val19" {
					t.Fatalf("restarted node %d local a19 = %q %v", id, v, ok)
				}
				checkN(t, c, id, "b1-", 10)
			}
		})
	}
}

// tableFiles returns the table files in the directory of a member.
func (c *testCluster) tableFiles(id uint64) []string {
	names, err := filepath.Glob(filepath.Join(c.dirs[id], "*.tbl"))
	if err != nil {
		c.t.Fatal(err)
	}
	return names
}

func (c *testCluster) firstInMemory(id uint64) (first uint64) {
	_ = c.node(id).ask(func(m *member) { first, _ = m.storage.FirstIndex() })
	return first
}

// A follower that was away while the leader dropped the entries from its log
// gets the files of the leader.
func TestCatchUpWithFiles(t *testing.T) {
	c := newTestCluster(t, 3, tiny)
	lead := c.waitLeader()
	f := otherThan(c.live(), lead)
	putN(t, c, lead, "pre", 10)
	c.kill(f)
	putN(t, c, lead, "k", 120)
	if first := c.firstInMemory(lead); first < 30 {
		t.Fatalf("the leader has its log from %d on", first)
	}
	c.restart(f)
	commit := c.node(lead).Status().Commit
	c.waitApplied(f, commit)
	check := func() {
		t.Helper()
		for i := range 120 {
			if v, ok := c.localValue(f, fmt.Sprintf("k%d", i)); !ok || v != fmt.Sprintf("val%d", i) {
				t.Fatalf("follower k%d = %q %v", i, v, ok)
			}
		}
	}
	check()
	// It can start again from its own files and log.
	c.kill(f)
	c.restart(f)
	c.waitApplied(f, commit)
	check()
	// With no writes after the restart, the gauges show what was recovered.
	m := c.node(f).metric
	if gc, ga := testutil.ToFloat64(m.commit), testutil.ToFloat64(m.applied); gc < float64(commit) || ga < 20 || gc < ga {
		t.Errorf("after restart: commit gauge %v, applied gauge %v, cluster commit %d", gc, ga, commit)
	}
	if testutil.ToFloat64(m.term) < 1 {
		t.Error("term gauge is 0 after restart")
	}
	for _, id := range c.live() {
		waitFor(t, "end of the jobs", func() bool { return len(c.tableFiles(id)) == len(c.tables(id)) })
	}
}

func (c *testCluster) tables(id uint64) (names []lsm.Table) {
	_ = c.node(id).ask(func(m *member) { names = m.tree.List() })
	return names
}

// The state can be larger than one raft message.
func TestManyBytesReachAFollower(t *testing.T) {
	c := newTestCluster(t, 3, lsm.Options{MemtableSize: 8 << 20})
	lead := c.waitLeader()
	away := otherThan(c.live(), lead)
	c.kill(away)
	v := strings.Repeat("v", 1<<20-100)
	ctx := ctxT(t, 60*time.Second)
	for i := range 80 { // 80 MiB; a message can have 64 MiB
		if err := c.client(lead).Put(ctx, fmt.Sprintf("big%d", i), v); err != nil {
			t.Fatal(err)
		}
	}
	if first := c.firstInMemory(lead); first < 20 {
		t.Fatalf("the leader has its log from %d on", first)
	}
	c.restart(away)
	c.waitApplied(away, c.node(lead).Status().Applied)
	if got, ok := c.localValue(away, "big0"); !ok || got != v {
		t.Errorf("big0 has %d bytes on the follower, want %d", len(got), len(v))
	}
}

// A new member needs files that know it, also when no write comes after it.
func TestNewMemberWithoutLaterWrites(t *testing.T) {
	c := newTestCluster(t, 3, tiny)
	lead := c.waitLeader()
	putN(t, c, lead, "k", 120)
	url, pl, cl := c.addNode(4)
	if err := c.client(lead).AddMember(ctxT(t, 10*time.Second), 4, url, false); err != nil {
		t.Fatal(err)
	}
	c.startNode(4, true, pl, cl)
	c.waitApplied(4, c.node(lead).Status().Commit)
	if v, ok := c.localValue(4, "k0"); !ok || v != "val0" {
		t.Errorf("k0 = %q %v", v, ok)
	}
}

// A member must not start with an older state when a file is damaged or
// missing. Its content was confirmed.
func TestDamagedTable(t *testing.T) {
	c := newTestCluster(t, 3, tiny)
	lead := c.waitLeader()
	putN(t, c, lead, "k", 120)
	f := otherThan(c.live(), lead)
	c.waitApplied(f, c.node(lead).Status().Commit)
	c.kill(f)
	files := c.tableFiles(f)
	if len(files) == 0 {
		t.Fatal("no tables")
	}
	good, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(files[0], good[:len(good)-1], 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := Start(c.config(f, false)); !errors.Is(err, lsm.ErrDamaged) {
		t.Errorf("start with a short table: %v", err)
	}
	if err := os.Remove(files[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := Start(c.config(f, false)); err == nil {
		t.Error("start without a table")
	}
	if err := os.WriteFile(files[0], good, 0o640); err != nil {
		t.Fatal(err)
	}
	c.restart(f)
	c.waitApplied(f, c.node(lead).Status().Commit)
}

// TestFullRestart stops every node and starts them again from disk.
func TestFullRestart(t *testing.T) {
	c := newTestCluster(t, 3, tiny)
	c.waitLeader()
	putN(t, c, 1, "k", 60)
	c.stopAll()
	for id := uint64(1); id <= 3; id++ {
		c.restart(id)
	}
	c.waitLeader()
	for id := uint64(1); id <= 3; id++ {
		checkN(t, c, id, "k", 60)
	}
	putN(t, c, 2, "after", 5)
	checkN(t, c, 3, "after", 5)
}

func TestPartitionLeader(t *testing.T) {
	c := newTestCluster(t, 3, lsm.Options{})
	old := c.waitLeader()
	putN(t, c, old, "pre", 5)
	others := []uint64{}
	for _, id := range c.live() {
		if id != old {
			others = append(others, id)
		}
	}
	ctx := ctxT(t, 30*time.Second)
	if err := c.client(old).Partition(ctx, others); err != nil {
		t.Fatal(err)
	}
	st, _ := c.client(old).Status(ctx)
	if len(st.Partitioned) != 2 {
		t.Fatalf("status partitioned = %v", st.Partitioned)
	}
	newLead := c.waitLeader(old)
	if newLead == old {
		t.Fatal("isolated leader still leads the majority")
	}
	putN(t, c, newLead, "during", 10)

	// The isolated node can neither write nor read.
	sctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	err := c.client(old).Put(sctx, "lost", "x")
	cancel()
	if err == nil {
		t.Fatal("write on the isolated node succeeded")
	}
	sctx, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = c.client(old).Get(sctx, "during0")
	cancel()
	if err == nil {
		t.Fatal("read on the isolated node succeeded")
	}
	// The old leader steps down (check quorum).
	deadline := time.Now().Add(5 * time.Second)
	for c.node(old).lead.Load() == old {
		if time.Now().After(deadline) {
			t.Fatal("isolated leader did not step down")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := c.client(old).Heal(ctx); err != nil {
		t.Fatal(err)
	}
	lead := c.waitLeader()
	c.waitApplied(old, c.node(lead).Status().Commit)
	checkN(t, c, old, "during", 10)
	checkN(t, c, old, "pre", 5)
}

func TestMembership(t *testing.T) {
	c := newTestCluster(t, 3, lsm.Options{})
	lead := c.waitLeader()
	putN(t, c, lead, "k", 10)
	ctx := ctxT(t, 60*time.Second)

	// Add node 4 through a follower, then start it with Join.
	url, pl, cl := c.addNode(4)
	if err := c.client(otherThan(c.live(), lead)).AddMember(ctx, 4, url, false); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := c.client(1).AddMember(ctx, 4, url, false); err == nil {
		t.Fatal("adding an existing member succeeded")
	}
	c.startNode(4, true, pl, cl)
	lead = c.waitLeader()
	c.waitApplied(4, c.node(lead).Status().Commit)
	checkN(t, c, 4, "k", 10)
	st := c.node(4).Status()
	if len(st.Members) != 4 || st.Members[3].PeerURL != url {
		t.Fatalf("members on new node = %+v", st.Members)
	}

	// Remove a follower that is not node 4.
	victim := otherThan([]uint64{1, 2, 3}, lead)
	if err := c.client(4).RemoveMember(ctx, victim); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := c.client(4).RemoveMember(ctx, victim); err == nil {
		t.Fatal("removing a non-member succeeded")
	}
	deadline := time.Now().Add(5 * time.Second)
	for !c.node(victim).Status().Removed || c.node(victim).Ready() {
		if time.Now().After(deadline) {
			t.Fatal("removed node did not learn its removal")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Only the removed node marks itself removed.
	for _, id := range c.live() {
		if id != victim && c.node(id).Status().Removed {
			t.Fatalf("node %d marked itself removed after removal of %d", id, victim)
		}
	}
	c.kill(victim)
	lead = c.waitLeader()
	st = c.node(lead).Status()
	if len(st.Members) != 3 {
		t.Fatalf("members after remove = %+v", st.Members)
	}
	for _, m := range st.Members {
		if m.ID == victim {
			t.Fatalf("victim still a member: %+v", st.Members)
		}
	}
	putN(t, c, 4, "after", 5)
	checkN(t, c, lead, "after", 5)

	// A restart of the joined node recovers its membership from disk.
	c.kill(4)
	c.startNode(4, true, nil, nil)
	lead = c.waitLeader()
	c.waitApplied(4, c.node(lead).Status().Commit)
	if st := c.node(4).Status(); len(st.Members) != 3 {
		t.Fatalf("members after restart of 4 = %+v", st.Members)
	}
}

func TestLeaderTransfer(t *testing.T) {
	c := newTestCluster(t, 3, lsm.Options{})
	lead := c.waitLeader()
	to := otherThan(c.live(), lead)
	ctx := ctxT(t, 20*time.Second)
	// Ask a follower that is not the target, to test forwarding.
	via := otherThan(c.live(), lead, to)
	if err := c.client(via).TransferLeader(ctx, to); err != nil {
		t.Fatal(err)
	}
	if got := c.waitLeader(); got != to {
		t.Fatalf("leader = %d, want %d", got, to)
	}
	// Every node saw at least two leaders (the first one and the target),
	// and only the target reports is_leader = 1.
	metricsOK := func() string {
		for _, id := range c.live() {
			if n := testutil.ToFloat64(c.node(id).metric.leaderChanges); n < 2 {
				return fmt.Sprintf("node %d counted %v leader changes, want >= 2", id, n)
			}
			if got := testutil.ToFloat64(c.node(id).metric.isLeader); (got == 1) != (id == to) {
				return fmt.Sprintf("node %d is_leader = %v", id, got)
			}
		}
		return ""
	}
	for deadline := time.Now().Add(3 * time.Second); metricsOK() != ""; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(metricsOK())
		}
	}
	if got, want := c.node(via).ClientURL(), "http://"+c.clientAddr[via]; got != want {
		t.Errorf("ClientURL = %q, want %q", got, want)
	}
	if got := c.node(via).PeerURL(); !strings.HasPrefix(got, "http://127.0.0.1:") {
		t.Errorf("PeerURL = %q", got)
	}
	if err := c.client(via).TransferLeader(ctx, 99); err == nil {
		t.Fatal("transfer to a non-member succeeded")
	}
	// Graceful shutdown of the leader hands leadership off first.
	n := c.node(to)
	c.mu.Lock()
	delete(c.nodes, to)
	c.mu.Unlock()
	if err := n.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	// The handoff is done when Shutdown returns: a remaining node already
	// leads, long before an election timeout could elect one.
	handedOff := false
	for _, id := range c.live() {
		if c.node(id).Status().Leader == id {
			handedOff = true
		}
	}
	if !handedOff {
		t.Fatal("no remaining node leads right after Shutdown of the leader")
	}
	newLead := c.waitLeader()
	if newLead == to {
		t.Fatal("leadership not moved on shutdown")
	}
	putN(t, c, newLead, "x", 3)
}

// With one follower dead the leader must hand over to the live one on a
// graceful stop, also when the dead one had the complete log.
func TestShutdownWithDeadFollower(t *testing.T) {
	for _, dead := range []uint64{2, 3} {
		for _, wait := range []time.Duration{0, 300 * time.Millisecond} {
			t.Run(fmt.Sprintf("dead %d for %v", dead, wait), func(t *testing.T) {
				// Simulated disks: this test is about time, and a real sync
				// can take longer than the election timeout of the tests.
				c := newTestClusterOn(t, 3, lsm.Options{}, map[uint64]*disk.Sim{1: disk.NewSim(), 2: disk.NewSim(), 3: disk.NewSim()})
				ctx := ctxT(t, 20*time.Second)
				if lead := c.waitLeader(); lead != 1 {
					if err := c.client(lead).TransferLeader(ctx, 1); err != nil {
						t.Fatal(err)
					}
				}
				putN(t, c, 1, "a", 3)
				n, live := c.node(1), c.node(5-dead)
				waitFor(t, "complete log on all members", func() bool { return c.node(dead).Status().Applied == n.Status().Applied })
				c.kill(dead)
				time.Sleep(wait)
				stopped := make(chan error, 1)
				go func() { stopped <- n.Shutdown(ctx) }()
				// It leads only for a moment: with one of three members it
				// loses the quorum again.
				waitFor(t, "hand-off to the live member", func() bool { return live.Status().Leader == live.ID() })
				if err := <-stopped; err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestStartErrors(t *testing.T) {
	dir := t.TempDir()
	tests := []struct {
		name string
		cfg  Config
	}{
		{"no id", Config{DataDir: dir, Peers: map[uint64]string{1: "http://x"}}},
		{"no dir", Config{ID: 1, Peers: map[uint64]string{1: "http://x"}}},
		{"self not in peers", Config{ID: 2, DataDir: dir, Peers: map[uint64]string{1: "http://x"}}},
	}
	for _, tc := range tests {
		if _, err := Start(tc.cfg); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", tc.name, err)
		}
	}
	cfg := func(files map[string]string) Config {
		dir := t.TempDir()
		for name, data := range files {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o640); err != nil {
				t.Fatal(err)
			}
		}
		return Config{ID: 1, DataDir: dir, Peers: map[uint64]string{1: "http://127.0.0.1:1"}, ClientAddr: "127.0.0.1:0", PeerAddr: "127.0.0.1:0"}
	}
	for name, tc := range map[string]struct {
		files map[string]string
		want  error
	}{
		"damaged log":                  {map[string]string{"wal-0000000000000001.seg": "some garbage"}, wal.ErrDamaged},
		"table without a log":          {map[string]string{"0000000000000001.tbl": "x"}, wal.ErrDamaged},
		"directory of the old version": {map[string]string{"wal.log": ""}, ErrInvalid},
	} {
		if _, err := Start(cfg(tc.files)); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	// A busy port fails the start and releases the WAL.
	ln := listenLoopback(t)
	defer ln.Close()
	if _, err := Start(Config{ID: 1, DataDir: t.TempDir(), Peers: map[uint64]string{1: "http://x"}, ClientAddr: "127.0.0.1:0", PeerAddr: ln.Addr().String()}); err == nil {
		t.Error("start on a busy port succeeded")
	}
}
