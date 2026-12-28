// Package store is a replicated key-value store: raft from
// go.etcd.io/raft/v3, one log (package wal) and one merge tree (package lsm).
//
// A write goes into the raft log on a majority of the members and then into the
// tree of each member. The raft log is also the log of the tree: when the tree
// has written its memory table to a file, the log records the list of files,
// and what is before that is not needed any more.
//
// The member type has all the rules and no goroutines. Node runs it: one
// goroutine calls the member, one writes the log, one at a time flushes or
// merges, and each other member has one that sends.
package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
	"github.com/tonywonguf/keel/internal/wal"
)

// slowSync is worth a line in the log: half of the default election timeout.
const slowSync = 500 * time.Millisecond

// Errors of a request. The HTTP layer maps them to status codes.
var (
	ErrNotFound = errors.New("store: key not found")
	// ErrDropped means that raft never got the write. It will not happen.
	ErrDropped = errors.New("store: no leader took the write; not applied")
	// ErrTimeout means that the time is over. A write may still happen.
	ErrTimeout = errors.New("store: timeout; outcome unknown")
	ErrStopped = errors.New("store: node stopped")
	ErrInvalid = errors.New("store: invalid request")
)

// Config configures a node.
type Config struct {
	ID         uint64
	ClientAddr string // default ":8080"
	PeerAddr   string // default ":2380"
	// Optional listeners. If set, they are used instead of the addresses.
	ClientListener net.Listener
	PeerListener   net.Listener
	// Peers maps every member ID (this node too) to its peer URL.
	Peers map[uint64]string
	// Join starts the node as a new member of a running cluster. The member
	// must have been added with /members/add first.
	Join          bool
	DataDir       string
	Tree          lsm.Options
	TickInterval  time.Duration // default 100ms
	ElectionTick  int           // default 10
	HeartbeatTick int           // default 1
	// MaxLag is how many committed entries may wait to be applied while
	// /readyz still reports ready (default 1000).
	MaxLag uint64
	// RequestTimeout bounds a client request inside the node (default 5s).
	RequestTimeout time.Duration
	// Logger gets node and raft warnings. Nil discards them.
	Logger *log.Logger
	// ProcessMetrics adds Go runtime and process collectors to /metrics.
	ProcessMetrics bool
	// Crash, if set, enables POST /admin/crash, which calls it.
	Crash func()

	// For tests: a disk that can lose power, and small log segments.
	fs          disk.FS
	segmentSize int
}

func (c *Config) setDefaults() {
	set := func(s *string, v string) {
		if *s == "" {
			*s = v
		}
	}
	set(&c.ClientAddr, ":8080")
	set(&c.PeerAddr, ":2380")
	if c.TickInterval == 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.MaxLag == 0 {
		c.MaxLag = 1000
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 5 * time.Second
	}
	if c.Logger == nil {
		c.Logger = log.New(io.Discard, "", 0)
	}
}

func (c *Config) requestTicks() int { return max(1, int(c.RequestTimeout/c.TickInterval)) }

// Node is one running member.
type Node struct {
	cfg    Config
	m      *member // belongs to the loop goroutine
	events *queue[func(*member)]
	log    *wal.Log
	saves  *queue[*save]
	links  *links
	metric *metrics

	lead      atomic.Uint64
	removed   atomic.Bool                     // another member says that this one is out
	gone      atomic.Pointer[map[uint64]bool] // removed members
	receiving sync.Mutex                      // one transfer at a time

	clientSrv, peerSrv *http.Server
	clientLn, peerLn   net.Listener
	background         sync.WaitGroup // everything besides the loop

	stop     context.CancelFunc
	stopping context.Context
	loopDone chan struct{}
	stopOnce sync.Once
	stopErr  error
	fatal    error // set before loopDone closes
}

// Start opens the data directory, recovers the state, and starts everything.
func Start(cfg Config) (*Node, error) {
	cfg.setDefaults()
	if cfg.ID == 0 || cfg.DataDir == "" && cfg.fs == nil {
		return nil, fmt.Errorf("%w: id and data dir are required", ErrInvalid)
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("%w: peers must include this node (id %d)", ErrInvalid, cfg.ID)
	}
	fs := cfg.fs
	if fs == nil {
		var err error
		if fs, err = disk.OS(cfg.DataDir); err != nil {
			return nil, err
		}
	}
	if err := checkDataDir(fs); err != nil {
		return nil, err
	}
	w, st, err := wal.Open(fs, wal.Options{SegmentSize: cfg.segmentSize})
	if err != nil {
		return nil, err
	}
	m, err := newMember(cfg, disk.RemoveBeside(fs, func(f func()) { go f() }), st, rand.Uint64())
	if err != nil {
		return nil, errors.Join(err, w.Close())
	}
	n := &Node{
		cfg: cfg, m: m, events: newQueue[func(*member)](), log: w, saves: newQueue[*save](),
		metric: newMetrics(cfg.ProcessMetrics), loopDone: make(chan struct{}),
	}
	n.stopping, n.stop = context.WithCancel(context.Background())
	n.links = newLinks(cfg.ID, n)
	n.publish()
	if err := n.listen(); err != nil {
		n.stop()
		n.links.stop()
		m.tree.Close()
		return nil, errors.Join(err, w.Close())
	}
	n.background.Go(n.runLog)
	go n.loop()
	return n, nil
}

// checkDataDir refuses a directory of an older version.
func checkDataDir(fs disk.FS) error {
	names, err := fs.List()
	if err != nil {
		return err
	}
	hasLog := slices.ContainsFunc(names, func(s string) bool { return strings.HasPrefix(s, "wal-") })
	for _, name := range names {
		if name == "wal.log" || strings.HasSuffix(name, ".snap") {
			return fmt.Errorf("%w: the data directory is from an old version of keel, and there is no migration", ErrInvalid)
		}
		if !hasLog && strings.HasSuffix(name, ".tbl") {
			return fmt.Errorf("%w: there are tables and no log", wal.ErrDamaged)
		}
	}
	return nil
}

func (n *Node) listen() error {
	var err error
	if n.peerLn = n.cfg.PeerListener; n.peerLn == nil {
		if n.peerLn, err = net.Listen("tcp", n.cfg.PeerAddr); err != nil {
			return err
		}
	}
	if n.clientLn = n.cfg.ClientListener; n.clientLn == nil {
		if n.clientLn, err = net.Listen("tcp", n.cfg.ClientAddr); err != nil {
			return errors.Join(err, n.peerLn.Close())
		}
	}
	peer := http.NewServeMux()
	peer.Handle("/", n.links.handler())
	peer.HandleFunc("GET "+membersPath, n.serveMembers)
	n.peerSrv = &http.Server{Handler: peer, ReadHeaderTimeout: 5 * time.Second}
	n.clientSrv = &http.Server{Handler: newHandler(n, n.metric, n.cfg.Crash), ReadHeaderTimeout: 5 * time.Second}
	n.background.Go(func() { _ = n.peerSrv.Serve(n.peerLn) })
	n.background.Go(func() { _ = n.clientSrv.Serve(n.clientLn) })
	return nil
}

// loop is the only goroutine that touches the member.
func (n *Node) loop() {
	defer close(n.loopDone)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		out, err := n.m.flush()
		if err != nil {
			n.fatal = err
			n.cfg.Logger.Printf("store: node %d: fatal: %v", n.cfg.ID, err)
			n.stop()
		}
		n.do(out)
		n.publish()
		select {
		case <-n.events.wake:
			for _, f := range n.events.take() {
				f(n.m)
			}
		case <-ticker.C:
			n.m.tick()
		case <-n.stopping.Done():
			return
		}
	}
}

func (n *Node) do(out outputs) {
	n.links.send(out.msgs)
	if len(out.saves) > 0 {
		n.saves.put(out.saves...)
	}
	for _, t := range out.files {
		n.background.Go(func() {
			defer t.view.Release()
			start := time.Now()
			n.cfg.Logger.Printf("store: node %d: node %d is too far behind and gets all %d tables", n.cfg.ID, t.msg.GetTo(), len(t.view.Tables()))
			err := n.links.sendFiles(t.msg, t.view.Files())
			n.cfg.Logger.Printf("store: node %d: tables to %d: %v after %v", n.cfg.ID, t.msg.GetTo(), cmp.Or(err, errors.New("done")), time.Since(start))
			n.events.put(func(m *member) { m.filesSent(t.msg.GetTo(), err) })
		})
	}
	for _, j := range out.jobs {
		n.background.Go(func() {
			start := time.Now()
			err := j.Run()
			n.metric.job(j, time.Since(start))
			n.events.put(func(m *member) { m.jobDone(j, err) })
		})
	}
}

// runLog writes the log. All saves that wait share one sync.
func (n *Node) runLog() {
	for {
		select {
		case <-n.saves.wake:
		case <-n.stopping.Done():
			return
		}
		saves := n.saves.take()
		var err error
		if now := synced(saves); len(now) > 0 {
			start := time.Now()
			err = n.log.Save(now...)
			took := time.Since(start)
			n.metric.syncs.Observe(took.Seconds())
			if took > slowSync {
				n.cfg.Logger.Printf("store: node %d: one sync of the log took %v", n.cfg.ID, took)
			}
		}
		noSpace := n.log.NoSpace()
		n.events.put(func(m *member) { m.saved(saves, noSpace, err) })
	}
}

// publish tells the other goroutines and the metrics what the member knows.
func (n *Node) publish() {
	m := n.m
	n.lead.Store(m.lead)
	n.metric.publish(m)
	if m.changed {
		m.changed = false
		gone := maps.Clone(m.removed)
		n.gone.Store(&gone)
		n.links.set(m.peers)
	}
}

// received implements receiver.
func (n *Node) received(msg *pb.Message) { n.events.put(func(m *member) { m.step(msg) }) }

// receivedFiles implements receiver. Raft hears of the message when all files
// are checked and durable.
func (n *Node) receivedFiles(msg *pb.Message, files io.Reader) error {
	if !n.receiving.TryLock() {
		return errors.New("store: other files arrive already")
	}
	defer n.receiving.Unlock()
	man, err := decodeManifest(msg.GetSnapshot().GetData())
	if err != nil {
		return err
	}
	c, err := n.m.tree.Receive(man.Tables, files)
	if err != nil {
		return err
	}
	done := make(chan struct{})
	n.events.put(func(m *member) { m.stepFiles(msg, c); close(done) })
	select {
	case <-done:
		return nil
	case <-n.loopDone:
		return ErrStopped
	}
}

// unreachable implements receiver.
func (n *Node) unreachable(id uint64) {
	n.events.put(func(m *member) { m.raw.ReportUnreachable(id) })
}

// died implements receiver.
func (n *Node) died(id uint64) { n.events.put(func(m *member) { m.leaderDied(id) }) }

// isRemoved implements receiver.
func (n *Node) isRemoved(id uint64) bool { return (*n.gone.Load())[id] }

// setRemoved implements receiver.
func (n *Node) setRemoved() {
	if !n.removed.Swap(true) {
		n.cfg.Logger.Printf("store: node %d: another member says that this one was removed", n.cfg.ID)
	}
}

// ask runs f in the loop and waits for it.
func (n *Node) ask(f func(m *member)) error {
	done := make(chan struct{})
	n.events.put(func(m *member) { f(m); close(done) })
	select {
	case <-done:
		return nil
	case <-n.loopDone:
		return ErrStopped
	}
}

// request runs a client request. The member always answers it in time.
func (n *Node) request(r *request) (result, error) {
	ch := make(chan result, 1)
	r.done = func(res result) { ch <- res }
	n.events.put(func(m *member) { m.do(r) })
	select {
	case res := <-ch:
		return res, res.err
	case <-n.loopDone:
		select {
		case res := <-ch:
			return res, res.err
		default:
			return result{}, ErrStopped
		}
	}
}

const maxKey = 1 << 10 // keys are in the index and in the manifest

func (n *Node) write(c command) (result, error) {
	if c.key == "" || len(c.key) > maxKey {
		return result{}, fmt.Errorf("%w: a key has 1 to %d bytes", ErrInvalid, maxKey)
	}
	start := time.Now()
	res, err := n.request(&request{op: c.op, data: c.encode()})
	if err == nil {
		n.metric.writes.Observe(time.Since(start).Seconds())
	}
	return res, err
}

// Put sets key to value.
func (n *Node) Put(key string, value []byte) error {
	_, err := n.write(command{op: opPut, key: key, value: value})
	return err
}

// Delete removes key. A key that is not there is no error.
func (n *Node) Delete(key string) error {
	_, err := n.write(command{op: opDelete, key: key})
	return err
}

// CAS sets key to value if its value is old. A missing key counts as empty. It
// returns whether it did, and the value after it.
func (n *Node) CAS(key string, old, value []byte) (bool, []byte, error) {
	res, err := n.write(command{op: opCAS, key: key, old: old, value: value})
	return res.ok, res.value, err
}

// Get is a linearizable read.
func (n *Node) Get(key string) ([]byte, error) {
	res, err := n.request(&request{op: opRead})
	if err != nil {
		return nil, err
	}
	defer res.view.Release()
	v, ok, err := res.view.Get(key)
	if err == nil && !ok {
		err = ErrNotFound
	}
	return v, err
}

// Pair is a key with its value.
type Pair struct {
	Key   string
	Value []byte
}

const maxPage = 1 << 20 // bytes of one answer to a range read

// Scan returns the pairs from start on and before end (empty: no end), at most
// limit and at most about 1 MiB. next is the start of the next page, or empty.
// One page is the state at one moment.
func (n *Node) Scan(start, end string, limit int) (page []Pair, next string, err error) {
	res, err := n.request(&request{op: opRead})
	if err != nil {
		return nil, "", err
	}
	defer res.view.Release()
	size := 0
	err = res.view.Scan(start, func(k string, v []byte) bool {
		if end != "" && k >= end {
			return false
		}
		if len(page) == limit || size >= maxPage {
			next = k
			return false
		}
		size += len(k) + len(v)
		page = append(page, Pair{k, slices.Clone(v)})
		return true
	})
	return page, next, err
}

// Status is what this node knows about the cluster.
func (n *Node) Status() (st Status) {
	if n.ask(func(m *member) { st = m.status() }) != nil {
		st = n.m.status() // the loop has ended
	}
	st.Removed = st.Removed || n.removed.Load()
	st.Partitioned = n.links.partitioned()
	slices.Sort(st.Partitioned)
	return st
}

// Ready is true for a member that knows a leader and is at most MaxLag entries
// behind its commit index. "Not behind at all" would be false most of the time
// under load.
func (n *Node) Ready() bool {
	st := n.Status()
	select {
	case <-n.loopDone:
		return false
	default:
		return !st.Removed && st.Leader != raft.None && st.Applied+n.cfg.MaxLag >= st.Commit
	}
}

// members returns the members after a check with the leader. Without the check
// this one could be behind and miss a member that exists.
func (n *Node) members() ([]Member, error) {
	res, err := n.request(&request{op: opRead})
	if err != nil {
		return nil, err
	}
	res.view.Release()
	return n.Status().Members, nil
}

// check returns an error if no member has this id and this role.
func (n *Node) check(id uint64, what string, role func(Member) bool) error {
	members, err := n.members()
	if err == nil && !slices.ContainsFunc(members, func(m Member) bool { return m.ID == id && role(m) }) {
		err = fmt.Errorf("%w: %d is not a %s", ErrInvalid, id, what)
	}
	return err
}

func (n *Node) change(typ pb.ConfChangeType, id uint64, url string) error {
	_, err := n.request(&request{op: opChange, change: &pb.ConfChange{Type: typ.Enum(), NodeId: new(id)}, url: url})
	return err
}

// AddMember adds a member. A learner gets all writes and has no vote. With the
// id 0 the member gets the next id that was never used. Start the new node with
// Join after this.
func (n *Node) AddMember(id uint64, peerURL string, learner bool) error {
	if peerURL == "" {
		return fmt.Errorf("%w: peer_url is required", ErrInvalid)
	}
	if _, err := n.members(); err != nil {
		return err
	}
	var used uint64
	// Two calls at once see the same members, and so they choose the same id.
	// Then the second one fails.
	if err := n.ask(func(m *member) {
		for _, x := range m.status().Members {
			if x.ID == id || x.PeerURL == peerURL {
				used = x.ID
			}
		}
		if id == 0 {
			id = m.nextID()
		}
	}); err != nil {
		return err
	}
	if used > 0 {
		return fmt.Errorf("%w: member %d has this id or address", ErrInvalid, used)
	}
	if learner {
		return n.change(pb.ConfChangeAddLearnerNode, id, peerURL)
	}
	return n.change(pb.ConfChangeAddNode, id, peerURL)
}

// Promote gives a learner its vote, if it has almost the complete log. Only the
// leader knows this.
func (n *Node) Promote(id uint64) error {
	if err := n.check(id, "learner", func(m Member) bool { return m.Learner }); err != nil {
		return err
	}
	ok := false
	if err := n.ask(func(m *member) { ok = m.caughtUp(id) }); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: this node does not lead, or learner %d is behind", ErrInvalid, id)
	}
	return n.change(pb.ConfChangeAddNode, id, "")
}

// RemoveMember removes a member.
func (n *Node) RemoveMember(id uint64) error {
	if err := n.check(id, "member", func(Member) bool { return true }); err != nil {
		return err
	}
	return n.change(pb.ConfChangeRemoveNode, id, "")
}

// TransferLeader moves the leadership to member to and waits until it leads.
func (n *Node) TransferLeader(ctx context.Context, to uint64) error {
	if err := n.check(to, "voting member", func(m Member) bool { return !m.Learner }); err != nil {
		return err
	}
	election := time.Duration(n.cfg.ElectionTick) * n.cfg.TickInterval
	for asked := (time.Time{}); n.lead.Load() != to; {
		// Ask again after an election timeout, in case the first try was lost.
		if time.Since(asked) > election {
			asked = time.Now()
			if err := n.ask(func(m *member) { m.raw.TransferLeader(to) }); err != nil {
				return err
			}
		}
		select {
		case <-time.After(n.cfg.TickInterval / 10):
		case <-ctx.Done():
			return ErrTimeout
		}
	}
	return nil
}

// Partition drops all raft traffic from and to the given members.
func (n *Node) Partition(ids []uint64) { n.links.partition(ids) }

// Heal ends the partition.
func (n *Node) Heal() { n.links.partition(nil) }

// Shutdown is a graceful stop: a leader first hands over to a member that
// answers (bounded by ctx).
func (n *Node) Shutdown(ctx context.Context) error {
	var next []uint64
	if n.lead.Load() == n.cfg.ID {
		_ = n.ask(func(m *member) { next = m.successors() })
	}
	for _, id := range next {
		one, cancel := context.WithTimeout(ctx, time.Duration(n.cfg.ElectionTick)*n.cfg.TickInterval)
		err := n.TransferLeader(one, id)
		cancel()
		if err == nil {
			break
		}
	}
	return n.Stop()
}

// Stop ends everything at once. What was confirmed is on the disk.
func (n *Node) Stop() error {
	n.stopOnce.Do(func() {
		n.stop()
		_ = n.clientSrv.Close()
		_ = n.peerSrv.Close()
		<-n.loopDone
		n.links.stop()
		n.background.Wait()
		n.m.tree.Close()
		n.stopErr = n.log.Close()
	})
	return n.stopErr
}

// Done is closed when the loop has ended, after Stop or a fatal error.
func (n *Node) Done() <-chan struct{} { return n.loopDone }

// Err returns the fatal error that ended the loop, if any.
func (n *Node) Err() error {
	select {
	case <-n.loopDone:
		return n.fatal
	default:
		return nil
	}
}

// ID returns the ID of this member.
func (n *Node) ID() uint64 { return n.cfg.ID }

// ClientURL is the base URL of the client API (useful with port 0).
func (n *Node) ClientURL() string { return "http://" + n.clientLn.Addr().String() }

// PeerURL is the base URL of the peer listener.
func (n *Node) PeerURL() string { return "http://" + n.peerLn.Addr().String() }
