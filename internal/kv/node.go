// Package kv is a replicated key-value store on go.etcd.io/raft/v3.
//
// A node keeps the raft log in memory (raft.MemoryStorage) and on disk in a
// write-ahead log (package wal) plus snapshot files. Writes go through raft proposals;
// reads use raft ReadIndex, so every read is linearizable. A follower does
// not redirect clients: raft forwards its proposals and read-index requests to
// the leader, and the follower answers when it has applied the result.
package kv

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/wal"
)

// Errors returned by Node methods. The HTTP layer maps them to status codes.
var (
	ErrNotFound = errors.New("kv: key not found")
	// ErrDropped means raft refused the proposal; it was not applied.
	ErrDropped = errors.New("kv: proposal dropped; not applied")
	// ErrTimeout means the request timed out; a write may or may not apply.
	ErrTimeout = errors.New("kv: timeout; outcome unknown")
	ErrStopped = errors.New("kv: node stopped")
	ErrInvalid = errors.New("kv: invalid request")

	errPeerStatus = errors.New("kv: peer answered with an error status")
)

// Config configures a node.
type Config struct {
	ID         uint64
	ClientAddr string // default ":8080"
	PeerAddr   string // default ":2380"
	// Optional listeners. If set, they are used instead of ClientAddr/PeerAddr.
	ClientListener net.Listener
	PeerListener   net.Listener
	// Peers maps every member ID (this node too) to its peer URL.
	Peers map[uint64]string
	// Join starts the node as a new member of a running cluster. The member
	// must have been added with /members/add first.
	Join          bool
	DataDir       string
	SnapshotEvery uint64        // default 10000 entries
	TickInterval  time.Duration // default 100ms
	ElectionTick  int           // default 10
	HeartbeatTick int           // default 1
	// ReadyMaxLag is how many committed entries may wait to be applied while
	// /readyz still reports ready (default 1000).
	ReadyMaxLag uint64
	// RequestTimeout bounds a client request inside the node (default 5s).
	RequestTimeout time.Duration
	// Logger gets node and raft warnings. Nil discards them.
	Logger *log.Logger
	// ProcessMetrics adds Go runtime and process collectors to /metrics.
	ProcessMetrics bool
	// Crash, if set, enables POST /admin/crash, which calls it. keel-kv sets
	// it to an immediate exit with --allow-crash; tests use it to crash a
	// leader without the graceful leadership hand-off of SIGTERM.
	Crash func()

	// fs replaces DataDir in tests that cut the power. They use small log
	// segments, because the simulated disk is in memory.
	fs          disk.FS
	segmentSize int
}

func (c *Config) setDefaults() {
	if c.ClientAddr == "" {
		c.ClientAddr = ":8080"
	}
	if c.PeerAddr == "" {
		c.PeerAddr = ":2380"
	}
	if c.SnapshotEvery == 0 {
		c.SnapshotEvery = 10000
	}
	if c.TickInterval == 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.ReadyMaxLag == 0 {
		c.ReadyMaxLag = 1000
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 5 * time.Second
	}
	if c.Logger == nil {
		c.Logger = log.New(io.Discard, "", 0)
	}
}

// Member is one entry of Status.Members.
type Member struct {
	ID      uint64 `json:"id"`
	PeerURL string `json:"peer_url"`
	Learner bool   `json:"learner,omitempty"`
}

// Status is the body of GET /status.
type Status struct {
	ID          uint64   `json:"id"`
	Leader      uint64   `json:"leader"`
	Term        uint64   `json:"term"`
	Commit      uint64   `json:"commit"`
	Applied     uint64   `json:"applied"`
	Members     []Member `json:"members"`
	Removed     bool     `json:"removed,omitempty"`
	Partitioned []uint64 `json:"partitioned,omitempty"`
}

// Node is one member of the replicated store.
type Node struct {
	cfg     Config
	raft    raft.Node
	storage *raft.MemoryStorage
	wal     *wal.Log
	snaps   *snapshots
	tr      *transport
	m       *metrics

	// Owned by the raft loop goroutine.
	hs        *pb.HardState // the newest one
	confState *pb.ConfState
	snapIndex uint64
	snapSize  int64 // bytes of the newest snapshot file
	logSize   int64 // bytes of the entries since then

	mu         sync.RWMutex
	sm         *stateMachine
	members    map[uint64]string // member ID -> peer URL, this node too
	removedIDs map[uint64]bool   // members removed from the cluster
	applied    uint64
	appliedCh  chan struct{} // closed and replaced when applied grows
	lead       atomic.Uint64
	term       atomic.Uint64
	commit     atomic.Uint64
	removed    atomic.Bool
	waitMu     sync.Mutex
	waiters    map[uint64]chan applyResult
	readWaits  map[string]chan uint64
	clientSrv  *http.Server
	peerSrv    *http.Server
	clientLn   net.Listener
	peerLn     net.Listener
	stopc      chan struct{}
	loopDone   chan struct{}
	stopOnce   sync.Once
	stopErr    error
	fatalOnce  sync.Once
	fatalErr   atomic.Value
	serveGroup sync.WaitGroup
}

// Start opens the data directory, recovers state, and starts the raft loop and
// both HTTP servers.
func Start(cfg Config) (*Node, error) {
	cfg.setDefaults()
	if cfg.ID == 0 {
		return nil, fmt.Errorf("%w: id must be > 0", ErrInvalid)
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("%w: data dir is required", ErrInvalid)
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
	snaps := &snapshots{fs: fs}
	if err := checkDataDir(fs); err != nil {
		return nil, err
	}
	w, st, err := wal.Open(fs, wal.Options{SegmentSize: cfg.segmentSize})
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:        cfg,
		storage:    raft.NewMemoryStorage(),
		wal:        w,
		snaps:      snaps,
		m:          newMetrics(cfg.ProcessMetrics),
		confState:  &pb.ConfState{},
		sm:         newStateMachine(),
		members:    maps.Clone(cfg.Peers),
		removedIDs: map[uint64]bool{},
		appliedCh:  make(chan struct{}),
		waiters:    map[uint64]chan applyResult{},
		readWaits:  map[string]chan uint64{},
		stopc:      make(chan struct{}),
		loopDone:   make(chan struct{}),
	}
	if err := n.recover(st); err != nil {
		return nil, errors.Join(err, w.Close())
	}
	n.term.Store(st.HardState.GetTerm())
	n.commit.Store(st.HardState.GetCommit())
	// Start the gauges from the recovered state. Raft emits a HardState only
	// when it changes, so without this a restarted node with no new writes
	// reports commit 0 next to a large applied index.
	n.m.term.Set(float64(st.HardState.GetTerm()))
	n.m.commit.Set(float64(st.HardState.GetCommit()))
	n.m.applied.Set(float64(n.applied))

	n.tr = newTransport(cfg.ID, n)
	for id, u := range n.members {
		n.tr.addPeer(id, u)
	}

	rc := &raft.Config{
		ID:                        cfg.ID,
		ElectionTick:              cfg.ElectionTick,
		HeartbeatTick:             cfg.HeartbeatTick,
		Storage:                   n.storage,
		Applied:                   n.applied,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		MaxUncommittedEntriesSize: 1 << 30,
		CheckQuorum:               true,
		PreVote:                   true,
		StepDownOnRemoval:         true,
		Logger:                    &raft.DefaultLogger{Logger: cfg.Logger},
	}
	if !st.Empty() || cfg.Join {
		n.raft = raft.RestartNode(rc)
	} else {
		ids := make([]uint64, 0, len(cfg.Peers))
		for id := range cfg.Peers {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		peers := make([]raft.Peer, 0, len(ids))
		for _, id := range ids {
			ctx, _ := json.Marshal(confContext{PeerURL: cfg.Peers[id]})
			peers = append(peers, raft.Peer{ID: id, Context: ctx})
		}
		n.raft = raft.StartNode(rc, peers)
	}

	if err := n.listen(); err != nil {
		n.raft.Stop()
		n.tr.stop()
		_ = w.Close()
		return nil, err
	}
	go n.loop()
	return n, nil
}

// checkDataDir refuses a directory that this version cannot read completely.
func checkDataDir(fs disk.FS) error {
	names, err := fs.List()
	if err != nil {
		return err
	}
	hasLog := slices.ContainsFunc(names, func(s string) bool { return strings.HasPrefix(s, "wal-") })
	for _, name := range names {
		if name == "wal.log" {
			return fmt.Errorf("%w: the data directory is from an old version of keel", ErrInvalid)
		}
		if !hasLog && strings.HasSuffix(name, snapSuffix) {
			return fmt.Errorf("%w: there is a snapshot and no log", wal.ErrDamaged)
		}
	}
	return nil
}

// recover fills the storage and the map from what the log has.
func (n *Node) recover(st wal.State) error {
	if st.Mark.Index > 0 {
		h, data, err := n.snaps.load(st.Mark)
		if err != nil {
			return err
		}
		if err := n.storage.ApplySnapshot(h.raftSnapshot()); err != nil {
			return err
		}
		n.setState(h, data)
	}
	if err := n.snaps.clean(st.Mark, true); err != nil {
		return err
	}
	n.hs = proto.Clone(st.HardState).(*pb.HardState)
	if err := n.storage.SetHardState(st.HardState); err != nil {
		return err
	}
	return n.storage.Append(st.Entries)
}

// setState replaces the map and the members with those of a snapshot. Only
// the snapshot counts: a member that was removed and added again must not stay
// marked as removed.
func (n *Node) setState(h snapHeader, data map[string]string) {
	n.confState = h.raftSnapshot().GetMetadata().GetConfState()
	n.snapIndex, n.logSize = h.Index, 0
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sm.data = data
	n.members = maps.Clone(h.Members)
	if n.members == nil {
		n.members = map[uint64]string{}
	}
	n.removedIDs = map[uint64]bool{}
	for _, id := range h.Removed {
		n.removedIDs[id] = true
	}
	if n.removedIDs[n.cfg.ID] {
		n.removed.Store(true)
	}
	n.setAppliedLocked(h.Index)
}

func (n *Node) listen() error {
	var err error
	n.peerLn = n.cfg.PeerListener
	if n.peerLn == nil {
		if n.peerLn, err = net.Listen("tcp", n.cfg.PeerAddr); err != nil {
			return err
		}
	}
	n.clientLn = n.cfg.ClientListener
	if n.clientLn == nil {
		if n.clientLn, err = net.Listen("tcp", n.cfg.ClientAddr); err != nil {
			_ = n.peerLn.Close()
			return err
		}
	}
	peerMux := http.NewServeMux()
	peerMux.Handle(raftPath, n.tr)
	peerMux.HandleFunc(snapshotPath, n.tr.serveSnapshot)
	n.peerSrv = &http.Server{Handler: peerMux, ReadHeaderTimeout: 5 * time.Second}
	n.clientSrv = &http.Server{Handler: newHandler(n, n.m, n.cfg.Crash), ReadHeaderTimeout: 5 * time.Second}
	n.serveGroup.Add(2)
	go func() { defer n.serveGroup.Done(); _ = n.peerSrv.Serve(n.peerLn) }()
	go func() { defer n.serveGroup.Done(); _ = n.clientSrv.Serve(n.clientLn) }()
	return nil
}

// ClientURL is the base URL of the client API (useful with port 0).
func (n *Node) ClientURL() string { return "http://" + n.clientLn.Addr().String() }

// PeerURL is the base URL of the peer listener.
func (n *Node) PeerURL() string { return "http://" + n.peerLn.Addr().String() }

// ID returns the node ID.
func (n *Node) ID() uint64 { return n.cfg.ID }

// Done is closed when the raft loop has stopped (after Stop or a fatal error).
func (n *Node) Done() <-chan struct{} { return n.loopDone }

// Err returns the fatal error that stopped the loop, if any.
func (n *Node) Err() error {
	if v := n.fatalErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func (n *Node) loop() {
	defer close(n.loopDone)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.raft.Tick()
		case rd := <-n.raft.Ready():
			if err := n.handleReady(rd); err != nil {
				n.fatalErr.Store(err)
				n.cfg.Logger.Printf("kv: node %d: fatal: %v", n.cfg.ID, err)
				return
			}
			n.raft.Advance()
		case <-n.stopc:
			return
		}
	}
}

func (n *Node) handleReady(rd raft.Ready) error {
	if rd.SoftState != nil {
		old := n.lead.Swap(rd.SoftState.Lead)
		if rd.SoftState.Lead != old && rd.SoftState.Lead != raft.None {
			n.m.leaderChanges.Inc()
		}
		if rd.SoftState.RaftState == raft.StateLeader {
			n.m.isLeader.Set(1)
		} else {
			n.m.isLeader.Set(0)
		}
	}

	// 1. Persist, then 2. send. Raft requires the HardState and entries to be
	// durable before messages that depend on them leave the node.
	if !raft.IsEmptyHardState(rd.HardState) {
		n.hs = proto.Clone(rd.HardState).(*pb.HardState)
	}
	save := wal.Save{State: n.hs, Entries: rd.Entries}
	var (
		received snapHeader
		data     map[string]string
	)
	if !raft.IsEmptySnap(rd.Snapshot) {
		// The file is complete and durable: the transport checked it before
		// raft saw the message.
		m := wal.Mark{Index: rd.Snapshot.GetMetadata().GetIndex(), Term: rd.Snapshot.GetMetadata().GetTerm(), Received: true}
		var err error
		if received, data, err = n.snaps.load(m); err != nil {
			return err
		}
		save.Mark = &m
	}
	if rd.MustSync || save.Mark != nil {
		if err := n.wal.Save(save); err != nil {
			return err
		}
	}
	if save.Mark != nil {
		if err := n.storage.ApplySnapshot(received.raftSnapshot()); err != nil {
			return fmt.Errorf("apply snapshot to storage: %w", err)
		}
		n.setState(received, data)
		n.updatePeers(received.Members)
		if err := n.snaps.clean(*save.Mark, false); err != nil {
			return err
		}
		n.m.snapshots.Inc()
	}
	if err := n.storage.Append(rd.Entries); err != nil {
		return err
	}
	for _, e := range rd.Entries {
		n.logSize += int64(len(e.GetData()))
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := n.storage.SetHardState(rd.HardState); err != nil {
			return err
		}
		n.term.Store(n.hs.GetTerm())
		n.commit.Store(n.hs.GetCommit())
		n.m.term.Set(float64(n.hs.GetTerm()))
		n.m.commit.Set(float64(n.hs.GetCommit()))
	}
	n.tr.send(rd.Messages)

	for _, rs := range rd.ReadStates {
		n.waitMu.Lock()
		ch, ok := n.readWaits[string(rs.RequestCtx)]
		n.waitMu.Unlock()
		if ok {
			select {
			case ch <- rs.Index:
			default:
			}
		}
	}
	if err := n.applyEntries(rd.CommittedEntries); err != nil {
		return err
	}
	return n.maybeSnapshot()
}

// updatePeers makes the transport talk to exactly these members.
func (n *Node) updatePeers(members map[uint64]string) {
	for id := range n.tr.peerURLs() {
		if _, ok := members[id]; !ok {
			n.tr.removePeer(id)
		}
	}
	for id, u := range members {
		n.tr.addPeer(id, u)
	}
}

func (n *Node) setAppliedLocked(idx uint64) {
	n.applied = idx
	close(n.appliedCh)
	n.appliedCh = make(chan struct{})
	n.m.applied.Set(float64(idx))
}

func (n *Node) applyEntries(ents []*pb.Entry) error {
	if len(ents) == 0 {
		return nil
	}
	n.mu.RLock()
	applied := n.applied
	n.mu.RUnlock()
	for _, e := range ents {
		if e.GetIndex() <= applied {
			continue
		}
		switch e.GetType() {
		case pb.EntryNormal:
			if len(e.GetData()) == 0 {
				break // empty entry a new leader appends
			}
			var c command
			if err := json.Unmarshal(e.GetData(), &c); err != nil {
				return fmt.Errorf("decode entry %d: %w", e.GetIndex(), err)
			}
			n.mu.Lock()
			res, err := n.sm.apply(c)
			n.mu.Unlock()
			if err != nil {
				n.cfg.Logger.Printf("kv: node %d: entry %d: %v", n.cfg.ID, e.GetIndex(), err)
				break
			}
			res.Index = e.GetIndex()
			n.notify(c.ReqID, res)
		case pb.EntryConfChange:
			cc := &pb.ConfChange{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return fmt.Errorf("decode conf change %d: %w", e.GetIndex(), err)
			}
			n.applyConfChange(cc)
		case pb.EntryConfChangeV2:
			cc := &pb.ConfChangeV2{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return fmt.Errorf("decode conf change v2 %d: %w", e.GetIndex(), err)
			}
			n.confState = n.raft.ApplyConfChange(cc)
		}
		applied = e.GetIndex()
		n.mu.Lock()
		n.setAppliedLocked(applied)
		n.mu.Unlock()
	}
	return nil
}

func (n *Node) applyConfChange(cc *pb.ConfChange) {
	var cx confContext
	if len(cc.GetContext()) > 0 {
		_ = json.Unmarshal(cc.GetContext(), &cx)
	}
	n.confState = n.raft.ApplyConfChange(cc)
	id := cc.GetNodeId()
	switch cc.GetType() {
	case pb.ConfChangeAddNode, pb.ConfChangeAddLearnerNode:
		if cx.PeerURL != "" {
			n.mu.Lock()
			n.members[id] = cx.PeerURL
			delete(n.removedIDs, id)
			n.mu.Unlock()
			n.tr.addPeer(id, cx.PeerURL)
		}
	case pb.ConfChangeRemoveNode:
		n.mu.Lock()
		delete(n.members, id)
		n.removedIDs[id] = true
		n.mu.Unlock()
		if id == n.cfg.ID {
			n.removed.Store(true)
		} else {
			n.tr.removePeer(id)
		}
	}
	n.notify(cx.ReqID, applyResult{OK: true})
}

// maybeSnapshot writes a snapshot when enough entries were applied and the log
// is at least as large as the last snapshot. The second rule keeps the cost of
// snapshots in proportion to the writes for any size of the state.
func (n *Node) maybeSnapshot() error {
	n.mu.RLock()
	applied := n.applied
	n.mu.RUnlock()
	if applied < n.snapIndex+n.cfg.SnapshotEvery || n.logSize < n.snapSize {
		return nil
	}
	term, err := n.storage.Term(applied)
	if err != nil {
		return err
	}
	h := snapHeader{Index: applied, Term: term, Voters: n.confState.GetVoters(), Learner: n.confState.GetLearners()}
	n.mu.RLock()
	h.Members, h.Removed = maps.Clone(n.members), slices.Sorted(maps.Keys(n.removedIDs))
	n.mu.RUnlock()
	// Only this goroutine changes the map, so it can be read without the lock.
	size, err := n.snaps.save(h, n.sm.data)
	if errors.Is(err, syscall.ENOSPC) {
		n.cfg.Logger.Printf("kv: node %d: no space for a snapshot", n.cfg.ID)
		n.logSize = 0 // try again after as many bytes as the last one has
		return nil
	}
	if err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}
	// The file is durable. From this mark on the log starts at the snapshot.
	if err := n.wal.Save(wal.Save{Mark: h.mark(false)}); err != nil {
		return err
	}
	if _, err := n.storage.CreateSnapshot(applied, n.confState, nil); err != nil {
		return fmt.Errorf("create snapshot: %w", err)
	}
	// Keep a tail of entries in memory, so that a follower that lags a little
	// can catch up from the log instead of a full snapshot.
	if keep := n.cfg.SnapshotEvery / 2; applied > keep {
		if first, _ := n.storage.FirstIndex(); applied-keep >= first {
			if err := n.storage.Compact(applied - keep); err != nil {
				return fmt.Errorf("compact: %w", err)
			}
		}
	}
	n.snapIndex, n.snapSize, n.logSize = applied, size, 0
	n.m.snapshots.Inc()
	return n.snaps.clean(*h.mark(false), false)
}

func (n *Node) register() (uint64, chan applyResult) {
	ch := make(chan applyResult, 1)
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	for {
		id := rand.Uint64()
		if _, ok := n.waiters[id]; !ok && id != 0 {
			n.waiters[id] = ch
			return id, ch
		}
	}
}

func (n *Node) unregister(id uint64) {
	n.waitMu.Lock()
	delete(n.waiters, id)
	n.waitMu.Unlock()
}

func (n *Node) notify(id uint64, res applyResult) {
	if id == 0 {
		return
	}
	n.waitMu.Lock()
	ch, ok := n.waiters[id]
	n.waitMu.Unlock()
	if ok {
		select {
		case ch <- res:
		default:
		}
	}
}

func (n *Node) ctxErr(ctx context.Context, err error) error {
	select {
	case <-n.stopc:
		return ErrStopped
	default:
	}
	if errors.Is(err, raft.ErrStopped) {
		return ErrStopped
	}
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ErrTimeout
	}
	return err
}

func (n *Node) propose(ctx context.Context, c command) (applyResult, error) {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	id, ch := n.register()
	defer n.unregister(id)
	c.ReqID = id
	data, err := json.Marshal(c)
	if err != nil {
		return applyResult{}, err
	}
	start := time.Now()
	if err := n.raft.Propose(ctx, data); err != nil {
		if errors.Is(err, raft.ErrProposalDropped) {
			return applyResult{}, ErrDropped
		}
		return applyResult{}, n.ctxErr(ctx, err)
	}
	select {
	case res := <-ch:
		n.m.proposalLatency.Observe(time.Since(start).Seconds())
		return res, nil
	case <-ctx.Done():
		return applyResult{}, n.ctxErr(ctx, ctx.Err())
	case <-n.stopc:
		return applyResult{}, ErrStopped
	case <-n.loopDone:
		return applyResult{}, ErrStopped
	}
}

// Put sets key to value.
func (n *Node) Put(ctx context.Context, key, value string) error {
	_, err := n.propose(ctx, command{Op: opPut, Key: key, Value: value})
	return err
}

// CAS sets key to newV if its value is old (a missing key counts as "").
// It returns whether it swapped and the value after the operation.
func (n *Node) CAS(ctx context.Context, key, old, newV string) (bool, string, error) {
	res, err := n.propose(ctx, command{Op: opCAS, Key: key, Old: old, New: newV})
	if err != nil {
		return false, "", err
	}
	return res.OK, res.Value, nil
}

// readIndex returns an index that is safe to read at, with a ReadIndex round.
func (n *Node) readIndex(ctx context.Context) (uint64, error) {
	var rctx [8]byte
	binary.BigEndian.PutUint64(rctx[:], rand.Uint64())
	ch := make(chan uint64, 1)
	key := string(rctx[:])
	n.waitMu.Lock()
	n.readWaits[key] = ch
	n.waitMu.Unlock()
	defer func() {
		n.waitMu.Lock()
		delete(n.readWaits, key)
		n.waitMu.Unlock()
	}()
	// Raft drops a read-index request silently if there is no leader, so
	// retry until the deadline.
	retry := time.NewTicker(10 * n.cfg.TickInterval / 4)
	defer retry.Stop()
	for {
		if err := n.raft.ReadIndex(ctx, rctx[:]); err != nil {
			return 0, n.ctxErr(ctx, err)
		}
		select {
		case idx := <-ch:
			return idx, nil
		case <-retry.C:
		case <-ctx.Done():
			return 0, n.ctxErr(ctx, ctx.Err())
		case <-n.stopc:
			return 0, ErrStopped
		case <-n.loopDone:
			return 0, ErrStopped
		}
	}
}

func (n *Node) waitApplied(ctx context.Context, idx uint64) error {
	for {
		n.mu.RLock()
		if n.applied >= idx {
			n.mu.RUnlock()
			return nil
		}
		ch := n.appliedCh
		n.mu.RUnlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return n.ctxErr(ctx, ctx.Err())
		case <-n.stopc:
			return ErrStopped
		case <-n.loopDone:
			return ErrStopped
		}
	}
}

// Get is a linearizable read.
func (n *Node) Get(ctx context.Context, key string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	idx, err := n.readIndex(ctx)
	if err != nil {
		return "", err
	}
	if err := n.waitApplied(ctx, idx); err != nil {
		return "", err
	}
	n.mu.RLock()
	v, ok := n.sm.get(key)
	n.mu.RUnlock()
	if !ok {
		return "", ErrNotFound
	}
	return v, nil
}

func (n *Node) isVoter(id uint64) bool {
	return slices.Contains(n.Status().memberIDs(false), id)
}

func (s Status) memberIDs(learners bool) []uint64 {
	var out []uint64
	for _, m := range s.Members {
		if m.Learner == learners {
			out = append(out, m.ID)
		}
	}
	return out
}

func (n *Node) proposeConf(ctx context.Context, cc *pb.ConfChange, cx confContext) error {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	id, ch := n.register()
	defer n.unregister(id)
	cx.ReqID = id
	b, err := json.Marshal(cx)
	if err != nil {
		return err
	}
	cc.Context = b
	if err := n.raft.ProposeConfChange(ctx, cc); err != nil {
		if errors.Is(err, raft.ErrProposalDropped) {
			return ErrDropped
		}
		return n.ctxErr(ctx, err)
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return n.ctxErr(ctx, ctx.Err())
	case <-n.stopc:
		return ErrStopped
	case <-n.loopDone:
		return ErrStopped
	}
}

// AddMember adds a voting member. Start the new node with Join after this.
func (n *Node) AddMember(ctx context.Context, id uint64, peerURL string) error {
	if id == 0 || peerURL == "" {
		return fmt.Errorf("%w: id and peer_url are required", ErrInvalid)
	}
	if n.isVoter(id) {
		return fmt.Errorf("%w: member %d exists", ErrInvalid, id)
	}
	return n.proposeConf(ctx, &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: new(id)}, confContext{PeerURL: peerURL})
}

// RemoveMember removes a member.
func (n *Node) RemoveMember(ctx context.Context, id uint64) error {
	if !n.isVoter(id) {
		return fmt.Errorf("%w: %d is not a member", ErrInvalid, id)
	}
	return n.proposeConf(ctx, &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(id)}, confContext{})
}

// TransferLeader moves leadership to member to and waits until it leads.
func (n *Node) TransferLeader(ctx context.Context, to uint64) error {
	if !n.isVoter(to) {
		return fmt.Errorf("%w: %d is not a voting member", ErrInvalid, to)
	}
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	tick := time.NewTicker(n.cfg.TickInterval / 2)
	defer tick.Stop()
	lastAsk := time.Time{}
	for {
		lead := n.lead.Load()
		if lead == to {
			return nil
		}
		// Ask again after an election timeout, in case the first try was lost.
		if lead != raft.None && time.Since(lastAsk) > time.Duration(n.cfg.ElectionTick)*n.cfg.TickInterval {
			n.raft.TransferLeadership(ctx, lead, to)
			lastAsk = time.Now()
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return n.ctxErr(ctx, ctx.Err())
		case <-n.stopc:
			return ErrStopped
		}
	}
}

// Status reports the node's view of the cluster.
func (n *Node) Status() Status {
	n.mu.RLock()
	applied := n.applied
	urls := make(map[uint64]string, len(n.members))
	for id, u := range n.members {
		urls[id] = u
	}
	n.mu.RUnlock()
	st := Status{
		ID:          n.cfg.ID,
		Leader:      n.lead.Load(),
		Term:        n.term.Load(),
		Commit:      n.commit.Load(),
		Applied:     applied,
		Removed:     n.removed.Load(),
		Partitioned: n.tr.dropped(),
	}
	rs := n.raft.Status()
	if c := rs.HardState.GetCommit(); c > st.Commit {
		st.Commit = c
	}
	for id := range rs.Config.Voters.IDs() {
		st.Members = append(st.Members, Member{ID: id, PeerURL: urls[id]})
	}
	for id := range rs.Config.Learners {
		st.Members = append(st.Members, Member{ID: id, PeerURL: urls[id], Learner: true})
	}
	sort.Slice(st.Members, func(i, j int) bool { return st.Members[i].ID < st.Members[j].ID })
	slices.Sort(st.Partitioned)
	return st
}

// Ready reports whether the node knows a leader and has applied up to commit.
func (n *Node) Ready() bool {
	stopped := false
	select {
	case <-n.loopDone:
		stopped = true
	default:
	}
	st := n.Status()
	return ready(n.removed.Load(), stopped, n.lead.Load(), st.Applied, st.Commit, n.cfg.ReadyMaxLag)
}

// ready is true for a running member that knows a leader and whose applied
// index is at most maxLag entries behind its commit index. Under a steady
// write load a follower learns new commit indexes before it applies them, so
// "applied == commit" is false most of the time; the kind e2e test found
// that this kept pods unready for a minute or more.
func ready(removed, stopped bool, lead, applied, commit, maxLag uint64) bool {
	if removed || stopped || lead == raft.None {
		return false
	}
	return applied+maxLag >= commit
}

// Partition drops all raft traffic to and from the given peers.
func (n *Node) Partition(ids []uint64) { n.tr.partition(ids) }

// Heal clears the partition.
func (n *Node) Heal() { n.tr.heal() }

// Step implements stepper for the transport.
func (n *Node) Step(ctx context.Context, m *pb.Message) error { return n.raft.Step(ctx, m) }

// OpenSnapshot implements stepper.
func (n *Node) OpenSnapshot(index, term uint64) (io.ReadCloser, error) {
	return n.snaps.fs.Open(snapName(index, term))
}

// ReceiveSnapshot implements stepper.
func (n *Node) ReceiveSnapshot(r io.Reader, index, term uint64) error {
	return n.snaps.receive(r, index, term)
}

// ReportUnreachable implements stepper.
func (n *Node) ReportUnreachable(id uint64) { n.raft.ReportUnreachable(id) }

// IsRemoved implements stepper.
func (n *Node) IsRemoved(id uint64) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.removedIDs[id]
}

// MarkRemoved implements stepper.
func (n *Node) MarkRemoved() {
	if !n.removed.Swap(true) {
		n.cfg.Logger.Printf("kv: node %d: a peer reports this node was removed from the cluster", n.cfg.ID)
	}
}

// ReportSnapshot implements stepper.
func (n *Node) ReportSnapshot(id uint64, failed bool) {
	s := raft.SnapshotFinish
	if failed {
		s = raft.SnapshotFailure
	}
	n.raft.ReportSnapshot(id, s)
}

// Shutdown is a graceful stop: if this node leads, it first hands leadership
// to another voter (bounded by ctx), then stops.
func (n *Node) Shutdown(ctx context.Context) error {
	if n.lead.Load() == n.cfg.ID {
		for _, id := range n.successors() {
			// Raft gives up a transfer after an election timeout too.
			tctx, cancel := context.WithTimeout(ctx, time.Duration(n.cfg.ElectionTick)*n.cfg.TickInterval)
			err := n.TransferLeader(tctx, id)
			cancel()
			if err == nil {
				break
			}
		}
	}
	return n.Stop()
}

// successors returns the other voters: those that answered the last message
// come first, and among them the one with the longest log.
func (n *Node) successors() []uint64 {
	progress := n.raft.Status().Progress
	var ids []uint64
	for id, pr := range progress {
		if id != n.cfg.ID && !pr.IsLearner {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b uint64) int {
		if ra, rb := n.tr.reachable(a), n.tr.reachable(b); ra != rb {
			if ra {
				return -1
			}
			return 1
		}
		return cmp.Compare(progress[b].Match, progress[a].Match)
	})
	return ids
}

// Stop stops the node at once: it closes both servers, stops the raft loop
// and closes the WAL. Everything acknowledged is already on disk.
func (n *Node) Stop() error {
	n.stopOnce.Do(func() {
		close(n.stopc)
		_ = n.clientSrv.Close()
		_ = n.peerSrv.Close()
		<-n.loopDone
		n.raft.Stop()
		n.tr.stop()
		n.serveGroup.Wait()
		n.stopErr = n.wal.Close()
	})
	return n.stopErr
}
