package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	raftPath      = "/raft/message"
	snapshotPath  = "/raft/snapshot"
	peerQueueSize = 4096
	maxMessage    = 64 << 20
	// A snapshot transfer stops when no byte moves for this time.
	snapshotIdle = 30 * time.Second
)

// stepper is the part of the node that the transport calls.
type stepper interface {
	Step(ctx context.Context, m *pb.Message) error
	ReportUnreachable(id uint64)
	ReportSnapshot(id uint64, failed bool)
	// OpenSnapshot opens the snapshot file that a MsgSnap names.
	OpenSnapshot(index, term uint64) (io.ReadCloser, error)
	// ReceiveSnapshot makes the file durable. It checks all of it.
	ReceiveSnapshot(r io.Reader, index, term uint64) error
	// IsRemoved reports whether id was removed from the cluster.
	IsRemoved(id uint64) bool
	// MarkRemoved records that a peer told this node it was removed.
	MarkRemoved()
}

// transport sends raft messages to peers by HTTP POST and receives them on the
// peer port. Each peer has bounded queues with their own sender goroutines, so
// a slow or dead peer never blocks the raft loop. It also holds the fault
// injector: messages to and from dropped peers are discarded on both sides.
//
// Forwarded proposals have their own queue. A node without a leader blocks a
// proposal until the request times out, and election messages must not wait
// behind it: without them the cluster cannot get a leader.
type transport struct {
	self   uint64
	node   stepper
	client *http.Client
	// snapClient has no time limit for the complete request.
	snapClient *http.Client

	mu    sync.RWMutex
	peers map[uint64]*peer
	drop  map[uint64]bool
}

type peer struct {
	id   uint64
	url  string
	q    chan *pb.Message
	prop chan *pb.Message // MsgProp only
	stop chan struct{}
	done chan struct{}

	snaps  sync.WaitGroup // running snapshot transfers
	silent atomic.Bool    // the last message got no answer
}

func newTransport(self uint64, node stepper) *transport {
	return &transport{
		self: self,
		node: node,
		client: &http.Client{
			Timeout: 2 * time.Second,
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 4,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		snapClient: &http.Client{Transport: &http.Transport{DisableKeepAlives: true}},

		peers: map[uint64]*peer{},
		drop:  map[uint64]bool{},
	}
}

// addPeer registers or updates a peer URL. It ignores the node itself.
func (t *transport) addPeer(id uint64, url string) {
	if id == t.self || url == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if p, ok := t.peers[id]; ok {
		if p.url == url {
			return
		}
		close(p.stop)
	}
	p := &peer{id: id, url: url, q: make(chan *pb.Message, peerQueueSize), prop: make(chan *pb.Message, peerQueueSize), stop: make(chan struct{}), done: make(chan struct{})}
	t.peers[id] = p
	go t.run(p)
}

func (t *transport) removePeer(id uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p, ok := t.peers[id]; ok {
		close(p.stop)
		delete(t.peers, id)
	}
}

func (t *transport) peerURLs() map[uint64]string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make(map[uint64]string, len(t.peers))
	for id, p := range t.peers {
		out[id] = p.url
	}
	return out
}

// partition drops all traffic to and from the given peers until heal.
func (t *transport) partition(ids []uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.drop = map[uint64]bool{}
	for _, id := range ids {
		t.drop[id] = true
	}
}

func (t *transport) heal() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.drop = map[uint64]bool{}
}

func (t *transport) dropped() []uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]uint64, 0, len(t.drop))
	for id := range t.drop {
		out = append(out, id)
	}
	return out
}

// reachable is true if the peer answered the last message.
func (t *transport) reachable(id uint64) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	p, ok := t.peers[id]
	return ok && !p.silent.Load()
}

func (t *transport) isDropped(id uint64) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.drop[id]
}

// send queues messages. It never blocks.
func (t *transport) send(msgs []*pb.Message) {
	for _, m := range msgs {
		to := m.GetTo()
		t.mu.RLock()
		p, ok := t.peers[to]
		dropped := t.drop[to]
		t.mu.RUnlock()
		if !ok || dropped {
			t.fail(m)
			continue
		}
		q := p.q
		if m.GetType() == pb.MsgProp {
			q = p.prop
		}
		select {
		case q <- m:
		default:
			t.fail(m)
		}
	}
}

func (t *transport) fail(m *pb.Message) {
	t.node.ReportUnreachable(m.GetTo())
	if m.GetType() == pb.MsgSnap {
		t.node.ReportSnapshot(m.GetTo(), true)
	}
}

func (t *transport) run(p *peer) {
	defer close(p.done)
	var wg sync.WaitGroup
	wg.Go(func() { t.drain(p, p.prop) })
	t.drain(p, p.q)
	wg.Wait()
	p.snaps.Wait()
}

// drain posts the messages of one queue in order until the peer stops.
func (t *transport) drain(p *peer, q <-chan *pb.Message) {
	for {
		select {
		case <-p.stop:
			return
		case m := <-q:
			if t.isDropped(p.id) {
				t.fail(m)
				continue
			}
			if m.GetType() == pb.MsgSnap {
				// It can take long. Heartbeats must not wait behind it.
				p.snaps.Go(func() { t.sendSnapshot(p, m) })
				continue
			}
			err := t.post(p.url, m)
			p.silent.Store(err != nil)
			if err != nil {
				t.fail(m)
			}
		}
	}
}

func (t *transport) post(url string, m *pb.Message) error {
	b, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	resp, err := t.client.Post(url+raftPath, "application/x-protobuf", bytes.NewReader(b))
	return t.answer(resp, err)
}

func (t *transport) answer(resp *http.Response, err error) error {
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusGone {
		// The peer applied our removal; we may never see the entry ourselves,
		// because the leader stops replicating to a removed member.
		t.node.MarkRemoved()
		return errPeerStatus
	}
	if resp.StatusCode != http.StatusNoContent {
		return errPeerStatus
	}
	return nil
}

// sendSnapshot streams the snapshot file to a peer: the length of the message
// (4 bytes), the message, the file. Raft waits for the report, so there must
// be one for every outcome.
func (t *transport) sendSnapshot(p *peer, m *pb.Message) {
	err := func() error {
		meta := m.GetSnapshot().GetMetadata()
		f, err := t.node.OpenSnapshot(meta.GetIndex(), meta.GetTerm())
		if err != nil {
			return err
		}
		defer f.Close()
		b, err := proto.Marshal(m)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		idle := time.AfterFunc(snapshotIdle, cancel)
		defer idle.Stop()
		go func() {
			select {
			case <-p.stop:
				cancel()
			case <-ctx.Done():
			}
		}()
		head := append(binary.LittleEndian.AppendUint32(nil, uint32(len(b))), b...)
		body := io.MultiReader(bytes.NewReader(head), readerFunc(func(b []byte) (int, error) {
			idle.Reset(snapshotIdle)
			return f.Read(b)
		}))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url+snapshotPath, body)
		if err != nil {
			return err
		}
		return t.answer(t.snapClient.Do(req))
	}()
	if err != nil {
		t.fail(m)
		return
	}
	t.node.ReportSnapshot(p.id, false)
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(b []byte) (int, error) { return f(b) }

// serveSnapshot receives a snapshot on the peer port. Raft hears of it only
// when the file is complete, checked and durable.
func (t *transport) serveSnapshot(w http.ResponseWriter, r *http.Request) {
	var size [4]byte
	if _, err := io.ReadFull(r.Body, size[:]); err != nil || binary.LittleEndian.Uint32(size[:]) > maxMessage {
		http.Error(w, "bad snapshot message", http.StatusBadRequest)
		return
	}
	m, ok := t.message(w, io.LimitReader(r.Body, int64(binary.LittleEndian.Uint32(size[:]))))
	if !ok {
		return
	}
	meta := m.GetSnapshot().GetMetadata()
	if err := t.node.ReceiveSnapshot(r.Body, meta.GetIndex(), meta.GetTerm()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	t.step(w, r, m)
}

// stop ends all sender goroutines.
func (t *transport) stop() {
	t.mu.Lock()
	ps := make([]*peer, 0, len(t.peers))
	for id, p := range t.peers {
		close(p.stop)
		ps = append(ps, p)
		delete(t.peers, id)
	}
	t.mu.Unlock()
	for _, p := range ps {
		<-p.done
	}
	t.client.CloseIdleConnections()
}

// ServeHTTP receives one raft message on the peer port.
func (t *transport) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if m, ok := t.message(w, io.LimitReader(r.Body, maxMessage)); ok {
		t.step(w, r, m)
	}
}

// message reads a message. It answers the request itself if the message is bad
// or not welcome.
func (t *transport) message(w http.ResponseWriter, r io.Reader) (*pb.Message, bool) {
	b, err := io.ReadAll(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, false
	}
	m := &pb.Message{}
	if err := proto.Unmarshal(b, m); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, false
	}
	if t.isDropped(m.GetFrom()) {
		// The fault injector makes the link look dead to the sender too.
		http.Error(w, "partitioned", http.StatusServiceUnavailable)
		return nil, false
	}
	if t.node.IsRemoved(m.GetFrom()) {
		http.Error(w, "member removed", http.StatusGone)
		return nil, false
	}
	return m, true
}

func (t *transport) step(w http.ResponseWriter, r *http.Request, m *pb.Message) {
	if err := t.node.Step(r.Context(), m); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
