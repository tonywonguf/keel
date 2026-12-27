package kv

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	raftPath      = "/raft/message"
	peerQueueSize = 4096
)

// stepper is the part of the node that the transport calls.
type stepper interface {
	Step(ctx context.Context, m *pb.Message) error
	ReportUnreachable(id uint64)
	ReportSnapshot(id uint64, failed bool)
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
			err := t.post(p.url, m)
			if err != nil {
				t.fail(m)
			} else if m.GetType() == pb.MsgSnap {
				t.node.ReportSnapshot(p.id, false)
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
	b, err := io.ReadAll(io.LimitReader(r.Body, maxRecordSize))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	m := &pb.Message{}
	if err := proto.Unmarshal(b, m); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if t.isDropped(m.GetFrom()) {
		// The fault injector makes the link look dead to the sender too.
		http.Error(w, "partitioned", http.StatusServiceUnavailable)
		return
	}
	if t.node.IsRemoved(m.GetFrom()) {
		http.Error(w, "member removed", http.StatusGone)
		return
	}
	if err := t.node.Step(r.Context(), m); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
