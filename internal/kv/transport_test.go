package kv

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type snapReport struct {
	id     uint64
	failed bool
}

// fakeStepper records what the transport reports to the node.
type fakeStepper struct {
	mu          sync.Mutex
	stepped     []*pb.Message
	unreachable []uint64
	snaps       []snapReport
	removedIDs  map[uint64]bool
	markRemoved int
	stepErr     error
}

func (f *fakeStepper) Step(_ context.Context, m *pb.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stepped = append(f.stepped, m)
	return f.stepErr
}
func (f *fakeStepper) ReportUnreachable(id uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unreachable = append(f.unreachable, id)
}
func (f *fakeStepper) ReportSnapshot(id uint64, failed bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snaps = append(f.snaps, snapReport{id, failed})
}
func (f *fakeStepper) IsRemoved(id uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.removedIDs[id]
}
func (f *fakeStepper) MarkRemoved() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.markRemoved++
}

func (f *fakeStepper) state() ([]uint64, []snapReport, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint64(nil), f.unreachable...), append([]snapReport(nil), f.snaps...), f.markRemoved
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func msg(typ pb.MessageType, from, to uint64) *pb.Message {
	return &pb.Message{Type: typ.Enum(), From: proto.Uint64(from), To: proto.Uint64(to)}
}

// peerServer answers raft posts with the given status code.
func peerServer(t *testing.T, code *int, mu *sync.Mutex) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		c := *code
		mu.Unlock()
		w.WriteHeader(c)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestTransportReportsSnapshotResults(t *testing.T) {
	var mu sync.Mutex
	code := http.StatusNoContent
	srv := peerServer(t, &code, &mu)
	node := &fakeStepper{}
	tr := newTransport(1, node)
	defer tr.stop()
	tr.addPeer(2, srv.URL)

	// A delivered snapshot is reported as a success; a delivered append is
	// not reported at all.
	tr.send([]*pb.Message{msg(pb.MsgApp, 1, 2), msg(pb.MsgSnap, 1, 2)})
	waitFor(t, "snapshot success", func() bool { _, s, _ := node.state(); return len(s) == 1 })
	unr, snaps, _ := node.state()
	if len(unr) != 0 || snaps[0] != (snapReport{2, false}) {
		t.Fatalf("after success: unreachable %v snaps %v", unr, snaps)
	}

	// A peer that answers with an error status is unreachable, and a
	// snapshot to it failed.
	mu.Lock()
	code = http.StatusServiceUnavailable
	mu.Unlock()
	tr.send([]*pb.Message{msg(pb.MsgApp, 1, 2)})
	waitFor(t, "unreachable", func() bool { u, _, _ := node.state(); return len(u) == 1 })
	if _, s, _ := node.state(); len(s) != 1 {
		t.Fatalf("an append failure reported a snapshot: %v", s)
	}
	tr.send([]*pb.Message{msg(pb.MsgSnap, 1, 2)})
	waitFor(t, "snapshot failure", func() bool { _, s, _ := node.state(); return len(s) == 2 })
	if _, s, _ := node.state(); s[1] != (snapReport{2, true}) {
		t.Fatalf("snapshot failure report = %v", s[1])
	}

	// HTTP 200 is not the expected 204 and counts as a failure.
	mu.Lock()
	code = http.StatusOK
	mu.Unlock()
	tr.send([]*pb.Message{msg(pb.MsgApp, 1, 2)})
	waitFor(t, "200 counted as failure", func() bool { u, _, _ := node.state(); return len(u) == 3 })

	// 410 Gone means that the peer applied our removal.
	mu.Lock()
	code = http.StatusGone
	mu.Unlock()
	tr.send([]*pb.Message{msg(pb.MsgApp, 1, 2)})
	waitFor(t, "mark removed", func() bool { _, _, n := node.state(); return n == 1 })
}

func TestTransportFailsUnknownAndDroppedPeers(t *testing.T) {
	node := &fakeStepper{}
	tr := newTransport(1, node)
	defer tr.stop()
	tr.send([]*pb.Message{msg(pb.MsgSnap, 1, 9)})
	unr, snaps, _ := node.state()
	if len(unr) != 1 || unr[0] != 9 || len(snaps) != 1 || snaps[0] != (snapReport{9, true}) {
		t.Fatalf("unknown peer: unreachable %v snaps %v", unr, snaps)
	}
	tr.addPeer(2, "http://127.0.0.1:1")
	tr.partition([]uint64{2})
	tr.send([]*pb.Message{msg(pb.MsgApp, 1, 2)})
	if unr, _, _ := node.state(); len(unr) != 2 || unr[1] != 2 {
		t.Fatalf("dropped peer: unreachable %v", unr)
	}
}

func TestTransportAddPeerURLChange(t *testing.T) {
	node := &fakeStepper{}
	tr := newTransport(1, node)
	defer tr.stop()
	tr.addPeer(1, "http://self") // the node itself is ignored
	tr.addPeer(2, "")            // an empty URL is ignored
	tr.addPeer(2, "http://a")
	tr.mu.RLock()
	first := tr.peers[2]
	tr.mu.RUnlock()
	tr.addPeer(2, "http://a") // same URL: keep the sender
	tr.mu.RLock()
	same := tr.peers[2]
	tr.mu.RUnlock()
	if same != first {
		t.Fatal("same URL replaced the sender")
	}
	tr.addPeer(2, "http://b")
	urls := tr.peerURLs()
	if len(urls) != 1 || urls[2] != "http://b" {
		t.Fatalf("peer URLs = %v", urls)
	}
	select {
	case <-first.done:
	case <-time.After(2 * time.Second):
		t.Fatal("old sender not stopped after URL change")
	}
	tr.removePeer(2)
	if len(tr.peerURLs()) != 0 {
		t.Fatal("peer not removed")
	}
}

func TestTransportServeHTTP(t *testing.T) {
	node := &fakeStepper{removedIDs: map[uint64]bool{3: true}}
	tr := newTransport(1, node)
	defer tr.stop()
	post := func(m *pb.Message) int {
		b, _ := proto.Marshal(m)
		rec := httptest.NewRecorder()
		tr.ServeHTTP(rec, httptest.NewRequest("POST", raftPath, bytesReader(b)))
		return rec.Code
	}
	if c := post(msg(pb.MsgApp, 2, 1)); c != http.StatusNoContent {
		t.Fatalf("normal message = %d", c)
	}
	if c := post(msg(pb.MsgApp, 3, 1)); c != http.StatusGone {
		t.Fatalf("message from removed member = %d", c)
	}
	tr.partition([]uint64{2})
	if c := post(msg(pb.MsgApp, 2, 1)); c != http.StatusServiceUnavailable {
		t.Fatalf("message from dropped peer = %d", c)
	}
	tr.heal()
	node.stepErr = errors.New("stopped")
	if c := post(msg(pb.MsgApp, 2, 1)); c != http.StatusServiceUnavailable {
		t.Fatalf("step error = %d", c)
	}
	rec := httptest.NewRecorder()
	tr.ServeHTTP(rec, httptest.NewRequest("GET", raftPath, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	tr.ServeHTTP(rec, httptest.NewRequest("POST", raftPath, bytesReader([]byte{0xff, 0xff})))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad protobuf = %d", rec.Code)
	}
	if len(node.stepped) != 2 {
		t.Fatalf("stepped %d messages, want 2", len(node.stepped))
	}
}

// stuckProposals is a node without a leader: raft blocks a proposal there
// until the request ends. Other messages go through.
type stuckProposals struct{ fakeStepper }

func (s *stuckProposals) Step(ctx context.Context, m *pb.Message) error {
	if m.GetType() == pb.MsgProp {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.fakeStepper.Step(ctx, m)
}

// A forwarded proposal must not hold back election messages on the same link.
// If it does, a candidate does not get its votes until the queued proposals
// time out one by one.
func TestTransportProposalDoesNotBlockVotes(t *testing.T) {
	node := &stuckProposals{}
	srv := httptest.NewServer(newTransport(2, node))
	t.Cleanup(srv.Close)
	tr := newTransport(1, &fakeStepper{})
	t.Cleanup(tr.stop)
	tr.addPeer(2, srv.URL)

	tr.send([]*pb.Message{
		msg(pb.MsgProp, 1, 2),
		msg(pb.MsgProp, 1, 2),
		msg(pb.MsgPreVoteResp, 1, 2),
	})
	deadline := time.Now().Add(time.Second)
	for {
		node.mu.Lock()
		n := len(node.stepped)
		node.mu.Unlock()
		if n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("vote did not arrive: it waits behind the proposals")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTransportDeliversProposals(t *testing.T) {
	node := &fakeStepper{}
	srv := httptest.NewServer(newTransport(2, node))
	t.Cleanup(srv.Close)
	tr := newTransport(1, &fakeStepper{})
	t.Cleanup(tr.stop)
	tr.addPeer(2, srv.URL)

	tr.send([]*pb.Message{msg(pb.MsgProp, 1, 2)})
	waitFor(t, "the proposal", func() bool {
		node.mu.Lock()
		defer node.mu.Unlock()
		return len(node.stepped) == 1
	})
}

// stop must not return while a proposal is still on its way.
func TestTransportStopWaitsForProposalSender(t *testing.T) {
	arrived, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(arrived)
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	tr := newTransport(1, &fakeStepper{})
	tr.addPeer(2, srv.URL)
	tr.send([]*pb.Message{msg(pb.MsgProp, 1, 2)})
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("the proposal was not sent")
	}

	stopped := make(chan struct{})
	go func() {
		tr.stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Error("stop returned while a proposal was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-stopped
}

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
