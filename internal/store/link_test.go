package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// fakeNode writes down what the links tell it.
type fakeNode struct {
	mu       sync.Mutex
	msgs     []*pb.Message
	files    []string
	fileErr  error
	lost     map[uint64]int
	dead     map[uint64]int
	gone     map[uint64]bool
	removed  bool
	receives chan struct{} // set: receivedFiles waits for it
}

func (f *fakeNode) received(msg *pb.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, msg)
}

func (f *fakeNode) receivedFiles(_ *pb.Message, r io.Reader) error {
	b, err := io.ReadAll(r)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files = append(f.files, string(b))
	return errors.Join(err, f.fileErr)
}

func (f *fakeNode) unreachable(id uint64) { f.mu.Lock(); defer f.mu.Unlock(); f.lost[id]++ }
func (f *fakeNode) died(id uint64)        { f.mu.Lock(); defer f.mu.Unlock(); f.dead[id]++ }
func (f *fakeNode) isRemoved(id uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gone[id]
}
func (f *fakeNode) setRemoved() { f.mu.Lock(); defer f.mu.Unlock(); f.removed = true }

func (f *fakeNode) get(g func() bool) func() bool {
	return func() bool { f.mu.Lock(); defer f.mu.Unlock(); return g() }
}

func (f *fakeNode) lostTo(id uint64) int { f.mu.Lock(); defer f.mu.Unlock(); return f.lost[id] }

func (f *fakeNode) indexes() (out []uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, msg := range f.msgs {
		out = append(out, msg.GetIndex())
	}
	return out
}

type linkEnd struct {
	*links
	node *fakeNode
	srv  *http.Server
	addr string
}

func newLinkEnd(t *testing.T, id uint64) *linkEnd {
	f := &fakeNode{lost: map[uint64]int{}, dead: map[uint64]int{}, gone: map[uint64]bool{}}
	e := &linkEnd{links: newLinks(id, f), node: f, addr: "127.0.0.1:0"}
	e.listen(t)
	t.Cleanup(func() { _ = e.srv.Close(); e.stop() })
	return e
}

func (e *linkEnd) listen(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", e.addr)
	if err != nil {
		t.Fatal(err)
	}
	e.addr = ln.Addr().String()
	e.srv = &http.Server{Handler: e.handler()}
	go func() { _ = e.srv.Serve(ln) }()
}

func (e *linkEnd) url() string { return "http://" + e.addr }

func message(from, to, index uint64) *pb.Message {
	return &pb.Message{Type: pb.MsgApp.Enum(), From: new(from), To: new(to), Index: new(index),
		Entries: []*pb.Entry{{Index: new(index), Data: []byte(strings.Repeat("x", int(index%100)))}}}
}

// Messages arrive in order and one time, also with others at the same time.
func TestLinkSends(t *testing.T) {
	a, b, c := newLinkEnd(t, 1), newLinkEnd(t, 2), newLinkEnd(t, 3)
	all := map[uint64]string{1: a.url(), 2: b.url(), 3: c.url()}
	for _, e := range []*linkEnd{a, b, c} {
		e.set(all)
	}
	var want []uint64
	for i := range uint64(2000) {
		want = append(want, i)
		a.send([]*pb.Message{message(1, 2, i), message(1, 3, i)})
	}
	for _, e := range []*linkEnd{b, c} {
		waitFor(t, "2000 messages", e.node.get(func() bool { return len(e.node.msgs) == 2000 }))
		if !slices.Equal(e.node.indexes(), want) {
			t.Error("wrong order")
		}
		if got := e.node.msgs[199]; len(got.GetEntries()[0].GetData()) != 99 {
			t.Errorf("message 199 = %v", got)
		}
	}
	// A member without a link, and one that is not in the list any more.
	a.send([]*pb.Message{message(1, 9, 1)})
	a.set(map[uint64]string{1: a.url(), 3: c.url()})
	a.send([]*pb.Message{message(1, 2, 1)})
	if a.node.lostTo(9) != 1 || a.node.lostTo(2) == 0 {
		t.Errorf("reported as lost: %d and %d", a.node.lostTo(9), a.node.lostTo(2))
	}
	waitFor(t, "end of the stream", func() bool { return !b.hears(1) })
}

// A process that is gone gives a hint at once. A listener that starts again, or
// a member that never had a stream to us, gives none while the other stream is
// there.
func TestLinkHint(t *testing.T) {
	a, b := newLinkEnd(t, 1), newLinkEnd(t, 2)
	all := map[uint64]string{1: a.url(), 2: b.url()}
	a.set(all)
	b.set(all)
	waitFor(t, "both streams", func() bool { return a.hears(2) && b.hears(1) })

	// Only the listener of b goes, with the stream to it.
	_ = b.srv.Close()
	b.closeIncoming()
	time.Sleep(100 * time.Millisecond)
	a.node.mu.Lock()
	lost, dead := a.node.lost[2], a.node.dead[2]
	a.node.mu.Unlock()
	if lost < 3 || dead != 0 {
		t.Errorf("without the listener: %d times lost, %d times dead, want many and 0", lost, dead)
	}
	b.listen(t)
	waitFor(t, "the stream again", func() bool { return b.hears(1) })
	a.send([]*pb.Message{message(1, 2, 7)})
	waitFor(t, "a message after it", b.node.get(func() bool { return len(b.node.msgs) == 1 }))

	// Now all of b goes, as with a dead process.
	_ = b.srv.Close()
	b.stop()
	start := time.Now()
	waitFor(t, "the hint", a.node.get(func() bool { return a.node.dead[2] > 0 }))
	if took := time.Since(start); took > 200*time.Millisecond {
		t.Errorf("the hint took %v", took)
	}
}

func (ls *links) closeIncoming() {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	for c := range ls.conns {
		_ = c.Close()
	}
}

func TestLinkPartition(t *testing.T) {
	a, b := newLinkEnd(t, 1), newLinkEnd(t, 2)
	all := map[uint64]string{1: a.url(), 2: b.url()}
	a.set(all)
	b.set(all)
	send := func(i uint64) {
		a.send([]*pb.Message{message(1, 2, i)})
		b.send([]*pb.Message{message(2, 1, i)})
	}
	waitFor(t, "both streams", func() bool { return a.hears(2) && b.hears(1) })
	send(1)
	waitFor(t, "first messages", func() bool { return len(a.node.indexes()) == 1 && len(b.node.indexes()) == 1 })
	a.partition([]uint64{2}) // cuts both directions
	send(2)
	time.Sleep(50 * time.Millisecond)
	if err := a.sendFiles(message(1, 2, 2), strings.NewReader("x")); err == nil {
		t.Error("files went through a partition")
	}
	if err := b.sendFiles(message(2, 1, 2), strings.NewReader("x")); err == nil {
		t.Error("files came through a partition")
	}
	if got := a.partitioned(); !slices.Equal(got, []uint64{2}) {
		t.Errorf("partitioned = %v", got)
	}
	a.partition(nil)
	send(3)
	waitFor(t, "messages after it", func() bool { return len(a.node.indexes()) == 2 && len(b.node.indexes()) == 2 })
	if !slices.Equal(a.node.indexes(), []uint64{1, 3}) || !slices.Equal(b.node.indexes(), []uint64{1, 3}) {
		t.Errorf("got %v and %v, want 1 and 3", a.node.indexes(), b.node.indexes())
	}
}

func TestLinkRemovedMember(t *testing.T) {
	a, b := newLinkEnd(t, 1), newLinkEnd(t, 2)
	a.set(map[uint64]string{1: a.url(), 2: b.url()})
	waitFor(t, "the stream", func() bool { return b.hears(1) })
	b.node.mu.Lock()
	b.node.gone[1] = true
	b.node.mu.Unlock()
	a.send([]*pb.Message{message(1, 2, 1)}) // b ends the stream, and the next dial gets 410
	waitFor(t, "the reason", a.node.get(func() bool { return a.node.removed }))
	if got := b.node.indexes(); len(got) > 0 {
		t.Errorf("b took %v from a removed member", got)
	}
	if err := a.sendFiles(message(1, 2, 2), strings.NewReader("x")); err == nil {
		t.Error("b took files from a removed member")
	}
}

// An old process at the address of a new member must not get its messages.
func TestLinkWrongMember(t *testing.T) {
	a, b := newLinkEnd(t, 1), newLinkEnd(t, 2)
	a.set(map[uint64]string{3: b.url()})
	a.send([]*pb.Message{message(1, 3, 1)})
	waitFor(t, "the lost message", func() bool { return a.node.lostTo(3) > 0 })
	if err := a.sendFiles(message(1, 3, 2), strings.NewReader("x")); err == nil {
		t.Error("member 2 took files for member 3")
	}
	if len(b.node.indexes()) > 0 || a.node.removed {
		t.Errorf("member 2 took %v, removed = %v", b.node.indexes(), a.node.removed)
	}
}

func TestLinkFiles(t *testing.T) {
	a, b := newLinkEnd(t, 1), newLinkEnd(t, 2)
	a.set(map[uint64]string{1: a.url(), 2: b.url()})
	content := strings.Repeat("0123456789", 100_000)
	if err := a.sendFiles(message(1, 2, 5), strings.NewReader(content)); err != nil {
		t.Fatal(err)
	}
	if len(b.node.files) != 1 || b.node.files[0] != content {
		t.Error("wrong files")
	}
	b.node.fileErr = errors.New("damaged")
	if err := a.sendFiles(message(1, 2, 5), strings.NewReader("x")); err == nil {
		t.Error("the error of the receiver is lost")
	}
	b.node.fileErr = nil
	// The sender cannot read its files to the end.
	broken := io.MultiReader(strings.NewReader("abc"), readerFunc(func([]byte) (int, error) { return 0, errors.New("disk") }))
	if err := a.sendFiles(message(1, 2, 5), broken); err == nil {
		t.Error("the error of the sender is lost")
	}
	if err := a.sendFiles(message(1, 7, 5), strings.NewReader("x")); err == nil {
		t.Error("files went to a stranger")
	}
	a.stop()
	if err := a.sendFiles(message(1, 2, 5), strings.NewReader("x")); err == nil {
		t.Error("files went out after the stop")
	}
}

// A slow member must not make the queue grow without a limit.
func TestLinkQueueLimit(t *testing.T) {
	ln := listenLoopback(t) // takes connections and never answers
	defer ln.Close()
	a := newLinkEnd(t, 1)
	a.set(map[uint64]string{1: a.url(), 2: "http://" + ln.Addr().String()})
	for i := range uint64(maxWaiting + 10) {
		a.send([]*pb.Message{message(1, 2, i)})
	}
	if got := a.get(2).queue.len(); got != maxWaiting {
		t.Errorf("%d messages wait, want %d", got, maxWaiting)
	}
	if got := a.node.lostTo(2); got != 10 {
		t.Errorf("%d reported as lost, want 10", got)
	}
}

func TestLinkBadRequests(t *testing.T) {
	b := newLinkEnd(t, 2)
	for _, tc := range []struct {
		method, path string
		from, to     string
		body         string
		code         int
	}{
		{"GET", streamPath, "", "2", "", 400},
		{"GET", streamPath, "x", "2", "", 400},
		{"GET", streamPath, "1", "2", "", 426},
		{"GET", streamPath, "1", "3", "", 421},
		{"GET", streamPath, "1", "", "", 421},
		{"POST", filesPath, "", "2", "", 400},
		{"POST", filesPath, "1", "3", "", 421},
		{"POST", filesPath, "1", "2", "abc", 400},
		{"GET", "/", "1", "2", "", 404},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set(fromHeader, tc.from)
		req.Header.Set(toHeader, tc.to)
		rec := httptest.NewRecorder()
		b.handler().ServeHTTP(rec, req)
		if rec.Code != tc.code {
			t.Errorf("%s %s from %q to %q: %d, want %d", tc.method, tc.path, tc.from, tc.to, rec.Code, tc.code)
		}
	}
	// A message that is too long, or is none, ends the stream.
	for _, frame := range [][]byte{binary.LittleEndian.AppendUint32(nil, maxMessage+1), {2, 0, 0, 0, 0xff, 0xff}} {
		c, err := net.Dial("tcp", b.addr)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: b\r\nConnection: Upgrade\r\nUpgrade: %s\r\n%s: 1\r\n%s: 2\r\n\r\n%s", streamPath, protocol, fromHeader, toHeader, frame)
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if got, err := io.ReadAll(c); err != nil || !bytes.Contains(got, []byte("101")) {
			t.Errorf("answer %q, %v", got, err)
		}
		_ = c.Close()
	}
	if len(b.node.indexes()) > 0 {
		t.Error("b took a wrong message")
	}
}
