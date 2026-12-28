package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Members talk over one TCP stream for each direction. It starts as an HTTP
// upgrade on the peer port, and then has messages: length (4 bytes), protobuf.
// All messages that wait are written before one flush. A message is sent one
// time or not at all: raft sends the others again itself, but a write that
// arrives two times would happen two times.
//
// The files of a state go over their own connection, so that heartbeats do not
// wait behind gigabytes.
const (
	streamPath = "/raft/stream"
	filesPath  = "/raft/files"
	protocol   = "keel-raft-2"
	fromHeader = "Keel-From"
	toHeader   = "Keel-To"

	maxMessage  = 64 << 20
	maxWaiting  = 4096                  // messages for one member
	minRedial   = 10 * time.Millisecond // between two tries, two times longer each time
	maxRedial   = 500 * time.Millisecond
	peerTimeout = 3 * time.Second  // for a dial, a write, and data without a TCP ack
	filesIdle   = 30 * time.Second // a transfer ends when no byte moves for this time
)

// receiver is what the links need from the node.
type receiver interface {
	received(msg *pb.Message)
	// receivedFiles gets a message and the stream with its files.
	receivedFiles(msg *pb.Message, files io.Reader) error
	unreachable(id uint64)
	// died is called when no process answers at the address of a member, and its
	// own stream to this member has ended too.
	died(id uint64)
	isRemoved(id uint64) bool
	// setRemoved is called when another member says that this one is out.
	setRemoved()
}

type links struct {
	self uint64
	node receiver

	mu    sync.Mutex
	peers map[uint64]*link
	drop  map[uint64]bool     // the fault injector: no traffic from or to these
	conns map[net.Conn]uint64 // incoming streams: from
	ended bool
	wg    sync.WaitGroup
}

// link sends to one member.
type link struct {
	all    *links
	id     uint64
	url    string
	queue  *queue[*pb.Message]
	ctx    context.Context
	cancel context.CancelFunc
}

func newLinks(self uint64, node receiver) *links {
	return &links{self: self, node: node, peers: map[uint64]*link{}, drop: map[uint64]bool{}, conns: map[net.Conn]uint64{}}
}

// set makes the links go to exactly these members.
func (ls *links) set(urls map[uint64]string) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	for id, l := range ls.peers {
		if urls[id] != l.url {
			l.cancel()
			delete(ls.peers, id)
		}
	}
	for id, u := range urls {
		if id == ls.self || u == "" || ls.peers[id] != nil || ls.ended {
			continue
		}
		l := &link{all: ls, id: id, url: u, queue: newQueue[*pb.Message]()}
		l.ctx, l.cancel = context.WithCancel(context.Background())
		ls.peers[id] = l
		ls.wg.Go(l.run)
	}
}

func (ls *links) get(id uint64) *link {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if ls.drop[id] {
		return nil
	}
	return ls.peers[id]
}

func (ls *links) dropped(id uint64) bool {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return ls.drop[id]
}

// partition replaces the list of members without traffic.
func (ls *links) partition(ids []uint64) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	clear(ls.drop)
	for _, id := range ids {
		ls.drop[id] = true
	}
}

func (ls *links) partitioned() []uint64 {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var out []uint64
	for id := range ls.drop {
		out = append(out, id)
	}
	return out
}

// send never waits. A message that cannot go is dropped, and raft hears it.
func (ls *links) send(msgs []*pb.Message) {
	for _, msg := range msgs {
		if l := ls.get(msg.GetTo()); l != nil && l.queue.len() < maxWaiting {
			l.queue.put(msg)
		} else {
			ls.node.unreachable(msg.GetTo())
		}
	}
}

// stop closes all connections and waits for the goroutines.
func (ls *links) stop() {
	ls.mu.Lock()
	ls.ended = true
	for _, l := range ls.peers {
		l.cancel()
	}
	for c := range ls.conns {
		_ = c.Close()
	}
	ls.mu.Unlock()
	ls.wg.Wait()
}

func (l *link) run() {
	wait := minRedial
	for l.ctx.Err() == nil {
		c, err := l.dial()
		if err == nil {
			wait = 0 // a refusal right after the end of a stream is the hint
			_ = l.stream(c)
		}
		l.queue.take() // too old for the next connection
		l.all.node.unreachable(l.id)
		if errors.Is(err, syscall.ECONNREFUSED) && !l.all.hears(l.id) {
			l.all.node.died(l.id)
		}
		select {
		case <-l.ctx.Done():
		case <-time.After(wait):
		}
		wait = min(max(2*wait, minRedial), maxRedial)
	}
}

// hears is true if there is a stream from member id.
func (ls *links) hears(id uint64) bool {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	for _, from := range ls.conns {
		if from == id {
			return true
		}
	}
	return false
}

// stream sends until the connection breaks.
func (l *link) stream(c net.Conn) error {
	defer c.Close()
	stop := context.AfterFunc(l.ctx, func() { _ = c.Close() })
	defer stop()
	// The other side never writes. So the end of this read is the end of the
	// connection, and it shows at once when the process at the other end dies.
	broken := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, c)
		close(broken)
	}()
	w := bufio.NewWriterSize(c, 64<<10)
	var buf []byte
	var err error
	for {
		select {
		case <-broken:
			return io.ErrUnexpectedEOF
		case <-l.queue.wake:
		}
		if err := c.SetWriteDeadline(time.Now().Add(peerTimeout)); err != nil {
			return err
		}
		for _, msg := range l.queue.take() {
			if buf, err = appendMessage(buf[:0], msg); err != nil {
				return err
			}
			if _, err := w.Write(buf); err != nil {
				return err
			}
		}
		if err := w.Flush(); err != nil {
			return err
		}
	}
}

func (l *link) dial() (net.Conn, error) {
	u, err := url.Parse(l.url)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(l.ctx, peerTimeout)
	defer cancel()
	c, err := dialer.DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	err = func() error {
		if err := c.SetDeadline(time.Now().Add(peerTimeout)); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: %s\r\n%s: %d\r\n%s: %d\r\n\r\n",
			streamPath, u.Host, protocol, fromHeader, l.all.self, toHeader, l.id); err != nil {
			return err
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			return err
		}
		return errors.Join(l.all.check(resp, http.StatusSwitchingProtocols), c.SetDeadline(time.Time{}))
	}()
	if err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

// dialer ends a connection when sent data gets no TCP ack for peerTimeout.
// Without this, a stream that lost its network could need minutes until it
// goes on or fails.
var dialer = &net.Dialer{Control: func(_, _ string, c syscall.RawConn) error {
	if runtime.GOOS != "linux" {
		return nil
	}
	const tcpUserTimeout = 0x12
	return c.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(peerTimeout.Milliseconds()))
	})
}}

func (ls *links) check(resp *http.Response, want int) error {
	if resp.StatusCode == want {
		return nil
	}
	if resp.StatusCode == http.StatusGone {
		// The other member has applied our removal. Maybe we never see the
		// entry, because the leader does not send to a removed member.
		ls.node.setRemoved()
	}
	return fmt.Errorf("store: the other member answered %s", resp.Status)
}

func appendMessage(b []byte, msg *pb.Message) ([]byte, error) {
	b = append(b, 0, 0, 0, 0)
	b, err := proto.MarshalOptions{}.MarshalAppend(b, msg)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(b, uint32(len(b)-4))
	return b, nil
}

func readMessage(r io.Reader) (*pb.Message, error) {
	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(size[:])
	if n > maxMessage {
		return nil, errors.New("store: message too long")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	msg := &pb.Message{}
	return msg, proto.Unmarshal(b, msg)
}

func (ls *links) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+streamPath, ls.serveStream)
	mux.HandleFunc("POST "+filesPath, ls.serveFiles)
	return mux
}

// welcome returns the id of the sender. It is 0, and the request has its
// answer, if the sender must not talk to us.
func (ls *links) welcome(w http.ResponseWriter, r *http.Request) uint64 {
	from, err := strconv.ParseUint(r.Header.Get(fromHeader), 10, 64)
	if err != nil {
		http.Error(w, "no "+fromHeader, http.StatusBadRequest)
		return 0
	}
	if ls.node.isRemoved(from) {
		http.Error(w, "this member was removed", http.StatusGone)
		return 0
	}
	// An address can get a new member while the old one still runs there.
	if to := r.Header.Get(toHeader); to != strconv.FormatUint(ls.self, 10) {
		http.Error(w, fmt.Sprintf("this is member %d and not %s", ls.self, to), http.StatusMisdirectedRequest)
		return 0
	}
	return from
}

func (ls *links) serveStream(w http.ResponseWriter, r *http.Request) {
	from := ls.welcome(w, r)
	if from == 0 {
		return
	}
	if r.Header.Get("Upgrade") != protocol {
		http.Error(w, "want the protocol "+protocol, http.StatusUpgradeRequired)
		return
	}
	h, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "no stream", http.StatusInternalServerError)
		return
	}
	c, rw, err := h.Hijack()
	if err != nil {
		return
	}
	defer c.Close()
	ls.mu.Lock()
	ended := ls.ended
	ls.conns[c] = from
	ls.mu.Unlock()
	defer func() {
		ls.mu.Lock()
		delete(ls.conns, c)
		ls.mu.Unlock()
	}()
	if ended {
		return
	}
	if _, err := fmt.Fprintf(c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\n\r\n", protocol); err != nil {
		return
	}
	in := bufio.NewReaderSize(io.MultiReader(rw.Reader, c), 64<<10)
	for {
		msg, err := readMessage(in)
		if err != nil {
			return
		}
		if ls.node.isRemoved(from) {
			return // the next dial gets the reason
		}
		if !ls.dropped(from) {
			ls.node.received(msg)
		}
	}
}

// sendFiles sends a message and the files that belong to it, and waits until
// the other member has them on its disk.
func (ls *links) sendFiles(msg *pb.Message, files io.Reader) error {
	l := ls.get(msg.GetTo())
	if l == nil {
		return errors.New("store: no link")
	}
	head, err := appendMessage(nil, msg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(l.ctx)
	defer cancel()
	idle := time.AfterFunc(filesIdle, cancel)
	defer idle.Stop()
	body := io.MultiReader(bytes.NewReader(head), readerFunc(func(b []byte) (int, error) {
		idle.Reset(filesIdle)
		if ls.dropped(l.id) {
			return 0, errors.New("store: partitioned")
		}
		return files.Read(b)
	}))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.url+filesPath, body)
	if err != nil {
		return err
	}
	req.Header.Set(fromHeader, strconv.FormatUint(ls.self, 10))
	req.Header.Set(toHeader, strconv.FormatUint(msg.GetTo(), 10))
	resp, err := filesClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return ls.check(resp, http.StatusNoContent)
}

var filesClient = &http.Client{Transport: &http.Transport{DisableKeepAlives: true, WriteBufferSize: 256 << 10}}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(b []byte) (int, error) { return f(b) }

func (ls *links) serveFiles(w http.ResponseWriter, r *http.Request) {
	if ls.welcome(w, r) == 0 {
		return
	}
	in := bufio.NewReaderSize(r.Body, 256<<10)
	msg, err := readMessage(in)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if ls.dropped(msg.GetFrom()) {
		http.Error(w, "partitioned", http.StatusServiceUnavailable)
		return
	}
	if err := ls.node.receivedFiles(msg, in); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
