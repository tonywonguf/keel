package store

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
)

// In these tests a tick is 50 ms and the election timeout is 500 ms to 1 s.
const (
	slowTick    = 50 * time.Millisecond
	slowTimeout = 10 * slowTick
)

func slowTicks(cfg *Config) { cfg.TickInterval, cfg.ElectionTick = slowTick, 10 }

// The port of a dead process refuses connections. The others then elect a new
// leader without the wait for the election timeout.
func TestFastFailover(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d members", size), func(t *testing.T) {
			c := newTestClusterWith(t, size, lsm.Options{}, nil, func(c *testCluster) { c.change = slowTicks })
			var took []time.Duration
			for i := range 7 {
				lead := c.waitLeader()
				putN(t, c, lead, "a", 3)
				time.Sleep(3 * slowTick) // all followers have a stream to the leader
				term := c.node(lead).Status().Term
				start := time.Now()
				c.kill(lead)
				next := c.waitLeader()
				putN(t, c, next, fmt.Sprintf("b%d-", i), 1)
				took = append(took, time.Since(start))
				if got := c.node(next).Status().Term; got != term+1 {
					t.Logf("kill %d needed %d elections", i, got-term)
				}
				c.restart(lead)
				c.waitApplied(lead, c.node(next).Status().Commit)
			}
			slices.Sort(took)
			t.Logf("write after the kill of a leader: %v", took)
			// The median, because on a busy machine one of them can be slow.
			if m := took[len(took)/2]; m > slowTimeout/2 {
				t.Errorf("median %v, want less than half of the election timeout (%v)", m, slowTimeout/2)
			}
		})
	}
}

// proxy passes TCP connections to one member and can disturb them.
type proxy struct {
	to   string
	addr string
	// stall is the chance that a piece of data waits for 200 ms, which is what
	// a lost packet costs on Linux.
	stall atomic.Uint32 // percent

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]bool
}

func newProxy(t *testing.T, to string) *proxy {
	p := &proxy{to: to, addr: "127.0.0.1:0", conns: map[net.Conn]bool{}}
	p.up(t)
	t.Cleanup(p.down)
	return p
}

func (p *proxy) up(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.ln, p.addr = ln, ln.Addr().String()
	p.mu.Unlock()
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", p.to)
			if err != nil {
				_ = in.Close()
				continue
			}
			p.mu.Lock()
			p.conns[in], p.conns[out] = true, true
			p.mu.Unlock()
			go p.pass(in, out)
			go p.pass(out, in)
		}
	}()
}

// down refuses new connections and ends the old ones.
func (p *proxy) down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.ln.Close()
	for c := range p.conns {
		_ = c.Close()
	}
	clear(p.conns)
}

func (p *proxy) pass(from, to net.Conn) {
	defer from.Close()
	defer to.Close()
	b := make([]byte, 1400)
	for {
		n, err := from.Read(b)
		if rand.Uint32N(100) < p.stall.Load() {
			time.Sleep(200 * time.Millisecond)
		}
		if _, werr := to.Write(b[:n]); err != nil || werr != nil {
			return
		}
	}
}

// slowDisk makes every sync wait.
type slowDisk struct {
	disk.FS
	delay *atomic.Int64
}

type slowFile struct {
	disk.File
	delay *atomic.Int64
}

func (d slowDisk) Create(name string) (disk.File, error) {
	f, err := d.FS.Create(name)
	return slowFile{f, d.delay}, err
}

func (d slowDisk) OpenWrite(name string) (disk.File, error) {
	f, err := d.FS.OpenWrite(name)
	return slowFile{f, d.delay}, err
}

func (f slowFile) Sync() error {
	time.Sleep(time.Duration(f.delay.Load()))
	return f.File.Sync()
}

// The hint of a dead leader must not cost a good leader its place.
func TestNoNeedlessElection(t *testing.T) {
	proxies, delays := map[uint64]*proxy{}, map[uint64]*atomic.Int64{}
	disks := simDisks(3)
	c := newTestClusterWith(t, 3, lsm.Options{}, disks, func(c *testCluster) {
		for id, addr := range c.peerAddr {
			proxies[id], delays[id] = newProxy(t, addr), &atomic.Int64{}
			c.peers[id] = "http://" + proxies[id].addr
		}
		c.change = func(cfg *Config) {
			slowTicks(cfg)
			cfg.fs = slowDisk{disks[cfg.ID], delays[cfg.ID]}
		}
	})
	lead := c.waitLeader()
	putN(t, c, lead, "a", 5)
	time.Sleep(3 * slowTick)
	before := c.node(lead).Status()

	ctx, cancel := context.WithCancel(ctxT(t, time.Minute))
	var writes atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ctx.Err() == nil; i++ {
			if err := c.client(lead).Put(ctx, fmt.Sprint("w", i%50), "x"); err == nil {
				writes.Add(1)
			}
		}
	}()
	step := func(name string, disturb func()) {
		was := writes.Load()
		disturb()
		for id := range proxies {
			if st := c.node(id).Status(); st.Leader != lead || st.Term != before.Term {
				t.Fatalf("%s: member %d follows %d in term %d, want %d in %d", name, id, st.Leader, st.Term, lead, before.Term)
			}
		}
		t.Logf("%s: %d writes", name, writes.Load()-was)
	}
	step("the port of the leader is closed for 100 ms, 10 times", func() {
		for range 10 {
			proxies[lead].down()
			time.Sleep(2 * slowTick)
			proxies[lead].up(t)
			time.Sleep(4 * slowTick)
		}
	})
	other := lead%3 + 1
	step("a follower has no stream from or to the others for 100 ms, 10 times", func() {
		for range 10 {
			proxies[lead].down()
			proxies[other].down()
			time.Sleep(2 * slowTick)
			proxies[lead].up(t)
			proxies[other].up(t)
			time.Sleep(4 * slowTick)
		}
	})
	step("5 percent of the packets are lost", func() {
		for _, p := range proxies {
			p.stall.Store(5)
		}
		time.Sleep(5 * time.Second)
		for _, p := range proxies {
			p.stall.Store(0)
		}
	})
	step("each sync of the leader takes 1.5 election timeouts", func() {
		delays[lead].Store(int64(slowTimeout * 3 / 2))
		time.Sleep(4 * time.Second)
		delays[lead].Store(0)
	})
	step("each sync of all members takes 1.5 election timeouts", func() {
		for _, d := range delays {
			d.Store(int64(slowTimeout * 3 / 2))
		}
		time.Sleep(4 * time.Second)
		for _, d := range delays {
			d.Store(0)
		}
	})
	cancel()
	<-done
}

// A slow sync of the log is worth a line, and a normal one is not.
func TestSlowSyncIsLogged(t *testing.T) {
	var delay atomic.Int64
	out := &lockedBuffer{}
	c := newTestClusterWith(t, 1, lsm.Options{}, simDisks(1), func(c *testCluster) {
		c.change = func(cfg *Config) {
			cfg.fs = slowDisk{cfg.fs, &delay}
			cfg.Logger = log.New(out, "", 0)
		}
	})
	putN(t, c, c.waitLeader(), "a", 5)
	if s := out.String(); strings.Contains(s, "one sync") {
		t.Errorf("normal syncs are in the log:\n%s", s)
	}
	delay.Store(int64(slowSync) + int64(50*time.Millisecond))
	putN(t, c, 1, "b", 1)
	for end := time.Now().Add(10 * time.Second); !strings.Contains(out.String(), "node 1: one sync of the log took 5"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no line about the slow sync:\n%s", out)
		}
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
