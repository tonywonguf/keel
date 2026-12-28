// Command failover-bench measures leader failover time of keel-kv on
// loopback. It runs a cluster in this process, kills the leader many times,
// and for each kill measures the time from the kill to the first write that
// succeeds afterwards (acknowledged by the new leader's quorum).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/tonywonguf/keel/internal/store"
)

type options struct {
	nodes         int
	kills         int
	tick          time.Duration
	electionTicks int
	attemptEvery  time.Duration
	dataDir       string
	raftLog       *log.Logger // raft messages of all nodes; nil discards them

	// afterWarmUp runs between the warm-up write and the leader check, so
	// that a test can move the leadership there.
	afterWarmUp func(c *cluster, lead uint64)
}

type sample struct {
	failover time.Duration // kill -> first successful write
	election time.Duration // kill -> a survivor reports a new leader

	oldLeader, newLeader uint64
	oldTerm, newTerm     uint64
}

// terms is how many raft terms the failover used. One means that the first
// election won. More means that an earlier term ended without a leader.
func (s sample) terms() uint64 { return s.newTerm - s.oldTerm }

type cluster struct {
	opts       options
	peers      map[uint64]string
	clientAddr map[uint64]string
	peerAddr   map[uint64]string
	nodes      map[uint64]*store.Node
	hc         *http.Client
}

func (c *cluster) start(id uint64, pl, cl net.Listener) error {
	cfg := store.Config{
		ID: id, Peers: c.peers, DataDir: filepath.Join(c.opts.dataDir, fmt.Sprintf("n%d", id)),
		ClientAddr: c.clientAddr[id], PeerAddr: c.peerAddr[id],
		ClientListener: cl, PeerListener: pl,
		TickInterval: c.opts.tick, ElectionTick: c.opts.electionTicks,
		RequestTimeout: 3 * time.Second,
		Logger:         c.opts.raftLog,
	}
	var err error
	for range 100 {
		var n *store.Node
		if n, err = store.Start(cfg); err == nil {
			c.nodes[id] = n
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return err
}

func newCluster(o options) (*cluster, error) {
	c := &cluster{
		opts: o, peers: map[uint64]string{}, clientAddr: map[uint64]string{},
		peerAddr: map[uint64]string{}, nodes: map[uint64]*store.Node{},
		hc: &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}},
	}
	pls, cls := map[uint64]net.Listener{}, map[uint64]net.Listener{}
	for i := 1; i <= o.nodes; i++ {
		id := uint64(i)
		pl, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		cl, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		pls[id], cls[id] = pl, cl
		c.peerAddr[id], c.clientAddr[id] = pl.Addr().String(), cl.Addr().String()
		c.peers[id] = "http://" + c.peerAddr[id]
	}
	for id := range pls {
		if err := c.start(id, pls[id], cls[id]); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *cluster) client(id uint64) *store.Client {
	return &store.Client{BaseURL: "http://" + c.clientAddr[id], HTTP: c.hc}
}

// stableLeader waits until all live nodes agree on a leader and are ready.
func (c *cluster) stableLeader(timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var lead uint64
		ok := true
		for _, n := range c.nodes {
			st := n.Status()
			if st.Leader == 0 || (lead != 0 && st.Leader != lead) || !n.Ready() {
				ok = false
				break
			}
			lead = st.Leader
		}
		if ok && c.nodes[lead] != nil {
			return lead, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, errors.New("no stable leader")
}

// leaderToKill returns the leader and its term, after the cluster took a write.
// Leadership can move on its own while the write runs, and killing a follower
// is not a failover, so it looks again until the leader still leads.
func (c *cluster) leaderToKill(round int) (lead, term uint64, err error) {
	for range 5 {
		if lead, err = c.stableLeader(30 * time.Second); err != nil {
			return 0, 0, err
		}
		if err := c.client(lead).Put(context.Background(), "warm", fmt.Sprint(round)); err != nil {
			return 0, 0, fmt.Errorf("warm-up write: %w", err)
		}
		if c.opts.afterWarmUp != nil {
			c.opts.afterWarmUp(c, lead)
		}
		if st := c.nodes[lead].Status(); st.Leader == lead {
			return lead, st.Term, nil
		}
	}
	return 0, 0, errors.New("the leader moved before each of 5 kills")
}

// killOnce kills the leader and measures the failover.
func (c *cluster) killOnce(round int) (sample, error) {
	lead, oldTerm, err := c.leaderToKill(round)
	if err != nil {
		return sample{}, err
	}
	var survivors []uint64
	for id := range c.nodes {
		if id != lead {
			survivors = append(survivors, id)
		}
	}
	slices.Sort(survivors)

	victim := c.nodes[lead]
	delete(c.nodes, lead)
	t0 := time.Now()
	_ = victim.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var (
		once     sync.Once
		done     = make(chan time.Duration, 1)
		elected  = make(chan time.Duration, 1)
		wg       sync.WaitGroup
		attempts int
	)
	// Watch for a new leader on the survivors.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			for _, id := range survivors {
				if l := c.nodes[id].Status().Leader; l != 0 && l != lead {
					elected <- time.Since(t0)
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	// Start a write every attemptEvery, round robin over the survivors, until
	// one succeeds. Each write has its own timeout.
	tick := time.NewTicker(c.opts.attemptEvery)
	defer tick.Stop()
loop:
	for {
		id := survivors[attempts%len(survivors)]
		attempts++
		wg.Add(1)
		go func(id uint64, n int) {
			defer wg.Done()
			err := c.client(id).Put(ctx, fmt.Sprintf("r%d", round), fmt.Sprint(n))
			if err == nil {
				d := time.Since(t0)
				once.Do(func() { done <- d })
			}
		}(id, attempts)
		select {
		case d := <-done:
			cancel()
			wg.Wait()
			var e time.Duration
			select {
			case e = <-elected:
			default:
				e = d
			}
			s := sample{failover: d, election: e, oldLeader: lead, oldTerm: oldTerm}
			if s.newLeader, s.newTerm, err = c.newLeader(survivors, 30*time.Second); err != nil {
				return sample{}, err
			}
			if err := c.restart(lead); err != nil {
				return sample{}, err
			}
			return s, nil
		case <-tick.C:
		case <-ctx.Done():
			break loop
		}
	}
	wg.Wait()
	return sample{}, errors.New("no successful write within 30s")
}

// newLeader returns the leader among the survivors and its term. The leader of
// an acknowledged write can step down right after it, so this waits.
func (c *cluster) newLeader(survivors []uint64, timeout time.Duration) (id, term uint64, err error) {
	deadline := time.Now().Add(timeout)
	for {
		for _, id := range survivors {
			if st := c.nodes[id].Status(); st.Leader == id {
				return id, st.Term, nil
			}
		}
		if time.Now().After(deadline) {
			return 0, 0, errors.New("no leader after an acknowledged write")
		}
		time.Sleep(time.Millisecond)
	}
}

func (c *cluster) restart(id uint64) error {
	if err := c.start(id, nil, nil); err != nil {
		return fmt.Errorf("restart %d: %w", id, err)
	}
	return nil
}

func (c *cluster) stop() {
	for _, n := range c.nodes {
		_ = n.Stop()
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	// Nearest-rank method.
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	rank = max(rank, 1)
	return sorted[rank-1]
}

type summary struct {
	n                            int
	min, p50, p90, p99, max, avg time.Duration
}

func summarize(ds []time.Duration) summary {
	s := slices.Clone(ds)
	slices.Sort(s)
	var total time.Duration
	for _, d := range s {
		total += d
	}
	out := summary{n: len(s)}
	if len(s) > 0 {
		out.min, out.max, out.avg = s[0], s[len(s)-1], total/time.Duration(len(s))
		out.p50, out.p90, out.p99 = percentile(s, 50), percentile(s, 90), percentile(s, 99)
	}
	return out
}

func (s summary) String() string {
	r := func(d time.Duration) string { return d.Round(100 * time.Microsecond).String() }
	return fmt.Sprintf("n=%d min=%s p50=%s p90=%s p99=%s max=%s mean=%s",
		s.n, r(s.min), r(s.p50), r(s.p90), r(s.p99), r(s.max), r(s.avg))
}

// report writes the summary lines. It splits the failover times by the number
// of terms, because each extra term adds about one election timeout.
func report(w io.Writer, samples []sample) {
	var f, e, one, more []time.Duration
	for _, s := range samples {
		f = append(f, s.failover)
		e = append(e, s.election)
		if s.terms() > 1 {
			more = append(more, s.failover)
		} else {
			one = append(one, s.failover)
		}
	}
	fmt.Fprintf(w, "failover (kill -> first acknowledged write): %s\n", summarize(f))
	fmt.Fprintf(w, "election (kill -> survivor sees new leader): %s\n", summarize(e))
	fmt.Fprintf(w, "failover with one term:                      %s\n", summarize(one))
	fmt.Fprintf(w, "failover with more than one term:            %s\n", summarize(more))
}

func run(o options, w io.Writer) ([]sample, error) {
	c, err := newCluster(o)
	if err != nil {
		return nil, err
	}
	defer c.stop()
	var samples []sample
	for i := range o.kills {
		s, err := c.killOnce(i)
		if err != nil {
			return samples, fmt.Errorf("kill %d: %w", i+1, err)
		}
		samples = append(samples, s)
		fmt.Fprintf(w, "kill %3d: failover %8s  election %8s  leader %d->%d  term %d->%d\n", i+1,
			s.failover.Round(100*time.Microsecond), s.election.Round(100*time.Microsecond),
			s.oldLeader, s.newLeader, s.oldTerm, s.newTerm)
	}
	return samples, nil
}

func main() {
	var o options
	flag.IntVar(&o.nodes, "nodes", 3, "cluster size")
	flag.IntVar(&o.kills, "kills", 50, "number of leader kills")
	flag.DurationVar(&o.tick, "tick", 100*time.Millisecond, "raft tick (same default as keel-kv)")
	flag.IntVar(&o.electionTicks, "election-ticks", 10, "election timeout in ticks (same default as keel-kv)")
	flag.DurationVar(&o.attemptEvery, "attempt-every", 5*time.Millisecond, "start a new write attempt this often after the kill")
	raftLog := flag.String("raft-log", "", "write the raft messages of all nodes to this file")
	flag.Parse()
	if *raftLog != "" {
		f, err := os.Create(*raftLog)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer f.Close()
		o.raftLog = log.New(f, "", log.Lmicroseconds)
	}
	dir, err := os.MkdirTemp("", "failover-bench-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer os.RemoveAll(dir)
	o.dataDir = dir

	fmt.Printf("failover-bench: nodes=%d kills=%d tick=%s election-ticks=%d (election timeout %s..%s) attempt-every=%s\n",
		o.nodes, o.kills, o.tick, o.electionTicks, o.tick*time.Duration(o.electionTicks),
		2*o.tick*time.Duration(o.electionTicks), o.attemptEvery)
	samples, err := run(o, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	report(os.Stdout, samples)
}
