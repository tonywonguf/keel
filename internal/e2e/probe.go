package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/tonywonguf/keel/internal/store"
)

// ProbeEvent is one probe write. Times count from the shared start time.
type ProbeEvent struct {
	Seq  uint64        `json:"seq"`
	Call time.Duration `json:"call_ns"`
	Ret  time.Duration `json:"ret_ns"`
	OK   bool          `json:"ok"`
}

// Putter writes one key. store.Client implements it.
type Putter interface {
	Put(ctx context.Context, key, value string) error
}

// Prober starts one write every Interval to a new key "<Prefix><seq>", each
// in its own goroutine, so a slow or stuck request does not delay the next
// probe. At most MaxInFlight probes run at once; a tick with no free slot is
// skipped. The acknowledged keys must all be readable later.
type Prober struct {
	Client      Putter
	Prefix      string
	Interval    time.Duration
	Timeout     time.Duration
	MaxInFlight int
	Start       time.Time

	mu      sync.Mutex
	events  []ProbeEvent
	seq     uint64
	skipped int
	wg      sync.WaitGroup
}

// Run sends probes until ctx ends, then waits for the probes in flight.
func (p *Prober) Run(ctx context.Context) {
	sem := make(chan struct{}, max(p.MaxInFlight, 1))
	t := time.NewTicker(p.Interval)
	defer t.Stop()
	defer p.wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		select {
		case sem <- struct{}{}:
		default:
			p.mu.Lock()
			p.skipped++
			p.mu.Unlock()
			continue
		}
		p.mu.Lock()
		p.seq++
		seq := p.seq
		p.mu.Unlock()
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			defer func() { <-sem }()
			p.one(seq)
		}()
	}
}

func (p *Prober) one(seq uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), p.Timeout)
	defer cancel()
	call := time.Since(p.Start)
	err := p.Client.Put(ctx, p.Key(seq), p.Value(seq))
	ret := time.Since(p.Start)
	p.mu.Lock()
	p.events = append(p.events, ProbeEvent{Seq: seq, Call: call, Ret: ret, OK: err == nil})
	p.mu.Unlock()
}

// Key is the key of probe seq.
func (p *Prober) Key(seq uint64) string { return fmt.Sprintf("%s%d", p.Prefix, seq) }

// Value is the value of probe seq.
func (p *Prober) Value(seq uint64) string { return fmt.Sprintf("v%d", seq) }

// Events returns a copy of the finished probes, sorted by call time.
func (p *Prober) Events() []ProbeEvent {
	p.mu.Lock()
	out := append([]ProbeEvent(nil), p.events...)
	p.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Call < out[j].Call })
	return out
}

// Skipped is the number of ticks with no free slot.
func (p *Prober) Skipped() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.skipped
}

// FirstAckAfter returns the earliest return time of an acknowledged probe
// that was called at or after t.
func FirstAckAfter(events []ProbeEvent, t time.Duration) (time.Duration, bool) {
	var best time.Duration
	found := false
	for _, e := range events {
		if !e.OK || e.Call < t {
			continue
		}
		if !found || e.Ret < best {
			best, found = e.Ret, true
		}
	}
	return best, found
}

// LongestGap returns the longest time between two consecutive
// acknowledgements (by return time) within [from, to].
func LongestGap(events []ProbeEvent, from, to time.Duration) time.Duration {
	var rets []time.Duration
	for _, e := range events {
		if e.OK && e.Ret >= from && e.Ret <= to {
			rets = append(rets, e.Ret)
		}
	}
	sort.Slice(rets, func(i, j int) bool { return rets[i] < rets[j] })
	var gap time.Duration
	for i := 1; i < len(rets); i++ {
		gap = max(gap, rets[i]-rets[i-1])
	}
	return gap
}

// Getter reads one key. store.Client implements it.
type Getter interface {
	Get(ctx context.Context, key string) (string, error)
}

// LostResult is the outcome of a check of acknowledged writes.
type LostResult struct {
	Checked int      `json:"checked"`
	Lost    []string `json:"lost,omitempty"`   // missing or wrong value
	Errors  []string `json:"errors,omitempty"` // could not read after retries
}

// CheckAcked reads back every acknowledged probe with a linearizable read
// and reports the ones that are missing or have the wrong value. Each read
// is tried up to tries times on a transport or server error.
func (p *Prober) CheckAcked(ctx context.Context, g Getter, workers, tries int) LostResult {
	var seqs []uint64
	for _, e := range p.Events() {
		if e.OK {
			seqs = append(seqs, e.Seq)
		}
	}
	res := LostResult{Checked: len(seqs)}
	var mu sync.Mutex
	work := make(chan uint64)
	var wg sync.WaitGroup
	for range max(workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := range work {
				key, want := p.Key(seq), p.Value(seq)
				var lastErr error
				done := false
				for range max(tries, 1) {
					rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					got, err := g.Get(rctx, key)
					cancel()
					if err == nil || errors.Is(err, store.ErrNotFound) {
						mu.Lock()
						if err != nil || got != want {
							res.Lost = append(res.Lost, key)
						}
						mu.Unlock()
						done = true
						break
					}
					lastErr = err
					time.Sleep(100 * time.Millisecond)
				}
				if !done {
					mu.Lock()
					res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", key, lastErr))
					mu.Unlock()
				}
			}
		}()
	}
	for _, s := range seqs {
		work <- s
	}
	close(work)
	wg.Wait()
	sort.Strings(res.Lost)
	return res
}

// NewKVClient returns a client for base URL with no keep-alive connections,
// so that each request through a Service picks a backend pod again.
func NewKVClient(base string, timeout time.Duration) *store.Client {
	return &store.Client{BaseURL: base, HTTP: &http.Client{
		Timeout:   timeout,
		Transport: &http.Transport{DisableKeepAlives: true},
	}}
}
