package e2e

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"syscall"
	"time"

	"github.com/tonywonguf/keel/internal/history"
	"github.com/tonywonguf/keel/internal/store"
)

// KV is the client API that the workload uses. store.Client implements it.
type KV interface {
	Get(ctx context.Context, key string) (string, error)
	Put(ctx context.Context, key, value string) error
	CAS(ctx context.Context, key, old, newV string) (bool, string, error)
}

// Workload runs Clients concurrent clients. Each does get (40 percent), put
// (30 percent) or cas (30 percent) on one of Keys keys and records the result
// in Rec. A client waits Pause between operations.
type Workload struct {
	Client  KV
	Rec     *history.Recorder
	Clients int
	Keys    int
	Prefix  string
	Timeout time.Duration
	Pause   time.Duration
	Seed    uint64

	mu       sync.Mutex
	notSent  int
	notApply int
	failRead int
}

// Run runs the clients until ctx ends.
func (w *Workload) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for ci := range w.Clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.client(ctx, ci)
		}()
	}
	wg.Wait()
}

func (w *Workload) client(ctx context.Context, ci int) {
	r := rand.New(rand.NewPCG(w.Seed, uint64(ci)))
	seq := 0
	// last is the value that this client last saw or wrote per key. A cas
	// uses it as the old value, so that many cas operations succeed.
	last := map[string]string{}
	for ctx.Err() == nil {
		key := fmt.Sprintf("%s%d", w.Prefix, r.IntN(max(w.Keys, 1)))
		seq++
		val := fmt.Sprintf("c%d-%d", ci, seq)
		in := history.Input{Key: key, ClientID: ci}
		var out history.Output
		var err error
		rctx, cancel := context.WithTimeout(context.Background(), w.Timeout)
		call := w.Rec.Now()
		switch p := r.IntN(10); {
		case p < 4:
			in.Op = "get"
			out.Value, err = w.Client.Get(rctx, key)
			if errors.Is(err, store.ErrNotFound) {
				out.Value, err = "", nil
			}
			if err == nil {
				last[key] = out.Value
			}
		case p < 7:
			in.Op, in.Value = "put", val
			err = w.Client.Put(rctx, key, val)
			if err == nil {
				last[key] = val
			}
		default:
			in.Op, in.Value, in.Old = "cas", val, last[key]
			out.OK, out.Value, err = w.Client.CAS(rctx, key, in.Old, val)
			if err == nil {
				last[key] = out.Value
			}
		}
		ret := w.Rec.Now()
		cancel()
		switch Classify(in.Op, err) {
		case OutcomeOK:
			w.Rec.Ok(in, out, call, ret)
		case OutcomeUnknown:
			w.Rec.Unknown(in, call)
		case OutcomeNotSent:
			w.count(&w.notSent)
		case OutcomeNotApplied:
			w.count(&w.notApply)
		case OutcomeFailedRead:
			w.count(&w.failRead)
		}
		if err != nil {
			sleepCtx(ctx, 10*time.Millisecond)
		} else if w.Pause > 0 {
			sleepCtx(ctx, w.Pause)
		}
	}
}

func (w *Workload) count(n *int) {
	w.mu.Lock()
	*n++
	w.mu.Unlock()
}

// Dropped returns the numbers of writes that were not sent, writes the
// server said it did not apply, and failed reads. None of these enter the
// history.
func (w *Workload) Dropped() (notSent, notApplied, failedReads int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.notSent, w.notApply, w.failRead
}

// Outcome is how an operation enters the history.
type Outcome int

// Outcomes of Classify.
const (
	OutcomeOK         Outcome = iota // known result
	OutcomeUnknown                   // a write that may or may not take effect
	OutcomeNotSent                   // the request never reached a server
	OutcomeNotApplied                // the server said the write did not happen
	OutcomeFailedRead                // a read with no answer has no effect
)

// Classify maps the error of an operation to its outcome.
func Classify(op string, err error) Outcome {
	var se *store.StatusError
	switch {
	case err == nil:
		return OutcomeOK
	case op == "get":
		return OutcomeFailedRead
	case errors.Is(err, syscall.ECONNREFUSED):
		return OutcomeNotSent
	case errors.As(err, &se) && se.NotApplied():
		return OutcomeNotApplied
	default:
		return OutcomeUnknown
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
