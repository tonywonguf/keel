package store

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/tonywonguf/keel/internal/history"
	"github.com/tonywonguf/keel/internal/lsm"
)

type historyRec struct {
	mu  sync.Mutex
	ops []porcupine.Operation
	unk []int // indexes of ops with unknown outcome
}

func (h *historyRec) add(op porcupine.Operation, unknown bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if unknown {
		h.unk = append(h.unk, len(h.ops))
	}
	h.ops = append(h.ops, op)
}

// notSent reports errors that prove the request never reached a server.
func notSent(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

// TestLinearizability runs concurrent clients doing put, get and cas on a
// few keys while the leader is killed and restarted several times, records
// the history, and checks it with porcupine.
func TestLinearizability(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	c := newTestCluster(t, 3, tiny)
	c.waitLeader()
	start := time.Now()
	now := func() int64 { return int64(time.Since(start)) }
	h := &historyRec{}
	keys := []string{"x", "y", "z"}
	const clients = 6
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var nOK, nUnknown, nDropped sync.Map
	count := func(m *sync.Map, op string) {
		v, _ := m.LoadOrStore(op, new(int64))
		atomic.AddInt64(v.(*int64), 1)
	}
	for ci := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(ci), 7))
			hc := &http.Client{Timeout: 2 * time.Second}
			seq := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				ids := []uint64{1, 2, 3}
				cl := &Client{BaseURL: "http://" + c.clientAddr[ids[r.IntN(3)]], HTTP: hc}
				key := keys[r.IntN(len(keys))]
				seq++
				val := fmt.Sprintf("c%d-%d", ci, seq)
				in := history.Input{Key: key, ClientID: ci}
				var out history.Output
				var err error
				call := now()
				switch p := r.IntN(10); {
				case p < 4:
					in.Op = "get"
					out.Value, err = cl.Get(context.Background(), key)
					if errors.Is(err, ErrNotFound) {
						out.Value, err = "", nil
					}
				case p < 7:
					in.Op, in.Value = "put", val
					err = cl.Put(context.Background(), key, val)
				default:
					in.Op, in.Value = "cas", val
					// Guess the current value from a recent read of this client.
					in.Old = fmt.Sprintf("c%d-%d", r.IntN(clients), r.IntN(seq+1))
					if r.IntN(3) == 0 {
						in.Old = ""
					}
					out.OK, out.Value, err = cl.CAS(context.Background(), key, in.Old, val)
				}
				ret := now()
				if err != nil {
					var se *StatusError
					switch {
					case in.Op == "get", notSent(err), errors.As(err, &se) && se.NotApplied():
						count(&nDropped, in.Op)
					default:
						out = history.Output{Unknown: true}
						h.add(porcupine.Operation{ClientId: ci, Input: in, Call: call, Output: out}, true)
						count(&nUnknown, in.Op)
					}
					time.Sleep(5 * time.Millisecond)
					continue
				}
				count(&nOK, in.Op)
				h.add(porcupine.Operation{ClientId: ci, Input: in, Call: call, Output: out, Return: ret}, false)
			}
		}()
	}

	const kills = 4
	for k := range kills {
		time.Sleep(700 * time.Millisecond)
		lead := c.waitLeader()
		c.kill(lead)
		time.Sleep(400 * time.Millisecond)
		c.restart(lead)
		t.Logf("kill %d: leader %d killed and restarted", k+1, lead)
	}
	time.Sleep(700 * time.Millisecond)
	// On a busy machine the fixed run can be too short to collect enough
	// operations. Keep the load running (with no more kills) until the
	// minimum is reached, or 30 s pass.
	okNow := func(op string) int64 {
		if v, ok := nOK.Load(op); ok {
			return atomic.LoadInt64(v.(*int64))
		}
		return 0
	}
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if okNow("put") >= 50 && okNow("get") >= 50 && okNow("cas") >= 10 {
			break
		}
	}
	close(stop)
	wg.Wait()

	h.mu.Lock()
	ops := h.ops
	end := now() + 1
	for _, i := range h.unk {
		ops[i].Return = end // may have taken effect at any time after the call
	}
	h.mu.Unlock()

	sum := func(m *sync.Map) map[string]int64 {
		out := map[string]int64{}
		m.Range(func(k, v any) bool { out[k.(string)] = atomic.LoadInt64(v.(*int64)); return true })
		return out
	}
	t.Logf("history: %d ops; ok %v; unknown %v; not applied/failed reads %v", len(ops), sum(&nOK), sum(&nUnknown), sum(&nDropped))
	okCount := sum(&nOK)
	if okCount["put"] < 50 || okCount["get"] < 50 || okCount["cas"] < 10 {
		t.Fatalf("too few successful ops: %v", okCount)
	}
	res, info := porcupine.CheckOperationsVerbose(history.Model, ops, 60*time.Second)
	if res != porcupine.Ok {
		path := filepath.Join(os.TempDir(), fmt.Sprintf("keel-lin-%d.html", time.Now().UnixNano()))
		_ = porcupine.VisualizePath(history.Model, info, path)
		t.Fatalf("history is not linearizable (result %v); visualization: %s", res, path)
	}
}

// The simulation has one goroutine, so it cannot find a fault between a reader
// and a writer. Here 64 clients work without a pause and without HTTP on
// simulated disks, which makes many reads run beside the write of the same key.
func TestLinearizabilityUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	c := newTestClusterOn(t, 3, lsm.Options{MemtableSize: 1 << 20}, simDisks(3))
	c.waitLeader()
	rec := history.NewRecorder()
	const clients, keys = 64, 128
	var wg sync.WaitGroup
	for ci := range clients {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(ci), 11))
			n := c.node(uint64(ci%3 + 1))
			for seq := 0; rec.Now() < int64(5*time.Second); seq++ {
				in := history.Input{Op: "get", Key: fmt.Sprint("k", r.IntN(keys)), ClientID: ci}
				var out history.Output
				var err error
				call := rec.Now()
				if r.IntN(2) == 0 {
					in.Op, in.Value = "put", fmt.Sprintf("c%d-%d", ci, seq)
					err = n.Put(in.Key, []byte(in.Value))
				} else {
					var v []byte
					if v, err = n.Get(in.Key); errors.Is(err, ErrNotFound) {
						err = nil
					}
					out.Value = string(v)
				}
				if err != nil {
					t.Errorf("%s: %v", in.Op, err)
					return
				}
				rec.Ok(in, out, call, rec.Now())
			}
		})
	}
	wg.Wait()
	ops := rec.Ops()
	res, _ := history.Check(ops, time.Minute)
	t.Logf("%d operations", len(ops))
	if res != porcupine.Ok {
		t.Fatalf("history is not linearizable: %v", res)
	}
}
