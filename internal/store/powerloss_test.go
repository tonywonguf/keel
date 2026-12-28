package store

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/tonywonguf/keel/internal/disk"
)

// powerLossRun writes from several clients, cuts the power of all members at
// the same moment, starts them again with what their disks kept, and returns
// how many acknowledged writes are gone. No member has its page cache any
// more, so only the syncs protect the data.
func powerLossRun(t *testing.T, rounds int, lie bool) (acked, lost int, damaged error) {
	t.Helper()
	disks := map[uint64]*disk.Sim{}
	for id := uint64(1); id <= 3; id++ {
		disks[id] = disk.NewSim()
		disks[id].LieAboutSync = lie
	}
	c := newTestClusterOn(t, 3, tiny, disks)
	c.waitLeader()
	want := map[string]string{}  // the last acknowledged value
	maybe := map[string]string{} // a later value with an unknown outcome
	rnd := rand.New(rand.NewPCG(7, 7))
	for round := range rounds {
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		var mu sync.Mutex
		for w := range 6 {
			wg.Go(func() {
				for i := 0; ctx.Err() == nil; i++ {
					k, v := fmt.Sprintf("w%d-%d", w, i%20), fmt.Sprintf("round%d-%d", round, i)
					err := c.client(uint64(w%3+1)).Put(ctx, k, v)
					mu.Lock()
					if err == nil {
						want[k] = v
						delete(maybe, k)
						acked++
					} else {
						maybe[k] = v
					}
					mu.Unlock()
					if err != nil {
						return // the next value of this key must not overtake this one
					}
				}
			})
		}
		time.Sleep(time.Duration(50+rnd.IntN(200)) * time.Millisecond)
		for _, d := range disks {
			d.PowerOff()
		}
		cancel()
		wg.Wait()
		c.stopAllAfterPowerLoss()
		for id := range disks {
			disks[id] = disks[id].PowerLoss(rnd)
			disks[id].LieAboutSync = lie
		}
		for id := uint64(1); id <= 3; id++ {
			n, err := Start(c.config(id, false))
			if err != nil {
				return acked, lost, err
			}
			c.nodes[id] = n
		}
		lead := c.waitLeader()
		for k, v := range want {
			got, err := c.client(lead).Get(ctxT(t, 10*time.Second), k)
			if err != nil && !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if got == v || got != "" && got == maybe[k] {
				want[k] = got
				continue
			}
			lost++
			delete(want, k)
		}
		clear(maybe)
	}
	return acked, lost, nil
}

// stopAllAfterPowerLoss stops all members. Their logs cannot close cleanly.
func (c *testCluster) stopAllAfterPowerLoss() {
	for _, id := range c.live() {
		c.mu.Lock()
		n := c.nodes[id]
		delete(c.nodes, id)
		c.mu.Unlock()
		_ = n.Stop()
	}
}

func TestPowerLossOfAllMembersLosesNothing(t *testing.T) {
	acked, lost, err := powerLossRun(t, 15, false)
	if err != nil {
		t.Fatalf("a member does not start after a power loss: %v", err)
	}
	if lost > 0 {
		t.Errorf("%d acknowledged writes are gone", lost)
	}
	if acked < 1000 {
		t.Errorf("only %d acknowledged writes: the test shows little", acked)
	}
	t.Logf("%d acknowledged writes, 15 power losses of all 3 members", acked)
}

// The same test must see the loss when the syncs do nothing.
func TestPowerLossTestSeesMissingSyncs(t *testing.T) {
	acked, lost, err := powerLossRun(t, 3, true)
	if lost == 0 && err == nil {
		t.Errorf("no sync worked and the test saw no loss of %d acknowledged writes", acked)
	}
	t.Logf("%d acknowledged writes, %d gone, start error: %v", acked, lost, err)
}
