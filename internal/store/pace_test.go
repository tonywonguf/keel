package store

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/tonywonguf/keel/internal/lsm"
)

// More writes come than the disks can merge. The writes must become slower and
// must not stop. This is a model of the benchmark with 4 GB of data on a disk
// with 225 MB/s for three members, 1000 times smaller, with a tick of 100 ms:
// clients want 10 MB/s, the disk writes 75 MB/s for one member, and the merges
// write each key up to 20 times. All decisions come from the real code.
func TestWritesSlowDownAndDoNotStop(t *testing.T) {
	const (
		wanted    = 8 // writes that wait at the start of a tick
		longPause = 10
	)
	for _, tc := range []struct {
		name  string
		disks []int   // bytes that each one writes in a tick, the leader first
		ticks int     // 10 for each second
		least float64 // writes in a tick
	}{
		{"one disk", []int{7500}, 30_000, 7},
		{"fast leader", []int{75_000, 7500, 7500}, 20_000, 7},
		{"one slow follower", []int{75_000, 75_000, 2000}, 5000, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGroup(t, len(tc.disks), lsm.Options{MemtableSize: 64_000, TableSize: 16_000})
			lead := g.leader()
			lead.cfg.RequestTimeout = 1 << 40
			disks := map[uint64]int{}
			g.slow = map[uint64]bool{}
			for i, rate := range tc.disks {
				id := (lead.id-1+uint64(i))%uint64(len(tc.disks)) + 1
				disks[id], g.slow[id] = rate, true
			}
			type job struct {
				*lsm.Job
				left int64
			}
			running := map[uint64][]job{}
			rnd := rand.New(rand.NewPCG(1, 1))
			open, done, last, pause := 0, 0, 0, 0
			for tick := range tc.ticks {
				for ; open < wanted; open++ {
					c := command{op: opPut, key: fmt.Sprintf("k%05d", rnd.IntN(33_000)), value: make([]byte, 100)}
					lead.do(&request{op: opPut, data: c.encode(), done: func(r result) {
						if r.err != nil {
							t.Fatal(r.err)
						}
						open, done, last = open-1, done+1, tick
					}})
				}
				g.tick(1)
				for id, m := range g.ms {
					for _, j := range g.jobs[id] {
						if err := j.Run(); err != nil {
							t.Fatal(err)
						}
						running[id] = append(running[id], job{j, j.Written()})
					}
					g.jobs[id] = nil
					// The jobs of a member share its disk.
					share := int64(disks[id] / max(1, len(running[id])))
					var rest []job
					for _, j := range running[id] {
						if j.left -= share; j.left > 0 {
							rest = append(rest, j)
						} else {
							m.jobDone(j.Job, nil)
						}
					}
					running[id] = rest
				}
				g.run()
				pause = max(pause, tick-last)
			}
			rate := float64(done) / float64(tc.ticks)
			t.Logf("%.1f writes in a tick, longest pause %d ticks", rate, pause)
			for id, m := range g.ms {
				t.Logf("member %d: debt %.1f, %d tables", id, m.tree.Debt(), len(m.man.Tables))
			}
			if pause > longPause || rate < tc.least {
				t.Errorf("want at least %.0f writes in a tick and a pause of %d or less", tc.least, longPause)
			}
		})
	}
}

// Up to a debt of 8 there is no limit, and each table more halves the pace.
func TestPaceHalvesWithEachTable(t *testing.T) {
	g := newGroup(t, 1, lsm.Options{MemtableSize: 2000})
	g.slow = map[uint64]bool{1: true}
	m := g.leader()
	want := map[float64]int{7: math.MaxInt, 8: math.MaxInt, 9: 101, 10: 51, 11: 26, 12: 13}
	for m.debt < 12 {
		for len(g.jobs[1]) == 0 || !g.jobs[1][len(g.jobs[1])-1].Flush() {
			if m.budget = 1 << 20; !g.write(m, "k").ok {
				t.Fatal("the write did not end")
			}
		}
		j := g.jobs[1][len(g.jobs[1])-1]
		g.jobs[1] = nil // merges never end here
		m.jobDone(j, j.Run())
		g.run()
		g.tick(1)
		if w, ok := want[m.debt]; ok && m.budget != w {
			t.Errorf("debt %v: budget %d, want %d", m.debt, m.budget, w)
		}
	}
	m.budget = -500
	g.tick(1)
	if m.budget != -500+13 {
		t.Errorf("budget %d after a write that was too large, want %d", m.budget, -500+13)
	}
}
