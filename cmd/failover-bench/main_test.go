package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	ds := []time.Duration{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	tests := []struct {
		p    float64
		want time.Duration
	}{{50, 5}, {90, 9}, {99, 10}, {100, 10}, {1, 1}, {0, 1}}
	for _, tc := range tests {
		if got := percentile(ds, tc.p); got != tc.want {
			t.Errorf("p%v = %v, want %v", tc.p, got, tc.want)
		}
	}
	if percentile(nil, 50) != 0 {
		t.Error("empty")
	}
	s := summarize([]time.Duration{3, 1, 2})
	if s.n != 3 || s.min != 1 || s.max != 3 || s.p50 != 2 || s.avg != 2 {
		t.Errorf("summary = %+v", s)
	}
	if !strings.Contains(s.String(), "n=3") {
		t.Errorf("string = %s", s)
	}
	if summarize(nil).n != 0 {
		t.Error("empty summary")
	}
}

func TestTermsAndReport(t *testing.T) {
	ms := time.Millisecond
	samples := []sample{
		{failover: 100 * ms, election: 90 * ms, oldTerm: 4, newTerm: 5},
		{failover: 300 * ms, election: 290 * ms, oldTerm: 5, newTerm: 7},
	}
	if a, b := samples[0].terms(), samples[1].terms(); a != 1 || b != 2 {
		t.Errorf("terms = %d, %d", a, b)
	}
	var out bytes.Buffer
	report(&out, samples)
	for _, want := range []string{
		"first acknowledged write): n=2 min=100ms",
		"sees new leader): n=2 min=90ms",
		"with one term:                      n=1 min=100ms",
		"with more than one term:            n=1 min=300ms",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("no %q in:\n%s", want, out.String())
		}
	}
}

// TestMain lets TestCommand run the real command in a child process.
func TestMain(m *testing.M) {
	if os.Getenv("FAILOVER_BENCH_MAIN") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestCommand(t *testing.T) {
	raftLog := filepath.Join(t.TempDir(), "raft.log")
	cmd := exec.Command(os.Args[0], "-kills", "2", "-tick", "10ms", "-raft-log", raftLog)
	cmd.Env = append(os.Environ(), "FAILOVER_BENCH_MAIN=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{"kill   2: failover", "  term ", "failover with one term:"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("no %q in:\n%s", want, out)
		}
	}
	b, err := os.ReadFile(raftLog)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "became leader at term") {
		t.Errorf("raft log has no election:\n%.2000s", b)
	}
}

// The leadership can move after the warm-up write. The bench must then kill
// the new leader: killing the old one is not a failover.
func TestKillFollowsMovedLeader(t *testing.T) {
	var movedTo uint64
	move := func(c *cluster, lead uint64) {
		if movedTo != 0 {
			return
		}
		for id := range c.nodes {
			if id != lead {
				movedTo = id
				break
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.nodes[lead].TransferLeader(ctx, movedTo); err != nil {
			t.Errorf("transfer: %v", err)
		}
	}
	samples, err := run(options{nodes: 3, kills: 1, tick: 20 * time.Millisecond, electionTicks: 10,
		attemptEvery: 5 * time.Millisecond, dataDir: t.TempDir(), afterWarmUp: move}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if got := samples[0].oldLeader; got != movedTo {
		t.Errorf("killed node %d, but node %d was the leader", got, movedTo)
	}
}

func TestNewLeaderWaitsForTheTimeout(t *testing.T) {
	const timeout = 30 * time.Millisecond
	start := time.Now()
	if _, _, err := (&cluster{}).newLeader(nil, timeout); err == nil {
		t.Fatal("found a leader among no survivors")
	}
	if d := time.Since(start); d < timeout {
		t.Errorf("gave up after %v, want %v", d, timeout)
	}
}

// TestRunFewKills runs the bench end to end with fast ticks and 3 kills.
func TestRunFewKills(t *testing.T) {
	const tick, electionTicks = 10 * time.Millisecond, 10
	var out, raftLog bytes.Buffer
	samples, err := run(options{nodes: 3, kills: 3, tick: tick, electionTicks: electionTicks,
		attemptEvery: 5 * time.Millisecond, dataDir: t.TempDir(),
		raftLog: log.New(&raftLog, "", log.Lmicroseconds)}, &out)
	// run has stopped every node, so nothing writes to the buffers now.
	defer func() {
		if t.Failed() {
			t.Logf("output:\n%s\nraft log:\n%s", out.String(), raftLog.String())
		}
	}()
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 3 {
		t.Fatalf("samples = %d", len(samples))
	}
	// A follower starts its election timer at the last heartbeat, not at the
	// kill, and counts whole ticks. The heartbeat can be one tick old at the
	// kill and the first tick after it can come at once, so the failover can
	// be up to two ticks shorter than the election timeout.
	const floor = (electionTicks - 2) * tick
	for _, s := range samples {
		if s.failover < floor || s.failover > 10*time.Second {
			t.Errorf("failover = %v, want %v to 10s", s.failover, floor)
		}
		if s.election > s.failover+50*time.Millisecond {
			t.Errorf("election %v after failover %v", s.election, s.failover)
		}
		if s.oldLeader == s.newLeader || s.newLeader == 0 || s.newTerm <= s.oldTerm {
			t.Errorf("no election: leader %d->%d term %d->%d", s.oldLeader, s.newLeader, s.oldTerm, s.newTerm)
		}
		// The recorded leaders are the ones that raft itself elected.
		for _, l := range [][2]uint64{{s.oldLeader, s.oldTerm}, {s.newLeader, s.newTerm}} {
			want := fmt.Sprintf("%x became leader at term %d\n", l[0], l[1])
			if !strings.Contains(raftLog.String(), want) {
				t.Errorf("raft log has no %q", want)
			}
		}
		line := fmt.Sprintf("leader %d->%d  term %d->%d\n", s.oldLeader, s.newLeader, s.oldTerm, s.newTerm)
		if !strings.Contains(out.String(), line) {
			t.Errorf("no %q in the output", line)
		}
	}
	if strings.Count(out.String(), "kill ") != 3 {
		t.Errorf("output:\n%s", out.String())
	}
}
