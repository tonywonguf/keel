package main

import (
	"bytes"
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

// TestRunFewKills runs the bench end to end with fast ticks and 3 kills.
func TestRunFewKills(t *testing.T) {
	var out bytes.Buffer
	samples, err := run(options{nodes: 3, kills: 3, tick: 10 * time.Millisecond, electionTicks: 10,
		attemptEvery: 5 * time.Millisecond, dataDir: t.TempDir()}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if len(samples) != 3 {
		t.Fatalf("samples = %d", len(samples))
	}
	for _, s := range samples {
		// Failover cannot be faster than one election timeout (with check
		// quorum and pre-vote, followers wait for it) and must not be huge.
		if s.failover < 100*time.Millisecond || s.failover > 10*time.Second {
			t.Errorf("failover = %v", s.failover)
		}
		if s.election > s.failover+50*time.Millisecond {
			t.Errorf("election %v after failover %v", s.election, s.failover)
		}
	}
	if strings.Count(out.String(), "kill ") != 3 {
		t.Errorf("output:\n%s", out.String())
	}
}
