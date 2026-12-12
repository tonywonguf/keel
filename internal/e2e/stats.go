// Package e2e holds the parts of the in-cluster end-to-end driver
// (cmd/keel-e2e): write probes, a client workload with a recorded history,
// cluster observation, and the statistics of the results.
package e2e

import (
	"slices"
	"time"
)

// Summary holds percentiles of a set of durations, in milliseconds.
type Summary struct {
	N     int     `json:"n"`
	MinMS float64 `json:"min_ms"`
	P50MS float64 `json:"p50_ms"`
	P90MS float64 `json:"p90_ms"`
	P99MS float64 `json:"p99_ms"`
	MaxMS float64 `json:"max_ms"`
}

// Percentile returns the nearest-rank percentile p (0 < p <= 100) of sorted
// values. It returns 0 for an empty slice.
func Percentile(sorted []time.Duration, p float64) time.Duration {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	// Nearest rank: the smallest value with at least p percent of values at
	// or below it. rank = ceil(p/100 * n), 1-based.
	rank := int(p / 100 * float64(n))
	if float64(rank) < p/100*float64(n) {
		rank++
	}
	rank = max(rank, 1)
	rank = min(rank, n)
	return sorted[rank-1]
}

// Summarize computes the summary of ds. It does not change ds.
func Summarize(ds []time.Duration) Summary {
	s := slices.Clone(ds)
	slices.Sort(s)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	if len(s) == 0 {
		return Summary{}
	}
	return Summary{
		N:     len(s),
		MinMS: ms(s[0]),
		P50MS: ms(Percentile(s, 50)),
		P90MS: ms(Percentile(s, 90)),
		P99MS: ms(Percentile(s, 99)),
		MaxMS: ms(s[len(s)-1]),
	}
}
