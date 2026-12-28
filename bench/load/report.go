package main

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// point identifies one row of the report.
type point struct {
	nodes   int
	op      string
	clients int
}

// report prints one Markdown table for each cluster size and operation. Each
// cell is the median over the runs; the range of the throughput follows it.
func report(w io.Writer, paths []string) error {
	results, err := readResults(paths)
	if err != nil {
		return err
	}
	var labels []string // in order of first use
	var points []point
	cells := map[point]map[string][]result{}
	var discarded int
	for _, r := range results {
		if r.Discard != "" {
			discarded++
			continue
		}
		p := point{r.Nodes, r.Op, r.Clients}
		if cells[p] == nil {
			cells[p] = map[string][]result{}
			points = append(points, p)
		}
		cells[p][r.Label] = append(cells[p][r.Label], r)
		if !slices.Contains(labels, r.Label) {
			labels = append(labels, r.Label)
		}
	}
	slices.SortFunc(points, func(a, b point) int {
		return cmp.Or(cmp.Compare(a.nodes, b.nodes), -cmp.Compare(a.op, b.op), cmp.Compare(a.clients, b.clients))
	})
	var last point
	for _, p := range points {
		if p.nodes != last.nodes || p.op != last.op {
			fmt.Fprintf(w, "\n%d members, %s: operations per second (lowest to highest run), p50 / p99 in ms\n\n", p.nodes, p.op)
			fmt.Fprintf(w, "| Clients | %s |\n|---:|%s\n", strings.Join(labels, " | "), strings.Repeat("---|", len(labels)))
		}
		last = p
		fmt.Fprintf(w, "| %d |", p.clients)
		for _, l := range labels {
			fmt.Fprintf(w, " %s |", cell(cells[p][l]))
		}
		fmt.Fprintln(w)
	}
	if discarded > 0 {
		fmt.Fprintf(w, "\n%d points were discarded because the machine was not quiet and were measured again.\n", discarded)
	}
	return nil
}

func cell(rs []result) string {
	if len(rs) == 0 {
		return "-"
	}
	med := func(f func(result) float64) float64 {
		v := make([]float64, len(rs))
		for i, r := range rs {
			v[i] = f(r)
		}
		return median(v)
	}
	lo := slices.MinFunc(rs, func(a, b result) int { return cmp.Compare(a.PerSec, b.PerSec) }).PerSec
	hi := slices.MaxFunc(rs, func(a, b result) int { return cmp.Compare(a.PerSec, b.PerSec) }).PerSec
	s := fmt.Sprintf("%.0f (%.0f to %.0f), %.2f / %.2f",
		med(func(r result) float64 { return r.PerSec }), lo, hi,
		med(func(r result) float64 { return r.P50 }), med(func(r result) float64 { return r.P99 }))
	var failed int
	for _, r := range rs {
		failed += r.Errors
	}
	if failed > 0 {
		s += fmt.Sprintf(", %d errors", failed)
	}
	return s
}

// median sorts v. For an even count it returns the mean of the middle two.
func median(v []float64) float64 {
	slices.Sort(v)
	n := len(v)
	return (v[(n-1)/2] + v[n/2]) / 2
}

func readResults(paths []string) ([]result, error) {
	var out []result
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		sc := bufio.NewScanner(f)
		for n := 1; sc.Scan(); n++ {
			var r result
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				_ = f.Close()
				return nil, fmt.Errorf("%s:%d: %w", p, n, err)
			}
			out = append(out, r)
		}
		err = sc.Err()
		_ = f.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
