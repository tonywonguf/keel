package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

// tracer writes the state of each member to a file every second: its metrics,
// its memory, and the memory pressure of its control group. When no write is
// committed for 3 seconds, it saves the goroutines of all members one time.
type tracer struct {
	cl      *cluster
	prefix  string
	out     *json.Encoder
	writing atomic.Bool // writes are under way
	commit  float64
	stalled int // seconds
	saved   int
	end     chan struct{}
}

// traced are the metrics of a member that explain a pause.
var traced = map[string]string{
	"keel_kv_is_leader":                             "leader",
	"keel_kv_commit_index":                          "commit",
	"keel_kv_applied_index":                         "applied",
	"keel_kv_merge_debt":                            "debt",
	"keel_kv_tables":                                "tables",
	"keel_kv_log_sync_duration_seconds_sum":         "sync_s",
	"go_memstats_heap_alloc_bytes":                  "heap",
	"go_gc_duration_seconds_count":                  "gc",
	`keel_kv_tree_written_bytes_total{job="flush"}`: "flushed",
	`keel_kv_tree_written_bytes_total{job="merge"}`: "merged",
}

func startTrace(cl *cluster, prefix string) (*tracer, error) {
	f, err := os.OpenFile(prefix+".jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	t := &tracer{cl: cl, prefix: prefix, out: json.NewEncoder(f), end: make(chan struct{})}
	go func() {
		defer f.Close()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				t.sample()
			case <-t.end:
				return
			}
		}
	}()
	return t, nil
}

var traceClient = &http.Client{Timeout: 900 * time.Millisecond}

func (t *tracer) sample() {
	var commit float64
	for i, url := range t.cl.urls {
		row := map[string]any{"t": time.Now().UTC().Format("15:04:05.0"), "m": i + 1}
		for name, v := range readMetrics(url + "/metrics") {
			if short, ok := traced[name]; ok {
				row[short] = v
			}
		}
		if c, ok := row["commit"].(float64); ok {
			commit = max(commit, c)
		}
		pid := t.cl.pid(i)
		row["rss"] = procField(pid, "status", "VmRSS:") * 1024
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
		if _, dir, ok := strings.Cut(strings.TrimSpace(string(b)), "0::"); ok {
			dir = filepath.Join("/sys/fs/cgroup", dir)
			for _, res := range []string{"memory", "io"} {
				p, _ := os.ReadFile(filepath.Join(dir, res+".pressure"))
				row[res+"_wait_s"] = pressure(string(p))
			}
		}
		if err := t.out.Encode(row); err != nil {
			log.Printf("trace: %v", err)
		}
	}
	if commit != t.commit || !t.writing.Load() {
		t.commit, t.stalled = commit, 0
		return
	}
	if t.stalled++; t.stalled == 3 {
		t.saved++
		for i, u := range t.cl.pprof {
			if err := save(u+"/debug/pprof/goroutine?debug=2", fmt.Sprintf("%s-stall%d-m%d.txt", t.prefix, t.saved, i+1)); err != nil {
				log.Printf("trace: %v", err)
			}
		}
	}
}

// pressure returns the seconds in which no thread of the control group could run
// because all of them waited for the resource.
func pressure(s string) (sec float64) {
	if _, full, ok := strings.Cut(s, "full "); ok {
		if _, total, ok := strings.Cut(full, "total="); ok {
			_, _ = fmt.Sscan(total, &sec)
		}
	}
	return sec / 1e6
}

// readMetrics returns the metrics of one member, by name and labels.
func readMetrics(url string) map[string]float64 {
	out := map[string]float64{}
	resp, err := traceClient.Get(url)
	if err != nil {
		return out
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	for line := range strings.Lines(string(b)) {
		if i := strings.LastIndexByte(line, ' '); i > 0 && line[0] != '#' {
			var v float64
			if _, err := fmt.Sscan(line[i:], &v); err == nil {
				out[line[:i]] = v
			}
		}
	}
	return out
}

func save(url, path string) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, resp.Body)
	return errors.Join(err, f.Close())
}
