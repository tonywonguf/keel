// Command load measures throughput and latency of a keel-kv or etcd cluster.
//
// For each run it starts a fresh cluster of separate processes on loopback,
// with all data directories on one disk and the default settings of the system,
// writes every key once, and then measures each point: one operation with one
// number of clients. Clients are closed loop (each sends its next request when
// the last one is answered), or send at a fixed rate. The first client talks to
// the leader and the others are spread over all members, as a Kubernetes
// Service does. Each point has a warm-up that is not counted.
//
// Results are JSON lines. A line also has the sync latency of the disk just
// before the run, the CPU time that other programs used during the point, and
// the number of periods in which a CPU quota stopped the cluster. When the
// machine was not quiet, the line stays in the file with the reason in
// "discarded", and the point is measured again.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type config struct {
	system   string
	bin      string
	args     []string
	label    string
	nodes    int
	clients  []int
	ops      []string
	runs     int
	warmup   time.Duration
	duration time.Duration
	keys     int
	value    int
	data     string
	out      string
	conns    int
	profile  string
	trace    string
	basePort int
	probe    bool
	syncs    bool
	report   []string
}

// result is one measured point.
type result struct {
	Time     string  `json:"time"`
	Label    string  `json:"label"`
	System   string  `json:"system"`
	Nodes    int     `json:"nodes"`
	Run      int     `json:"run"`
	Op       string  `json:"op"`
	Clients  int     `json:"clients"`
	Keys     int     `json:"keys"`
	Value    int     `json:"value_bytes"`
	Seconds  float64 `json:"seconds"`
	Ops      int     `json:"ops"`
	Errors   int     `json:"errors"`
	PerSec   float64 `json:"ops_per_sec"`
	P50      float64 `json:"p50_ms"`
	P90      float64 `json:"p90_ms"`
	P99      float64 `json:"p99_ms"`
	P999     float64 `json:"p999_ms"`
	Max      float64 `json:"max_ms"`
	SyncMS   float64 `json:"disk_sync_p50_ms"`        // append 4 KiB + fsync, before the run
	WatchMS  float64 `json:"disk_watch_max_ms"`       // the longest write + sync of the load tool during the point
	OwnCPU   float64 `json:"own_cpu_cores"`           // cluster and load generator
	OtherCPU float64 `json:"other_cpu_cores"`         // everything else on the machine
	WriteMB  float64 `json:"device_write_mb_per_sec"` // of the disk with the data, all programs
	MemberMB float64 `json:"member_mb"`               // resident memory of the largest member, at the end
	Syncs    int     `json:"syncs,omitempty"`         // calls of all members, with -count-syncs
	Throttle int     `json:"throttled_periods"`       // 100 ms periods in which a CPU quota stopped the cluster
	Discard  string  `json:"discarded,omitempty"`
	FirstErr string  `json:"first_error,omitempty"`
}

// noise returns why the machine was not quiet during the point, or "".
func (r result) noise() string {
	switch {
	case r.Throttle > 0:
		return fmt.Sprintf("a CPU quota stopped the cluster in %d periods", r.Throttle)
	case r.OtherCPU > maxOtherCPU:
		return fmt.Sprintf("other programs used %.1f CPU cores", r.OtherCPU)
	case r.WatchMS > maxWatch:
		return fmt.Sprintf("the disk needed %.1f s for one write of the load tool", r.WatchMS/1000)
	}
	return ""
}

const (
	maxOtherCPU = 1.5              // CPU cores
	maxWatch    = 1000             // ms
	maxTries    = 6                // for one point
	quietWait   = 20 * time.Second // after a noisy try
)

func main() {
	log.SetFlags(log.Ltime)
	c, err := parse(os.Args[1:])
	if err != nil {
		log.Fatal(err)
	}
	if c.probe {
		if err := probe(os.Stdout, c.data, 400); err != nil {
			log.Fatal(err)
		}
		return
	}
	if c.report != nil {
		if err := report(os.Stdout, c.report); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(context.Background(), c); err != nil {
		log.Fatal(err)
	}
}

func parse(argv []string) (config, error) {
	var c config
	var clients, ops, args string
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	fs.StringVar(&c.system, "system", "keel", "keel or etcd")
	fs.StringVar(&c.bin, "bin", "", "path of the keel-kv or etcd binary")
	fs.StringVar(&args, "args", "", "extra flags for each member, separated by spaces")
	fs.StringVar(&c.label, "label", "", "name of this build in the results (default: the system)")
	fs.IntVar(&c.nodes, "nodes", 3, "cluster size")
	fs.StringVar(&clients, "clients", "1,16,64,256", "numbers of clients")
	fs.StringVar(&ops, "ops", "put,get", "operations: put, get, or with a fixed rate per second: put@1000; restart kills all members and measures until they serve again")
	fs.IntVar(&c.runs, "runs", 1, "runs, each with a fresh cluster")
	fs.DurationVar(&c.warmup, "warmup", 3*time.Second, "time before each point that is not counted")
	fs.DurationVar(&c.duration, "duration", 10*time.Second, "measured time of each point")
	fs.IntVar(&c.keys, "keys", 100000, "number of keys; all are written once before the first point")
	fs.IntVar(&c.value, "value", 256, "value size in bytes")
	fs.StringVar(&c.data, "data", "", "directory for the data of the members (on the disk to measure)")
	fs.StringVar(&c.out, "out", "", "append the results to this file")
	fs.IntVar(&c.conns, "etcd-conns", 0, "gRPC connections to etcd (default: one per 4 clients)")
	fs.StringVar(&c.profile, "profile", "", "keel only: write a CPU profile of each member for each point into this directory")
	fs.StringVar(&c.trace, "trace", "", "keel only: write the metrics and the memory of each member every second to PREFIX.jsonl, and all goroutines when writes stop for 3 s")
	fs.IntVar(&c.basePort, "base-port", 21000, "first TCP port of the cluster")
	fs.BoolVar(&c.probe, "probe", false, "only measure the sync latency of the disk under -data, for several ways to write")
	fs.BoolVar(&c.syncs, "count-syncs", false, "count the sync calls of all members with ptrace; only the count is useful then")
	rep := fs.Bool("report", false, "only print tables of the medians in the result files that follow the flags")
	if err := fs.Parse(argv); err != nil {
		return c, err
	}
	if *rep {
		if c.report = fs.Args(); len(c.report) == 0 {
			return c, errors.New("-report needs result files")
		}
		return c, nil
	}
	if c.probe && c.data != "" {
		return c, nil
	}
	if c.system != "keel" && c.system != "etcd" {
		return c, fmt.Errorf("unknown system %q", c.system)
	}
	if c.bin == "" || c.data == "" {
		return c, errors.New("-bin and -data are required")
	}
	if c.label == "" {
		c.label = c.system
	}
	c.args = strings.Fields(args)
	for s := range strings.SplitSeq(clients, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 {
			return c, fmt.Errorf("bad number of clients %q", s)
		}
		c.clients = append(c.clients, n)
	}
	for s := range strings.SplitSeq(ops, ",") {
		s = strings.TrimSpace(s)
		if _, _, err := parseOp(s); err != nil && s != "restart" {
			return c, err
		}
		c.ops = append(c.ops, s)
	}
	return c, nil
}

func run(ctx context.Context, c config) error {
	for i := 1; i <= c.runs; i++ {
		if err := oneRun(ctx, c, i); err != nil {
			return fmt.Errorf("run %d: %w", i, err)
		}
	}
	return nil
}

func oneRun(ctx context.Context, c config, n int) (err error) {
	dir, err := os.MkdirTemp(c.data, "load-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	sync, err := syncProbe(filepath.Join(dir, "probe"))
	if err != nil {
		return err
	}
	watch, err := watchDisk(filepath.Join(dir, "watch"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, watch.stop()) }()
	cl, err := startCluster(c, dir)
	if err != nil {
		return err
	}
	defer cl.stop()
	if err := cl.waitReady(ctx, 30*time.Second); err != nil {
		return err
	}
	if c.trace != "" {
		if cl.trace, err = startTrace(cl, c.trace); err != nil {
			return err
		}
		defer close(cl.trace.end)
	}
	if err := preload(ctx, c, cl); err != nil {
		return fmt.Errorf("preload: %w%s", err, cl.dead())
	}
	for _, op := range c.ops {
		for _, clients := range c.clients {
			for try := 1; ; try++ {
				var r result
				watch.take()
				if op == "restart" {
					r, err = cl.measureRestart(ctx, c)
				} else {
					r, err = cl.measure(ctx, c, op, clients)
				}
				if err != nil {
					return fmt.Errorf("%s with %d clients: %w%s", op, clients, err, cl.dead())
				}
				r.Run, r.SyncMS, r.WatchMS = n, sync, float64(watch.take().Microseconds())/1000
				if !c.syncs { // noise does not change the count
					r.Discard = r.noise()
				}
				if err := emit(c.out, r); err != nil {
					return err
				}
				if r.Errors > 0 && c.out != "" {
					cl.keepLogs(fmt.Sprintf("%s-errors-%s-n%d-run%d-%s-c%d", c.out, c.label, c.nodes, n, op, clients))
				}
				if r.Discard == "" {
					break
				}
				if try == maxTries {
					return fmt.Errorf("the machine is not quiet: %s", r.Discard)
				}
				time.Sleep(quietWait)
			}
		}
	}
	return nil
}

func emit(path string, r result) error {
	note := ""
	if r.Discard != "" {
		note = " DISCARDED: " + r.Discard
	}
	log.Printf("%s n=%d run=%d %s c=%-3d %8.0f/s p50=%.2f p99=%.2f max=%.1f ms err=%d own_cpu=%.1f other_cpu=%.1f%s",
		r.Label, r.Nodes, r.Run, r.Op, r.Clients, r.PerSec, r.P50, r.P99, r.Max, r.Errors, r.OwnCPU, r.OtherCPU, note)
	if path == "" {
		return nil
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
