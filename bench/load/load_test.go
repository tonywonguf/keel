package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	var d []time.Duration
	for i := 1; i <= 200; i++ {
		d = append(d, time.Duration(i))
	}
	for q, want := range map[float64]time.Duration{50: 100, 99: 198, 99.9: 200, 100: 200, 0: 1} {
		if got := percentile(d, q); got != want {
			t.Errorf("p%v = %d, want %d", q, got, want)
		}
	}
	if percentile(nil, 50) != 0 {
		t.Error("percentile of nothing is not 0")
	}
}

func TestParse(t *testing.T) {
	c, err := parse([]string{"-bin", "x", "-data", "d", "-clients", "1, 8", "-ops", "get", "-args", "--tick 10ms"})
	if err != nil {
		t.Fatal(err)
	}
	if len(c.clients) != 2 || c.clients[1] != 8 || c.ops[0] != "get" || c.label != "keel" || len(c.args) != 2 {
		t.Errorf("config = %+v", c)
	}
	for _, bad := range [][]string{
		{"-data", "d"}, {"-bin", "x"},
		{"-bin", "x", "-data", "d", "-clients", "0"},
		{"-bin", "x", "-data", "d", "-ops", "del"},
		{"-bin", "x", "-data", "d", "-system", "redis"},
	} {
		if _, err := parse(bad); err == nil {
			t.Errorf("no error for %v", bad)
		}
	}
}

// The members are real processes here: sleep stands in for a store.
func TestRestartAndProcFields(t *testing.T) {
	out, err := os.Create(filepath.Join(t.TempDir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	cl := &cluster{logs: []*os.File{out}, cmds: []*exec.Cmd{newCmd("/bin/sleep", []string{"60"}, out)}}
	if err := cl.cmds[0].Start(); err != nil {
		t.Skip(err)
	}
	defer cl.stop()
	if _, err := out.WriteString("a reason"); err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(t.TempDir(), "kept")
	cl.keepLogs(kept)
	if b, err := os.ReadFile(kept + "-m1.log"); err != nil || string(b) != "a reason" {
		t.Errorf("kept log = %q, %v", b, err)
	}
	if mb := cl.memory(); mb <= 0 || mb > 100 {
		t.Errorf("memory of sleep = %v MB", mb)
	}
	old := cl.cmds[0]
	if err := cl.restart(); err != nil {
		t.Fatal(err)
	}
	if old.ProcessState == nil || old.ProcessState.Success() {
		t.Errorf("the old process: %v", old.ProcessState)
	}
	if now := cl.cmds[0]; now.Process.Pid == old.Process.Pid || !slices.Equal(now.Args, old.Args) {
		t.Errorf("the new process: %v", now)
	}
	if v := procField(os.Getpid(), "status", "no such field"); v != 0 {
		t.Errorf("missing field = %v", v)
	}
}

// 1 MiB in small pieces is a bit more than 1 MiB on the disk, and not many
// times more. Other programs write too, so the test takes the best of ten.
func TestDiskWrites(t *testing.T) {
	dir := "." // the temporary directory can be in memory
	if diskWrites(dir) == 0 {
		t.Skip("no counter for this disk")
	}
	best := math.Inf(1)
	for range 10 {
		before := diskWrites(dir)
		f, err := os.CreateTemp(dir, "disk-writes-*")
		if err != nil {
			t.Fatal(err)
		}
		defer os.Remove(f.Name())
		for range 1024 {
			if _, err := f.Write(make([]byte, 1024)); err != nil {
				t.Fatal(err)
			}
		}
		if err := errors.Join(f.Sync(), f.Close()); err != nil {
			t.Fatal(err)
		}
		if n := diskWrites(dir) - before; n < 1<<20 {
			t.Fatalf("%v bytes on the disk after a sync of 1 MiB", n)
		} else {
			best = min(best, n)
		}
	}
	if best > 4<<20 {
		t.Errorf("%v bytes for 1 MiB", best)
	}
	if v := diskWrites("no such directory"); v != 0 {
		t.Errorf("missing directory = %v", v)
	}
}

// dd with conv=fsync makes one sync call at its end. sleep makes none.
func TestCountSyncs(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("needs ptrace")
	}
	log, err := os.Create(filepath.Join(t.TempDir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	s := &syncCounter{}
	cmds := []*exec.Cmd{newCmd("/bin/sh", []string{"-c", "exec sleep 0.01"}, log), newCmd("/bin/dd", []string{"if=/dev/zero", "of=" + t.TempDir() + "/f", "bs=4k", "count=2", "conv=fsync"}, log)}
	if err := s.start(cmds); err != nil {
		t.Skip(err)
	}
	for end := time.Now().Add(5 * time.Second); s.total() == 0 && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if got := s.total(); got != 1 {
		t.Errorf("%d sync calls, want 1", got)
	}
}

func TestBusyTicks(t *testing.T) {
	// user nice system idle iowait irq softirq steal guest
	if got := busyTicks("cpu  1 2 4 800 1600 8 16 32 64"); got != 63 {
		t.Errorf("busy = %v, want 63 (idle, iowait and guest do not count)", got)
	}
}

func TestProbe(t *testing.T) {
	var out bytes.Buffer
	if err := probe(&out, t.TempDir(), 3); err != nil {
		t.Skipf("the file system of the test has no O_DIRECT: %v", err)
	}
	if n := strings.Count(out.String(), "p50="); n != 14 {
		t.Errorf("%d lines, want 14:\n%s", n, out.String())
	}
}

// measure must count only good answers inside the measured time, and must
// count errors apart.
func TestMeasure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			_, _ = w.Write([]byte(`{"id":1,"leader":1}`))
			return
		}
		time.Sleep(time.Millisecond)
		if r.Method == http.MethodPut {
			http.Error(w, "no", http.StatusServiceUnavailable)
			return
		}
		http.NotFound(w, r) // a missing key is a good answer to a read
	}))
	defer srv.Close()
	cl := &cluster{system: "keel", urls: []string{srv.URL}}
	c := config{system: "keel", label: "t", nodes: 1, keys: 10, value: 8, warmup: 50 * time.Millisecond, duration: 200 * time.Millisecond}
	r, err := cl.measure(context.Background(), c, "get", 2)
	if err != nil {
		t.Fatal(err)
	}
	if r.Errors != 0 || r.Ops < 10 || r.Ops > 400 || r.P50 < 1 || r.P99 < r.P50 || r.Max < r.P999 {
		t.Errorf("get: %+v", r)
	}
	r, err = cl.measure(context.Background(), c, "put", 2)
	if err != nil {
		t.Fatal(err)
	}
	if r.Ops != 0 || r.Errors < 10 || !strings.Contains(r.FirstErr, "503") {
		t.Errorf("put: %+v", r)
	}
	r, err = cl.measure(context.Background(), c, "get@100", 2)
	if err != nil {
		t.Fatal(err)
	}
	if r.Op != "get@100" || r.Ops < 15 || r.Ops > 21 {
		t.Errorf("get at 100/s for 0.2 s: %+v", r)
	}
}

func TestEmitAppends(t *testing.T) {
	p := filepath.Join(t.TempDir(), "out.jsonl")
	for i := 1; i <= 2; i++ {
		if err := emit(p, result{Run: i}); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	var r result
	if len(lines) != 2 || json.Unmarshal([]byte(lines[1]), &r) != nil || r.Run != 2 {
		t.Errorf("file: %s", b)
	}
}

func TestReportShowsMedianAndRange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.jsonl")
	for i, v := range []float64{300, 100, 200} {
		r := result{Label: "old", Nodes: 3, Op: "put", Clients: 16, Run: i + 1, PerSec: v, P50: v / 10, P99: v}
		if err := emit(path, r); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []result{
		{Label: "etcd", Nodes: 3, Op: "put", Clients: 16, PerSec: 700, P50: 1, P99: 2, Errors: 4},
		{Label: "old", Nodes: 3, Op: "put", Clients: 1, PerSec: 7, P50: 1, P99: 2},
		{Label: "old", Nodes: 3, Op: "put", Clients: 1, PerSec: 5000, Discard: "noise"},
	} {
		if err := emit(path, r); err != nil {
			t.Fatal(err)
		}
	}
	var b strings.Builder
	if err := report(&b, []string{path}); err != nil {
		t.Fatal(err)
	}
	want := `
3 members, put: operations per second (lowest to highest run), p50 / p99 in ms

| Clients | old | etcd |
|---:|---|---|
| 1 | 7 (7 to 7), 1.00 / 2.00 | - |
| 16 | 200 (100 to 300), 20.00 / 200.00 | 700 (700 to 700), 1.00 / 2.00, 4 errors |

1 points were discarded because the machine was not quiet and were measured again.
`
	if b.String() != want {
		t.Errorf("report:\n%s\nwant:\n%s", b.String(), want)
	}
}

func TestMedian(t *testing.T) {
	if got := median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("median of 1..4 = %v, want 2.5", got)
	}
	if got := median([]float64{9, 1, 5}); got != 5 {
		t.Errorf("median of 1, 5, 9 = %v, want 5", got)
	}
}

func TestNoise(t *testing.T) {
	for _, tc := range []struct {
		r    result
		want bool
	}{
		{result{}, false},
		{result{OtherCPU: maxOtherCPU}, false},
		{result{OtherCPU: maxOtherCPU + 0.1}, true},
		{result{Throttle: 1}, true},
		{result{WatchMS: maxWatch}, false},
		{result{WatchMS: maxWatch + 1}, true},
	} {
		if got := tc.r.noise(); (got != "") != tc.want {
			t.Errorf("noise of %+v = %q, want a reason: %v", tc.r, got, tc.want)
		}
	}
}

// A write that takes long counts while it runs and one time after its end.
func TestDiskWatch(t *testing.T) {
	w := &diskWatch{end: make(chan struct{}), done: make(chan struct{})}
	tick, started, release := make(chan time.Time), make(chan bool), make(chan error)
	go func() {
		defer close(w.done)
		w.watch(tick, func() error { started <- true; return <-release })
	}()
	if d := w.take(); d != 0 {
		t.Errorf("nothing was written, but the longest write took %v", d)
	}
	tick <- time.Now()
	<-started
	time.Sleep(20 * time.Millisecond)
	if d := w.take(); d < 20*time.Millisecond {
		t.Errorf("a write that runs since 20 ms: %v", d)
	}
	release <- nil
	tick <- time.Now() // the first write is over
	<-started
	if d := w.take(); d < 20*time.Millisecond {
		t.Errorf("the write that ended: %v", d)
	}
	if d := w.take(); d >= 20*time.Millisecond {
		t.Errorf("the write that ended counts two times: %v", d)
	}
	release <- os.ErrClosed
	if err := w.stop(); err != os.ErrClosed {
		t.Errorf("stop = %v, want the error of the write", err)
	}
	onDisk, err := watchDisk(filepath.Join(t.TempDir(), "watch"))
	if err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(20 * time.Second); onDisk.take() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no write in 20 s")
		}
	}
	if err := onDisk.stop(); err != nil {
		t.Error(err)
	}
}

func TestSumThrottledAddsAllParents(t *testing.T) {
	root := t.TempDir()
	for dir, n := range map[string]string{"a": "5", "a/b": "0", "a/b/c": "7"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, dir, "cpu.stat"), []byte("nr_periods 9\nnr_throttled "+n+"\nthrottled_usec 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got := sumThrottled(root, "/a/b/c"); got != 12 {
		t.Errorf("throttled periods = %d, want 12", got)
	}
	if got := sumThrottled(root, "/"); got != 0 {
		t.Errorf("throttled periods of the root = %d, want 0", got)
	}
}

func TestParseOp(t *testing.T) {
	for in, want := range map[string]float64{"put": 0, "get": 0, "put@1000": 1000, "get@0.5": 0.5} {
		op, rate, err := parseOp(in)
		if err != nil || op != in[:3] || rate != want {
			t.Errorf("parseOp(%q) = %q, %v, %v", in, op, rate, err)
		}
	}
	for _, in := range []string{"", "del", "put@", "put@0", "put@-1", "put@x"} {
		if _, _, err := parseOp(in); err == nil {
			t.Errorf("parseOp(%q) gave no error", in)
		}
	}
}

func TestLeaderFirst(t *testing.T) {
	const leader = 2
	var urls []string
	for id := 1; id <= 3; id++ {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]int{"id": id, "leader": leader})
		}))
		defer srv.Close()
		urls = append(urls, srv.URL)
	}
	got, err := leaderFirst(context.Background(), "keel", urls)
	want := []string{urls[1], urls[2], urls[0]}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("leaderFirst = %v, %v; want %v", got, err, want)
	}
	if _, err := leaderFirst(context.Background(), "keel", urls[2:]); err == nil {
		t.Error("no error without a leader")
	}
}

// At a fixed rate one stall must show in the latency of all requests that had
// to wait for it, not only in one.
func TestFixedRateCountsTheWait(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			_, _ = w.Write([]byte(`{"id":1,"leader":1}`))
		} else if n.Add(1) == 20 {
			time.Sleep(150 * time.Millisecond)
		}
	}))
	defer srv.Close()
	cl := &cluster{system: "keel", urls: []string{srv.URL}}
	c := config{system: "keel", nodes: 1, keys: 10, value: 8, warmup: 50 * time.Millisecond, duration: 400 * time.Millisecond}
	r, err := cl.measure(context.Background(), c, "get@200", 1)
	if err != nil {
		t.Fatal(err)
	}
	if r.P90 < 50 || r.Max < 140 {
		t.Errorf("p90 = %v ms, max = %v ms: the stall of 150 ms is hidden", r.P90, r.Max)
	}
}

// The tracer writes one line for each member, and saves the goroutines when no
// write is committed for 3 seconds while clients write.
func TestTracer(t *testing.T) {
	commit := 7
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			fmt.Fprintf(w, "# HELP x\nkeel_kv_commit_index %d\nkeel_kv_merge_debt 2.5\nother 1\n", commit)
		} else {
			fmt.Fprint(w, "goroutine 1")
		}
	}))
	defer srv.Close()
	cmd := newCmd("/bin/sleep", []string{"60"}, nil)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	var out bytes.Buffer
	tr := &tracer{
		cl:     &cluster{urls: []string{srv.URL}, pprof: []string{srv.URL}, cmds: []*exec.Cmd{cmd}},
		prefix: filepath.Join(t.TempDir(), "x"), out: json.NewEncoder(&out),
	}
	stall := tr.prefix + "-stall1-m1.txt"
	saved := func() bool { _, err := os.Stat(stall); return err == nil }
	for range 5 { // nobody writes
		tr.sample()
	}
	tr.writing.Store(true)
	for range 5 { // writes go on
		commit++
		tr.sample()
	}
	tr.sample()
	tr.sample()
	if saved() {
		t.Fatal("goroutines saved without a pause of 3 seconds")
	}
	tr.sample()
	if !saved() {
		t.Fatal("no goroutines after a pause of 3 seconds")
	}
	var row map[string]any
	if err := json.NewDecoder(&out).Decode(&row); err != nil {
		t.Fatal(err)
	}
	if row["commit"] != 7.0 || row["debt"] != 2.5 || row["m"] != 1.0 || row["rss"] == 0.0 {
		t.Errorf("row %v", row)
	}
	if got := pressure("some avg10=0.00 total=5\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=1500000\n"); got != 1.5 {
		t.Errorf("pressure %v", got)
	}
}
