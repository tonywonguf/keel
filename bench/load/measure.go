package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func keyName(i int) string { return fmt.Sprintf("key%08d", i) }

func randomValue(r *rand.Rand, n int) string {
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = chars[r.IntN(len(chars))]
	}
	return string(b)
}

// preload writes every key once with 256 clients.
func preload(ctx context.Context, c config, cl *cluster) error {
	const clients = 256
	p, err := dialConns(c.system, cl.urls, clients, c.conns)
	if err != nil {
		return err
	}
	defer p.close()
	var next atomic.Int64
	errs := make(chan error, clients)
	for i := range clients {
		go func() {
			r := rand.New(rand.NewPCG(1, uint64(i)))
			for {
				k := int(next.Add(1)) - 1
				if k >= c.keys {
					errs <- nil
					return
				}
				var err error
				for range 5 {
					if err = p.client(i).put(ctx, keyName(k), randomValue(r, c.value)); err == nil {
						break
					}
					time.Sleep(200 * time.Millisecond)
				}
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for range clients {
		if e := <-errs; e != nil && err == nil {
			err = e
		}
	}
	return err
}

// parseOp splits "put@1000" into the operation and the rate per second. With no
// rate the clients are closed loop.
func parseOp(s string) (op string, rate float64, err error) {
	op, r, ok := strings.Cut(s, "@")
	if op != "put" && op != "get" {
		return "", 0, fmt.Errorf("unknown operation %q", s)
	}
	if ok {
		if rate, err = strconv.ParseFloat(r, 64); err != nil || rate <= 0 {
			return "", 0, fmt.Errorf("bad rate in %q", s)
		}
	}
	return op, rate, nil
}

// measure runs one point: op with n clients.
func (cl *cluster) measure(ctx context.Context, c config, op string, n int) (result, error) {
	res := result{
		Time: time.Now().UTC().Format(time.RFC3339), Label: c.label, System: c.system,
		Nodes: c.nodes, Op: op, Clients: n, Keys: c.keys, Value: c.value,
	}
	op, rate, err := parseOp(op)
	if err != nil {
		return res, err
	}
	urls, err := leaderFirst(ctx, c.system, cl.urls)
	if err != nil {
		return res, err
	}
	p, err := dialConns(c.system, urls, n, c.conns)
	if err != nil {
		return res, err
	}
	defer p.close()

	if cl.trace != nil && op == "put" {
		cl.trace.writing.Store(true)
		defer cl.trace.writing.Store(false)
	}
	begin := time.Now()
	start := begin.Add(c.warmup)
	end := start.Add(c.duration)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		lats []time.Duration
	)
	for i := range n {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(i)))
			client := p.client(i)
			value := randomValue(r, c.value)
			var mine []time.Duration
			var failed int
			var first string
			for k := i; ; k += n {
				t0 := time.Now()
				if rate > 0 {
					// The latency counts from the planned time, so a stall
					// also counts for the requests that had to wait.
					t0 = begin.Add(time.Duration(float64(k) / rate * float64(time.Second)))
					time.Sleep(time.Until(t0))
				}
				if !t0.Before(end) {
					break
				}
				key := keyName(r.IntN(c.keys))
				var err error
				if op == "put" {
					err = client.put(ctx, key, value)
				} else {
					err = client.get(ctx, key)
				}
				t1 := time.Now()
				// Count a request that ends inside the measured time.
				if t1.Before(start) || t1.After(end) {
					continue
				}
				if err != nil {
					if failed++; first == "" {
						first = err.Error()
					}
					continue
				}
				mine = append(mine, t1.Sub(t0))
			}
			mu.Lock()
			defer mu.Unlock()
			lats = append(lats, mine...)
			res.Errors += failed
			if res.FirstErr == "" {
				res.FirstErr = first
			}
		})
	}
	time.Sleep(time.Until(start))
	var prof *sync.WaitGroup
	if c.profile != "" {
		prof = cl.saveProfiles(c.profile, fmt.Sprintf("%s-n%d-%s-c%d", c.label, c.nodes, op, n), c.duration)
	}
	cpu0, thr0, disk0 := cl.cpu(), throttledPeriods(), diskWrites(c.data)
	syncs := 0
	if cl.syncs != nil {
		syncs = cl.syncs.total()
	}
	time.Sleep(time.Until(end))
	if cl.syncs != nil {
		res.Syncs = cl.syncs.total() - syncs
	}
	cpu1, thr1, disk1 := cl.cpu(), throttledPeriods(), diskWrites(c.data)
	res.MemberMB = cl.memory()
	wg.Wait()
	if prof != nil {
		prof.Wait()
	}

	sec := c.duration.Seconds()
	res.Seconds = sec
	res.Ops = len(lats)
	res.PerSec = float64(len(lats)) / sec
	slices.Sort(lats)
	ms := func(q float64) float64 { return float64(percentile(lats, q).Microseconds()) / 1000 }
	res.P50, res.P90, res.P99, res.P999, res.Max = ms(50), ms(90), ms(99), ms(99.9), ms(100)
	res.Throttle = thr1 - thr0
	res.WriteMB = (disk1 - disk0) / sec / 1e6
	res.OwnCPU = (cpu1.own - cpu0.own) / sec
	res.OtherCPU = max(0, (cpu1.busy-cpu0.busy)/sec-res.OwnCPU)
	return res, nil
}

// measureRestart kills all members and waits until each one answers a
// linearizable read.
func (cl *cluster) measureRestart(ctx context.Context, c config) (result, error) {
	res := result{
		Time: time.Now().UTC().Format(time.RFC3339), Label: c.label, System: c.system,
		Nodes: c.nodes, Op: "restart", Keys: c.keys, Value: c.value, Ops: 1,
	}
	cpu, thr, begin := cl.cpu(), throttledPeriods(), time.Now()
	self := procTicks(os.Getpid()) / ticksPerSecond
	if err := cl.restart(); err != nil {
		return res, err
	}
	if err := cl.waitReady(ctx, 5*time.Minute); err != nil {
		return res, err
	}
	res.Seconds = time.Since(begin).Seconds()
	// The new processes start with no CPU time.
	now := cl.cpu()
	res.OwnCPU = (now.own - self) / res.Seconds
	res.OtherCPU = max(0, (now.busy-cpu.busy)/res.Seconds-res.OwnCPU)
	res.Throttle, res.MemberMB = throttledPeriods()-thr, cl.memory()
	res.P50 = res.Seconds * 1000
	return res, nil
}

// diskWrites returns the bytes that went to the disk with dir, from all programs.
// The counter of a process (write_bytes) does not say this: a small write counts
// as a whole folio of the page cache, which can be megabytes.
func diskWrites(dir string) float64 {
	var st syscall.Stat_t
	if err := syscall.Stat(dir, &st); err != nil {
		return 0
	}
	dev := uint64(st.Dev)
	major, minor := dev>>8&0xfff, dev&0xff|dev>>12&0xfff00
	b, _ := os.ReadFile(fmt.Sprintf("/sys/dev/block/%d:%d/stat", major, minor))
	f := strings.Fields(string(b))
	if len(f) < 7 {
		return 0 // not one plain disk
	}
	sectors, _ := strconv.ParseFloat(f[6], 64)
	return sectors * 512
}

// memory returns the resident memory of the largest member in MB.
func (cl *cluster) memory() (most float64) {
	for _, cmd := range cl.cmds {
		most = max(most, procField(cmd.Process.Pid, "status", "VmRSS:")*1024/1e6)
	}
	return most
}

// procField reads a number from a file with lines "name value".
func procField(pid int, file, name string) (v float64) {
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/%s", pid, file))
	for line := range strings.Lines(string(b)) {
		if rest, ok := strings.CutPrefix(line, name); ok {
			_, _ = fmt.Sscan(rest, &v)
		}
	}
	return v
}

// percentile returns the nearest-rank percentile of sorted samples.
func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(q/100*float64(len(sorted)) + 0.999999)
	return sorted[min(max(rank, 1), len(sorted))-1]
}

// cpuTime is CPU time in seconds.
type cpuTime struct{ own, busy float64 }

const ticksPerSecond = 100 // USER_HZ on Linux

// cpu reads the CPU time of the cluster plus this process, and of the machine.
func (cl *cluster) cpu() cpuTime {
	var t cpuTime
	own := procTicks(os.Getpid())
	for _, cmd := range cl.cmds {
		own += procTicks(cmd.Process.Pid)
	}
	t.own = own / ticksPerSecond
	b, _ := os.ReadFile("/proc/stat")
	line, _, _ := strings.Cut(string(b), "\n")
	t.busy = busyTicks(line) / ticksPerSecond
	return t
}

func procTicks(pid int) float64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	// The command name can have spaces; the fields follow the last ")".
	_, rest, ok := strings.Cut(string(b), ") ")
	f := strings.Fields(rest)
	if !ok || len(f) < 13 {
		return 0
	}
	var utime, stime float64
	_, _ = fmt.Sscan(f[11], &utime)
	_, _ = fmt.Sscan(f[12], &stime)
	return utime + stime
}

// busyTicks sums user, nice, system, irq, softirq and steal of a "cpu" line.
func busyTicks(line string) float64 {
	f := strings.Fields(line)
	var sum float64
	for _, i := range []int{1, 2, 3, 6, 7, 8} {
		if i < len(f) {
			var v float64
			_, _ = fmt.Sscan(f[i], &v)
			sum += v
		}
	}
	return sum
}

// throttledPeriods returns how often the CPU quota of the control group of
// this process, or of one of its parents, stopped it. The members are in the
// same group. A quota stops all threads for the rest of a 100 ms period, which
// looks like a slow server in the high percentiles.
func throttledPeriods() int {
	b, _ := os.ReadFile("/proc/self/cgroup")
	_, dir, _ := strings.Cut(strings.TrimSpace(string(b)), "0::")
	return sumThrottled("/sys/fs/cgroup", dir)
}

func sumThrottled(root, dir string) int {
	var sum int
	for ; dir != "/" && dir != "." && dir != ""; dir = filepath.Dir(dir) {
		b, _ := os.ReadFile(filepath.Join(root, dir, "cpu.stat"))
		if _, rest, ok := strings.Cut(string(b), "nr_throttled "); ok {
			var n int
			_, _ = fmt.Sscan(rest, &n)
			sum += n
		}
	}
	return sum
}

// syncProbe returns the median time in ms to append 4 KiB and fsync.
func syncProbe(path string) (float64, error) {
	d, err := probeFile(path, appendFsync, blockSize, 100)
	if err != nil {
		return 0, err
	}
	slices.Sort(d)
	return float64(percentile(d, 50).Microseconds()) / 1000, nil
}
