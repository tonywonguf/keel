// Command keel-kv runs one node of the keel replicated key-value store.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/store"
)

// parsePeers parses "1=http://a:2380,2=http://b:2380".
func parsePeers(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok || v == "" {
			return nil, fmt.Errorf("bad peer %q: want id=url", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(k), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad peer id %q", k)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("duplicate peer id %d", id)
		}
		out[id] = strings.TrimSpace(v)
	}
	if len(out) == 0 {
		return nil, errors.New("--peers is empty")
	}
	return out, nil
}

// memoryLimit returns the memory limit of the control group of this process, or
// 0 if there is none.
func memoryLimit(selfCgroup, root string) int64 {
	b, _ := os.ReadFile(selfCgroup)
	_, group, _ := strings.Cut(strings.TrimSpace(string(b)), "0::")
	b, _ = os.ReadFile(filepath.Join(root, group, "memory.max"))
	limit, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64) // "max": no limit
	return limit
}

// lockWait is longer than the grace period of a pod (30 s by default).
const lockWait = time.Minute

func main() {
	var (
		id            = flag.Uint64("id", 0, "node ID (> 0); with --join and --peer-url it can stay 0")
		peerURL       = flag.String("peer-url", "", "peer URL of this node, to find its ID in the running cluster")
		clientAddr    = flag.String("client-addr", ":8080", "client API listen address")
		peerAddr      = flag.String("peer-addr", ":2380", "raft peer listen address")
		peers         = flag.String("peers", "", "all members: 1=http://host1:2380,2=http://host2:2380 (this node too)")
		join          = flag.Bool("join", false, "start as a new member of a running cluster (add it with /members/add first)")
		dataDir       = flag.String("data-dir", "data", "directory for the log and the tables")
		tick          = flag.Duration("tick", 100*time.Millisecond, "raft tick interval")
		electionTicks = flag.Int("election-ticks", 10, "election timeout in ticks")
		shutdownWait  = flag.Duration("shutdown-timeout", 5*time.Second, "time to hand off leadership on SIGTERM")
		readyMaxLag   = flag.Uint64("ready-max-lag", 1000, "committed entries that may wait to be applied while /readyz says ready")
		allowCrash    = flag.Bool("allow-crash", false, "enable POST /admin/crash, which exits the process at once (fault tests only)")
		pprofAddr     = flag.String("pprof-addr", "", "address for the profiles of net/http/pprof (default: off)")
	)
	flag.Parse()
	logger := log.New(os.Stderr, "keel-kv ", log.LstdFlags|log.Lmicroseconds)

	// Without this, Go lets the heap grow to twice its live size, and the kernel
	// kills the process at the limit of the container.
	if limit := memoryLimit("/proc/self/cgroup", "/sys/fs/cgroup"); limit > 0 && os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(limit / 10 * 9)
		logger.Printf("node %d: memory limit %d MiB, of it 90 percent for the heap", *id, limit>>20)
	}

	if *pprofAddr != "" {
		go func() { logger.Printf("pprof: %v", http.ListenAndServe(*pprofAddr, nil)) }()
	}
	pm, err := parsePeers(*peers)
	if err != nil {
		logger.Fatalf("%v", err)
	}
	// Kubernetes can start the new pod of a member while the old container
	// still runs, on the same volume. The new process waits for the old one.
	lock, err := disk.Lock(*dataDir, 0)
	if errors.Is(err, disk.ErrLocked) {
		logger.Printf("node %d: another process uses %s: waiting up to %v", *id, *dataDir, lockWait)
		lock, err = disk.Lock(*dataDir, lockWait)
	}
	if err != nil {
		logger.Fatalf("lock: %v", err)
	}
	defer lock.Close() // the process keeps the lock until it ends

	var crash func()
	if *allowCrash {
		crash = func() {
			logger.Printf("node %d: /admin/crash: exiting now", *id)
			os.Exit(3)
		}
	}
	if *id == 0 && *peerURL != "" && *join {
		urls := slices.Collect(maps.Values(pm))
		if *id, err = store.MemberID(context.Background(), *dataDir, urls, *peerURL); err != nil {
			logger.Fatalf("find my id: %v", err)
		}
		pm[*id] = *peerURL
	}
	n, err := store.Start(store.Config{
		ID:             *id,
		ClientAddr:     *clientAddr,
		PeerAddr:       *peerAddr,
		Peers:          pm,
		Join:           *join,
		DataDir:        *dataDir,
		TickInterval:   *tick,
		ElectionTick:   *electionTicks,
		Logger:         logger,
		ProcessMetrics: true,
		Crash:          crash,
		MaxLag:         *readyMaxLag,
	})
	if err != nil {
		logger.Fatalf("start: %v", err)
	}
	logger.Printf("node %d: client %s, peer %s, data %s", *id, n.ClientURL(), n.PeerURL(), *dataDir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	select {
	case s := <-sig:
		logger.Printf("node %d: %v: graceful shutdown", *id, s)
		ctx, cancel := context.WithTimeout(context.Background(), *shutdownWait)
		err := n.Shutdown(ctx)
		cancel()
		if err != nil {
			logger.Fatalf("shutdown: %v", err)
		}
	case <-n.Done():
		_ = n.Stop()
		logger.Fatalf("node %d stopped: %v", *id, n.Err())
	}
}
