package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// cluster is a set of member processes on loopback.
type cluster struct {
	system  string
	urls    []string   // client URL of each member
	pprof   []string   // pprof URL of each member, if it has one
	mu      sync.Mutex // for cmds, which a restart replaces
	cmds    []*exec.Cmd
	logs    []*os.File
	stopped sync.Once
	trace   *tracer      // if set
	syncs   *syncCounter // counts the sync calls, if set
}

// newCmd prepares one member process. It dies with this process, also when
// this process is killed.
func newCmd(path string, args []string, out *os.File) *exec.Cmd {
	cmd := exec.Command(path, args...)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd
}

// restart kills all members at once and starts them again with their data.
func (cl *cluster) restart() error {
	for _, cmd := range cl.cmds {
		_ = cmd.Process.Kill()
	}
	for _, cmd := range cl.cmds {
		_ = cmd.Wait()
	}
	for i, old := range cl.cmds {
		cmd := newCmd(old.Path, old.Args[1:], cl.logs[i])
		if err := cmd.Start(); err != nil {
			return err
		}
		cl.mu.Lock()
		cl.cmds[i] = cmd
		cl.mu.Unlock()
	}
	return nil
}

func (cl *cluster) pid(i int) int {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.cmds[i].Process.Pid
}

func startCluster(c config, dir string) (*cluster, error) {
	cl := &cluster{system: c.system}
	var peers []string
	port := func(i, k int) int { return c.basePort + 10*i + k }
	for i := range c.nodes {
		cl.urls = append(cl.urls, fmt.Sprintf("http://127.0.0.1:%d", port(i, 0)))
		peer := fmt.Sprintf("http://127.0.0.1:%d", port(i, 1))
		if c.system == "etcd" {
			peers = append(peers, fmt.Sprintf("m%d=%s", i+1, peer))
		} else {
			peers = append(peers, fmt.Sprintf("%d=%s", i+1, peer))
		}
	}
	for i := range c.nodes {
		data := filepath.Join(dir, fmt.Sprintf("m%d", i+1))
		peer := fmt.Sprintf("127.0.0.1:%d", port(i, 1))
		client := fmt.Sprintf("127.0.0.1:%d", port(i, 0))
		var args []string
		if c.system == "etcd" {
			args = []string{
				"--name", fmt.Sprintf("m%d", i+1), "--data-dir", data,
				"--listen-client-urls", "http://" + client, "--advertise-client-urls", "http://" + client,
				"--listen-peer-urls", "http://" + peer, "--initial-advertise-peer-urls", "http://" + peer,
				"--initial-cluster", strings.Join(peers, ","), "--initial-cluster-state", "new",
				"--log-level", "warn", "--quota-backend-bytes", "8589934592",
			}
		} else {
			args = []string{
				"--id", fmt.Sprint(i + 1), "--data-dir", data,
				"--client-addr", client, "--peer-addr", peer, "--peers", strings.Join(peers, ","),
			}
			if c.profile != "" || c.trace != "" {
				addr := fmt.Sprintf("127.0.0.1:%d", port(i, 2))
				args = append(args, "--pprof-addr", addr)
				cl.pprof = append(cl.pprof, "http://"+addr)
			}
		}
		lf, err := os.Create(filepath.Join(dir, fmt.Sprintf("m%d.log", i+1)))
		if err != nil {
			cl.stop()
			return nil, err
		}
		cl.logs = append(cl.logs, lf)
		cl.cmds = append(cl.cmds, newCmd(c.bin, append(args, c.args...), lf))
	}
	if c.syncs {
		cl.syncs = &syncCounter{}
		if err := cl.syncs.start(cl.cmds); err != nil {
			cl.stop()
			return nil, err
		}
		return cl, nil
	}
	for _, cmd := range cl.cmds {
		if err := cmd.Start(); err != nil {
			cl.stop()
			return nil, err
		}
	}
	return cl, nil
}

func (cl *cluster) stop() {
	cl.stopped.Do(func() {
		for _, cmd := range cl.cmds {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
		}
		for _, cmd := range cl.cmds {
			_ = cmd.Wait()
		}
		for _, f := range cl.logs {
			_ = f.Close()
		}
	})
}

// keepLogs copies what the members have logged to files that stay after the run.
func (cl *cluster) keepLogs(prefix string) {
	for i, f := range cl.logs {
		b, err := os.ReadFile(f.Name())
		if err == nil {
			err = os.WriteFile(fmt.Sprintf("%s-m%d.log", prefix, i+1), b, 0o644)
		}
		if err != nil {
			log.Printf("log of member %d: %v", i+1, err)
		}
	}
}

// waitReady waits until every member answers a linearizable read.
func (cl *cluster) waitReady(ctx context.Context, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for i := range cl.urls {
		for {
			k, err := dial(cl.system, cl.urls[i:i+1], 1)
			if err == nil {
				rctx, rcancel := context.WithTimeout(ctx, time.Second)
				err = k.client(0).get(rctx, "ready")
				rcancel()
				k.close()
				if err == nil {
					break
				}
			}
			if ctx.Err() != nil {
				return fmt.Errorf("member %d is not ready: %w%s", i+1, err, cl.tail(i))
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return nil
}

// dead says which members do not run any more, and why.
func (cl *cluster) dead() string {
	time.Sleep(100 * time.Millisecond) // the error can come before the end of the process
	var out string
	for i, cmd := range cl.cmds {
		var ws syscall.WaitStatus
		if pid, _ := syscall.Wait4(cmd.Process.Pid, &ws, syscall.WNOHANG, nil); pid == cmd.Process.Pid {
			out += fmt.Sprintf("\nmember %d ended (exit code %d, signal %d): %s", i+1, ws.ExitStatus(), ws.Signal(), cl.tail(i))
		}
	}
	return out
}

func (cl *cluster) tail(i int) string {
	b, _ := os.ReadFile(cl.logs[i].Name())
	if len(b) > 2000 {
		b = b[len(b)-2000:]
	}
	return "\n" + string(b)
}

// saveProfiles collects a CPU profile of every member for d.
func (cl *cluster) saveProfiles(dir, name string, d time.Duration) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i, u := range cl.pprof {
		wg.Go(func() {
			resp, err := http.Get(fmt.Sprintf("%s/debug/pprof/profile?seconds=%d", u, max(1, int(d.Seconds()))))
			if err != nil {
				return
			}
			defer resp.Body.Close()
			f, err := os.Create(filepath.Join(dir, fmt.Sprintf("%s-m%d.pb.gz", name, i+1)))
			if err != nil {
				return
			}
			defer f.Close()
			_, _ = io.Copy(f, resp.Body)
		})
	}
	return &wg
}
