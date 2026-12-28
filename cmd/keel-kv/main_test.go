package main

import (
	"bufio"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// With this variable the test binary is keel-kv itself.
const runMain = "KEEL_KV_TEST_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMain) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// process is a real keel-kv process with one member.
type process struct {
	*exec.Cmd
	lines chan string
}

func startProcess(t *testing.T, dir string) *process {
	t.Helper()
	p := &process{exec.Command(os.Args[0], "--id=1", "--peers=1=http://127.0.0.1:1", "--data-dir="+dir,
		"--client-addr=127.0.0.1:0", "--peer-addr=127.0.0.1:0", "--tick=10ms"), make(chan string, 1000)}
	p.Env = append(os.Environ(), runMain+"=1")
	out, err := p.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Process.Kill(); _ = p.Wait() })
	go func() {
		for sc := bufio.NewScanner(out); sc.Scan(); {
			p.lines <- sc.Text()
		}
		close(p.lines)
	}()
	return p
}

// line returns the first log line that contains text.
func (p *process) line(t *testing.T, text string, wait time.Duration) (string, bool) {
	t.Helper()
	end := time.After(wait)
	for {
		select {
		case l, ok := <-p.lines:
			if !ok {
				return "", false
			}
			if strings.Contains(l, text) {
				return l, true
			}
		case <-end:
			return "", false
		}
	}
}

// url waits until the process serves clients and returns its address.
func (p *process) url(t *testing.T) string {
	t.Helper()
	l, ok := p.line(t, ": client http://", 10*time.Second)
	if !ok {
		t.Fatal("the process does not serve")
	}
	_, rest, _ := strings.Cut(l, ": client ")
	u, _, _ := strings.Cut(rest, ",")
	return u
}

func (p *process) do(t *testing.T, method, url, body string) string {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		req, err := http.NewRequest(method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode < 300 {
				return string(b)
			}
		}
		if time.Now().After(end) {
			t.Fatalf("%s %s: %v %v", method, url, resp, err)
		}
	}
}

// Kubernetes can start the new pod of a member while the old container still
// runs, on the same volume. Two processes that write one log destroy it.
func TestOneProcessForEachDataDir(t *testing.T) {
	dir := t.TempDir()
	a := startProcess(t, dir)
	key := a.url(t) + "/kv/k"
	a.do(t, http.MethodPut, key, `{"value":"v1"}`)

	b := startProcess(t, dir)
	if l, ok := b.line(t, ": client http://", time.Second); ok {
		t.Fatalf("a second process uses the same data directory: %s", l)
	}
	a.do(t, http.MethodPut, key, `{"value":"v2"}`)
	if err := a.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if got := b.do(t, http.MethodGet, b.url(t)+"/kv/k", ""); !strings.Contains(got, "v2") {
		t.Errorf("after the first process died, the second one reads %q", got)
	}
}

func TestMemoryLimit(t *testing.T) {
	for name, tc := range map[string]struct {
		self, file, max string
		want            int64
	}{
		"container":       {"0::/\n", "memory.max", "536870912\n", 512 << 20},
		"systemd scope":   {"0::/user.slice/x.scope\n", "user.slice/x.scope/memory.max", "1000\n", 1000},
		"no limit":        {"0::/\n", "memory.max", "max\n", 0},
		"old groups":      {"5:memory:/x\n1:cpu:/\n", "other", "7\n", 0},
		"another group":   {"0::/a\n", "b/memory.max", "7\n", 0},
		"both kinds, new": {"5:memory:/x\n0::/y\n", "y/memory.max", "7\n", 7},
	} {
		root := t.TempDir()
		self := filepath.Join(root, "self")
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, tc.file)), 0o755); err != nil {
			t.Fatal(err)
		}
		for path, content := range map[string]string{self: tc.self, filepath.Join(root, tc.file): tc.max} {
			if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if got := memoryLimit(self, root); got != tc.want {
			t.Errorf("%s: %d, want %d", name, got, tc.want)
		}
	}
	if got := memoryLimit("/does/not/exist", t.TempDir()); got != 0 {
		t.Errorf("no file: %d", got)
	}
}

func TestParsePeers(t *testing.T) {
	tests := []struct {
		in      string
		want    map[uint64]string
		wantErr bool
	}{
		{"1=http://a:2380", map[uint64]string{1: "http://a:2380"}, false},
		{"1=http://a:2380, 2=http://b:2380,", map[uint64]string{1: "http://a:2380", 2: "http://b:2380"}, false},
		{"", nil, true},
		{"1", nil, true},
		{"1=", nil, true},
		{"x=http://a", nil, true},
		{"0=http://a", nil, true},
		{"1=http://a,1=http://b", nil, true},
	}
	for _, tc := range tests {
		got, err := parsePeers(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("%q: err = %v", tc.in, err)
			continue
		}
		if !tc.wantErr && !maps.Equal(got, tc.want) {
			t.Errorf("%q = %v, want %v", tc.in, got, tc.want)
		}
	}
}
