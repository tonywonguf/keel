package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
)

func simDisks(n uint64) map[uint64]*disk.Sim {
	disks := map[uint64]*disk.Sim{}
	for id := uint64(1); id <= n; id++ {
		disks[id] = disk.NewSim()
	}
	return disks
}

// call sends one request to the handler of a node.
func call(n *Node, method, path, body string, header ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	rec := httptest.NewRecorder()
	n.clientSrv.Handler.ServeHTTP(rec, req)
	return rec
}

func TestHandlers(t *testing.T) {
	c := newTestClusterOn(t, 1, lsm.Options{}, simDisks(1))
	n := c.node(c.waitLeader())
	waitFor(t, "ready node", n.Ready)
	const raw = "application/octet-stream"
	long := strings.Repeat("k", maxKey)
	// In order: later cases use what earlier ones wrote.
	for _, tc := range []struct {
		name, method, path, body string
		header                   []string
		code                     int
		want                     string // part of the body
	}{
		{"put", "PUT", "/kv/a", `{"value":"1"}`, nil, 200, `{"key":"a","value":"1"}`},
		{"get", "GET", "/kv/a", "", nil, 200, `{"key":"a","value":"1"}`},
		{"put escaped key", "PUT", "/kv/a%2Fb", `{"value":"2"}`, nil, 200, `"key":"a/b"`},
		{"get escaped key", "GET", "/kv/a%2Fb", "", nil, 200, `"value":"2"`},
		{"put bad json", "PUT", "/kv/a", `{"value":`, nil, 400, `"applied":false`},
		{"put unknown field", "PUT", "/kv/a", `{"val":"1"}`, nil, 400, "unknown field"},
		{"put bytes as text", "PUT", "/kv/a", "{\"value\":\"\xff\"}", nil, 400, "not UTF-8"},
		{"put too much", "PUT", "/kv/a", `{"value":"` + strings.Repeat("v", maxBody) + `"}`, nil, 400, "too large"},
		{"put bytes", "PUT", "/kv/b", "\xff\x00", []string{"Content-Type", raw}, 204, ""},
		{"put too many bytes", "PUT", "/kv/b", strings.Repeat("v", maxBody+1), []string{"Content-Type", raw}, 400, "too large"},
		{"get bytes", "GET", "/kv/b", "", []string{"Accept", raw}, 200, "\xff\x00"},
		{"get bytes as json", "GET", "/kv/b", "", nil, 200, `{"key":"b","value":"","bytes":"/wA="}`},
		{"get missing", "GET", "/kv/zz", "", nil, 404, "not found"},
		{"longest key", "PUT", "/kv/" + long, `{"value":"1"}`, nil, 200, ""},
		{"key too long", "PUT", "/kv/" + long + "k", `{"value":"1"}`, nil, 400, "1024 bytes"},
		{"delete the longest key", "DELETE", "/kv/" + long, "", nil, 200, ""},
		{"get after delete", "GET", "/kv/" + long, "", nil, 404, ""},
		{"delete missing", "DELETE", "/kv/zz", "", nil, 200, `"key":"zz"`},
		{"cas", "POST", "/kv/a/cas", `{"old":"1","new":"3"}`, nil, 200, `{"ok":true,"key":"a","value":"3"}`},
		{"cas with another value", "POST", "/kv/a/cas", `{"old":"1","new":"4"}`, nil, 409, `{"ok":false,"key":"a","value":"3"}`},
		{"cas on a missing key", "POST", "/kv/new/cas", `{"old":"","new":"4"}`, nil, 200, `"ok":true`},
		{"cas bad body", "POST", "/kv/a/cas", `[]`, nil, 400, ""},
		{"range", "GET", "/kv?start=a/&end=n", "", nil, 200, `{"pairs":[{"key":"a/b","value":"2"},{"key":"b","value":"","bytes":"/wA="}]}`},
		{"range with a next page", "GET", "/kv?limit=1", "", nil, 200, `"next":"a/b"`},
		{"range without pairs", "GET", "/kv?start=x", "", nil, 200, `{"pairs":[]}`},
		{"range limit 0", "GET", "/kv?limit=0", "", nil, 400, "limit"},
		{"range limit too high", "GET", "/kv?limit=1001", "", nil, 400, "limit"},
		{"range limit no number", "GET", "/kv?limit=x", "", nil, 400, "limit"},
		{"status", "GET", "/status", "", nil, 200, `"leader":1`},
		{"add without url", "POST", "/members/add", `{"id":4}`, nil, 400, "required"},
		{"add an existing one", "POST", "/members/add", `{"id":1,"peer_url":"http://x"}`, nil, 400, "has this id"},
		{"add bad body", "POST", "/members/add", `x`, nil, 400, ""},
		{"add a learner", "POST", "/members/add", `{"id":4,"peer_url":"http://127.0.0.1:1","learner":true}`, nil, 200, `{"id":4,"peer_url":"http://127.0.0.1:1","learner":true}`},
		{"promote a learner that is behind", "POST", "/members/promote", `{"id":4}`, nil, 400, "behind"},
		{"promote a voter", "POST", "/members/promote", `{"id":1}`, nil, 400, "not a learner"},
		{"promote bad body", "POST", "/members/promote", `x`, nil, 400, ""},
		{"transfer to a learner", "POST", "/leader/transfer", `{"to":4}`, nil, 400, "voting"},
		{"remove", "POST", "/members/remove", `{"id":4}`, nil, 200, `"members":[{"id":1,`},
		{"remove it again", "POST", "/members/remove", `{"id":4}`, nil, 400, "not a member"},
		{"use its id again", "POST", "/members/add", `{"id":4,"peer_url":"http://x"}`, nil, 400, "not possible"},
		{"remove the last one", "POST", "/members/remove", `{"id":1}`, nil, 400, "not possible"},
		{"remove bad body", "POST", "/members/remove", `x`, nil, 400, ""},
		{"transfer to itself", "POST", "/leader/transfer", `{"to":1}`, nil, 200, ""},
		{"transfer to a stranger", "POST", "/leader/transfer", `{"to":9}`, nil, 400, "voting"},
		{"transfer bad body", "POST", "/leader/transfer", `x`, nil, 400, ""},
		{"partition", "POST", "/admin/partition", `{"drop_peers":[3,2]}`, nil, 200, `"partitioned":[2,3]`},
		{"partition bad body", "POST", "/admin/partition", `x`, nil, 400, ""},
		{"heal", "POST", "/admin/heal", "", nil, 200, `"id":1`},
		{"healthz", "GET", "/healthz", "", nil, 200, "ok"},
		{"readyz", "GET", "/readyz", "", nil, 200, "ready"},
		{"metrics", "GET", "/metrics", "", nil, 200, "keel_kv_is_leader 1"},
		{"metrics count the leaders", "GET", "/metrics", "", nil, 200, "keel_kv_leader_changes_total 1\n"},
		{"metrics count the writes that succeed", "GET", "/metrics", "", nil, 200, "keel_kv_proposal_duration_seconds_count 9\n"},
		{"crash is off", "POST", "/admin/crash", "", nil, 404, ""},
		{"wrong method", "PATCH", "/kv/a", "", nil, 405, ""},
	} {
		rec := call(n, tc.method, tc.path, tc.body, tc.header...)
		if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.want) {
			t.Errorf("%s: %d %.200s, want %d with %s", tc.name, rec.Code, rec.Body, tc.code, tc.want)
		}
	}
	if got := testutil.ToFloat64(n.metric.requests.WithLabelValues("GET /kv/{key}", "404")); got != 2 {
		t.Errorf("counted %v answers 404, want 2", got)
	}
	if got := testutil.CollectAndCount(n.metric.requestLatency); got < 10 {
		t.Errorf("latency of %d routes", got)
	}
	if err := n.Stop(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range [][3]string{{"PUT", "/kv/a", `{"value":"1"}`}, {"GET", "/kv/a", ""}, {"GET", "/kv", ""}, {"GET", "/readyz", ""}} {
		rec := call(n, tc[0], tc[1], tc[2])
		if rec.Code != http.StatusServiceUnavailable || strings.Contains(rec.Body.String(), "applied") {
			t.Errorf("%s %s on a stopped node: %d %s", tc[0], tc[1], rec.Code, rec.Body)
		}
	}
}

// Without a leader a write never gets to raft, so the answer can say that it
// did not happen.
func TestNoLeader(t *testing.T) {
	c := newTestClusterOn(t, 3, lsm.Options{}, simDisks(3))
	lead := c.waitLeader()
	for _, id := range c.live() {
		if id != lead {
			c.kill(id)
		}
	}
	n := c.node(lead)
	waitFor(t, "end of the leader", func() bool { return n.Status().Leader == 0 })
	if rec := call(n, "PUT", "/kv/a", `{"value":"1"}`); rec.Code != 503 || !strings.Contains(rec.Body.String(), `"applied":false`) {
		t.Errorf("put: %d %s", rec.Code, rec.Body)
	}
	if rec := call(n, "GET", "/kv/a", ""); rec.Code != 504 {
		t.Errorf("get: %d %s", rec.Code, rec.Body)
	}
	if rec := call(n, "GET", "/readyz", ""); rec.Code != 503 {
		t.Errorf("readyz: %d", rec.Code)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := n.TransferLeader(ctx, otherThan([]uint64{1, 2, 3}, lead)); !errors.Is(err, ErrTimeout) {
		t.Errorf("transfer: %v", err)
	}
}

func TestErrStatus(t *testing.T) {
	for _, tc := range []struct {
		err        error
		code       int
		notApplied bool
	}{
		{ErrNotFound, 404, false},
		{ErrInvalid, 400, true},
		{ErrDropped, 503, true},
		{ErrTimeout, 504, false},
		{ErrStopped, 503, false},
		{errors.New("x"), 500, false},
	} {
		code, applied := errStatus(fmt.Errorf("more: %w", tc.err))
		if code != tc.code || (applied != nil && !*applied) != tc.notApplied {
			t.Errorf("%v: code %d applied %v", tc.err, code, applied)
		}
	}
}

func TestCrashEndpoint(t *testing.T) {
	called := make(chan struct{})
	rec := httptest.NewRecorder()
	newHandler(nil, newMetrics(false), func() { close(called) }).ServeHTTP(rec, httptest.NewRequest("POST", "/admin/crash", nil))
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"crashing":true`) {
		t.Errorf("crash = %d %s", rec.Code, rec.Body)
	}
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Error("crash function not called")
	}
}

// A page ends at the limit or at about 1 MiB, and the next one goes on there.
func TestRangePages(t *testing.T) {
	c := newTestClusterOn(t, 1, lsm.Options{MemtableSize: 1 << 20}, simDisks(1))
	cl, ctx := c.client(c.waitLeader()), ctxT(t, 30*time.Second)
	big := strings.Repeat("v", 300<<10)
	var want []string
	for i := range 20 {
		k := fmt.Sprintf("k%02d", i)
		want = append(want, k)
		if err := cl.Put(ctx, k, big); err != nil {
			t.Fatal(err)
		}
	}
	for limit, pages := range map[int]int{1000: 5, 3: 7} {
		var got []string
		start, n := "", 0
		for next := "x"; next != ""; start = next {
			var page [][2]string
			var err error
			if page, next, err = cl.Range(ctx, start, "", limit); err != nil {
				t.Fatal(err)
			}
			for _, p := range page {
				if p[1] != big {
					t.Errorf("wrong value of %s", p[0])
				}
				got = append(got, p[0])
			}
			n++
		}
		if !slices.Equal(got, want) || n != pages {
			t.Errorf("limit %d: %d pages with %v, want %d pages with %v", limit, n, got, pages, want)
		}
	}
	page, next, err := cl.Range(ctx, "k03", "k05", 10)
	if err != nil || next != "" || len(page) != 2 || page[1][0] != "k04" {
		t.Errorf("k03 to k05: %d pairs, next %q, %v", len(page), next, err)
	}
}

// All bytes survive all layers.
func TestRawBytes(t *testing.T) {
	c := newTestClusterOn(t, 3, lsm.Options{}, simDisks(3))
	c.waitLeader()
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	url := c.client(1).BaseURL + "/kv/bytes"
	do := func(method, name, value string, body io.Reader) *http.Response {
		req, _ := http.NewRequest(method, url, body)
		req.Header.Set(name, value)
		resp, err := c.hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}
	if resp := do("PUT", "Content-Type", bytesType, bytes.NewReader(all)); resp.StatusCode != 204 {
		t.Fatal(resp.Status)
	}
	if got, err := io.ReadAll(do("GET", "Accept", bytesType, nil).Body); err != nil || !bytes.Equal(got, all) {
		t.Errorf("got %q, %v", got, err)
	}
	if got, err := c.client(2).Get(ctxT(t, 5*time.Second), "bytes"); err != nil || got != string(all) {
		t.Errorf("client got %q, %v", got, err)
	}
	ctx := ctxT(t, 5*time.Second)
	if err := c.client(3).Delete(ctx, "bytes"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.client(1).Get(ctx, "bytes"); !errors.Is(err, ErrNotFound) {
		t.Errorf("after the delete: %v", err)
	}
}
