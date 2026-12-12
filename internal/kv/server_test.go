package kv

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
)

type fakeBackend struct {
	data       map[string]string
	err        error // returned by every call that can fail
	ready      bool
	partition  []uint64
	healed     bool
	added      memberReq
	removed    uint64
	transferTo uint64
}

func (f *fakeBackend) Put(_ context.Context, k, v string) error {
	if f.err != nil {
		return f.err
	}
	f.data[k] = v
	return nil
}

func (f *fakeBackend) Get(_ context.Context, k string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	v, ok := f.data[k]
	if !ok {
		return "", ErrNotFound
	}
	return v, nil
}

func (f *fakeBackend) CAS(_ context.Context, k, old, nv string) (bool, string, error) {
	if f.err != nil {
		return false, "", f.err
	}
	if f.data[k] != old {
		return false, f.data[k], nil
	}
	f.data[k] = nv
	return true, nv, nil
}

func (f *fakeBackend) Status() Status {
	return Status{ID: 1, Leader: 2, Term: 3, Commit: 4, Applied: 4, Members: []Member{{ID: 1, PeerURL: "http://a"}}}
}
func (f *fakeBackend) Ready() bool { return f.ready }
func (f *fakeBackend) AddMember(_ context.Context, id uint64, u string) error {
	f.added = memberReq{ID: id, PeerURL: u}
	return f.err
}
func (f *fakeBackend) RemoveMember(_ context.Context, id uint64) error {
	f.removed = id
	return f.err
}
func (f *fakeBackend) TransferLeader(_ context.Context, to uint64) error {
	f.transferTo = to
	return f.err
}
func (f *fakeBackend) Partition(ids []uint64) { f.partition = ids }
func (f *fakeBackend) Heal()                  { f.healed = true }

func TestHandlers(t *testing.T) {
	tests := []struct {
		name     string
		method   string
		path     string
		body     string
		data     map[string]string
		err      error
		ready    bool
		wantCode int
		wantBody string // substring
		check    func(t *testing.T, f *fakeBackend)
	}{
		{name: "put", method: "PUT", path: "/kv/a", body: `{"value":"1"}`, wantCode: 200, wantBody: `"value":"1"`,
			check: func(t *testing.T, f *fakeBackend) {
				if f.data["a"] != "1" {
					t.Errorf("data = %v", f.data)
				}
			}},
		{name: "put escaped key", method: "PUT", path: "/kv/a%2Fb", body: `{"value":"1"}`, wantCode: 200, wantBody: `"key":"a/b"`},
		{name: "put bad json", method: "PUT", path: "/kv/a", body: `{"value":`, wantCode: 400, wantBody: "bad request"},
		{name: "put unknown field", method: "PUT", path: "/kv/a", body: `{"val":"1"}`, wantCode: 400},
		{name: "put timeout", method: "PUT", path: "/kv/a", body: `{"value":"1"}`, err: ErrTimeout, wantCode: 504, wantBody: "outcome unknown"},
		{name: "put dropped", method: "PUT", path: "/kv/a", body: `{"value":"1"}`, err: ErrDropped, wantCode: 503, wantBody: `"applied":false`},
		{name: "put stopped", method: "PUT", path: "/kv/a", body: `{"value":"1"}`, err: ErrStopped, wantCode: 503},
		{name: "put other error", method: "PUT", path: "/kv/a", body: `{"value":"1"}`, err: errors.New("disk"), wantCode: 500},
		{name: "get", method: "GET", path: "/kv/a", data: map[string]string{"a": "x"}, wantCode: 200, wantBody: `{"key":"a","value":"x"}`},
		{name: "get missing", method: "GET", path: "/kv/a", wantCode: 404},
		{name: "get timeout", method: "GET", path: "/kv/a", err: ErrTimeout, wantCode: 504},
		{name: "wrong method", method: "DELETE", path: "/kv/a", wantCode: 405},
		{name: "cas ok", method: "POST", path: "/kv/a/cas", body: `{"old":"x","new":"y"}`, data: map[string]string{"a": "x"}, wantCode: 200, wantBody: `{"ok":true,"value":"y"}`},
		{name: "cas conflict", method: "POST", path: "/kv/a/cas", body: `{"old":"q","new":"y"}`, data: map[string]string{"a": "x"}, wantCode: 409, wantBody: `{"ok":false,"value":"x"}`},
		{name: "cas bad body", method: "POST", path: "/kv/a/cas", body: `[]`, wantCode: 400},
		{name: "cas error", method: "POST", path: "/kv/a/cas", body: `{"old":"","new":"y"}`, err: ErrTimeout, wantCode: 504},
		{name: "status", method: "GET", path: "/status", wantCode: 200, wantBody: `"leader":2`},
		{name: "member add", method: "POST", path: "/members/add", body: `{"id":4,"peer_url":"http://d:2380"}`, wantCode: 200,
			check: func(t *testing.T, f *fakeBackend) {
				if f.added != (memberReq{ID: 4, PeerURL: "http://d:2380"}) {
					t.Errorf("added = %+v", f.added)
				}
			}},
		{name: "member add invalid", method: "POST", path: "/members/add", body: `{"id":0}`, err: ErrInvalid, wantCode: 400},
		{name: "member add bad body", method: "POST", path: "/members/add", body: `x`, wantCode: 400},
		{name: "member remove", method: "POST", path: "/members/remove", body: `{"id":3}`, wantCode: 200,
			check: func(t *testing.T, f *fakeBackend) {
				if f.removed != 3 {
					t.Errorf("removed = %d", f.removed)
				}
			}},
		{name: "member remove error", method: "POST", path: "/members/remove", body: `{"id":3}`, err: ErrTimeout, wantCode: 504},
		{name: "member remove bad body", method: "POST", path: "/members/remove", body: `x`, wantCode: 400},
		{name: "transfer", method: "POST", path: "/leader/transfer", body: `{"to":2}`, wantCode: 200,
			check: func(t *testing.T, f *fakeBackend) {
				if f.transferTo != 2 {
					t.Errorf("to = %d", f.transferTo)
				}
			}},
		{name: "transfer error", method: "POST", path: "/leader/transfer", body: `{"to":9}`, err: ErrInvalid, wantCode: 400},
		{name: "transfer bad body", method: "POST", path: "/leader/transfer", body: `x`, wantCode: 400},
		{name: "partition", method: "POST", path: "/admin/partition", body: `{"drop_peers":[2,3]}`, wantCode: 200,
			check: func(t *testing.T, f *fakeBackend) {
				if len(f.partition) != 2 || f.partition[0] != 2 || f.partition[1] != 3 {
					t.Errorf("partition = %v", f.partition)
				}
			}},
		{name: "partition bad body", method: "POST", path: "/admin/partition", body: `x`, wantCode: 400},
		{name: "heal", method: "POST", path: "/admin/heal", wantCode: 200,
			check: func(t *testing.T, f *fakeBackend) {
				if !f.healed {
					t.Error("not healed")
				}
			}},
		{name: "healthz", method: "GET", path: "/healthz", wantCode: 200, wantBody: "ok"},
		{name: "readyz ready", method: "GET", path: "/readyz", ready: true, wantCode: 200, wantBody: "ready"},
		{name: "readyz not ready", method: "GET", path: "/readyz", wantCode: 503, wantBody: "not ready"},
		{name: "metrics", method: "GET", path: "/metrics", wantCode: 200, wantBody: "keel_kv_is_leader"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeBackend{data: map[string]string{}, err: tc.err, ready: tc.ready}
			for k, v := range tc.data {
				f.data[k] = v
			}
			m := newMetrics(false)
			h := NewHandler(f, m)
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("code = %d, want %d; body %s", rec.Code, tc.wantCode, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Errorf("body %q does not contain %q", rec.Body.String(), tc.wantBody)
			}
			if tc.check != nil {
				tc.check(t, f)
			}
		})
	}
}

func TestRequestMetrics(t *testing.T) {
	f := &fakeBackend{data: map[string]string{"a": "1"}}
	m := newMetrics(false)
	h := NewHandler(f, m)
	for _, p := range []string{"/kv/a", "/kv/a", "/kv/b", "/nope"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", p, nil))
	}
	if got := testutil.ToFloat64(m.requests.WithLabelValues("GET /kv/{key}", "200")); got != 2 {
		t.Errorf("200 count = %v", got)
	}
	if got := testutil.ToFloat64(m.requests.WithLabelValues("GET /kv/{key}", "404")); got != 1 {
		t.Errorf("404 count = %v", got)
	}
	if got := testutil.ToFloat64(m.requests.WithLabelValues("unmatched", "404")); got != 1 {
		t.Errorf("unmatched count = %v", got)
	}
	// The duration histogram counts every request by route.
	if got := testutil.CollectAndCount(m.requestLatency); got != 2 {
		t.Errorf("latency series = %d, want 2 (one per route)", got)
	}
	var mf dto.Metric
	if err := m.requestLatency.WithLabelValues("GET /kv/{key}").(prometheus.Metric).Write(&mf); err != nil {
		t.Fatal(err)
	}
	if n := mf.GetHistogram().GetSampleCount(); n != 3 {
		t.Errorf("latency samples for GET /kv/{key} = %d, want 3", n)
	}
	if s := mf.GetHistogram().GetSampleSum(); s <= 0 || s > 5 {
		t.Errorf("latency sum = %v s", s)
	}
	// Without metrics the handler still works.
	rec := httptest.NewRecorder()
	NewHandler(f, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/kv/a", nil))
	var out KVResp
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Value != "1" {
		t.Fatalf("no-metrics handler: %v %+v", err, out)
	}
	if rec := httptest.NewRecorder(); true {
		NewHandler(f, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("metrics without registry = %d", rec.Code)
		}
	}
}

func TestErrStatus(t *testing.T) {
	tests := []struct {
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
	}
	for _, tc := range tests {
		code, applied := errStatus(tc.err)
		if code != tc.code || (applied != nil && !*applied) != tc.notApplied {
			t.Errorf("%v: code %d applied %v", tc.err, code, applied)
		}
	}
}

func TestCrashEndpoint(t *testing.T) {
	f := &fakeBackend{data: map[string]string{}}
	// Without a crash function the route does not exist.
	rec := httptest.NewRecorder()
	NewHandler(f, nil).ServeHTTP(rec, httptest.NewRequest("POST", "/admin/crash", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("crash without --allow-crash = %d, want 404", rec.Code)
	}
	called := make(chan struct{})
	h := newHandler(f, newMetrics(false), func() { close(called) })
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/admin/crash", nil))
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"crashing":true`) {
		t.Fatalf("crash = %d %s", rec.Code, rec.Body.String())
	}
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("crash function not called")
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/admin/crash", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET crash = %d", rec.Code)
	}
}
