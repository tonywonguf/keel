package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/anishathalye/porcupine"
	"github.com/tonywonguf/keel/internal/history"
	"github.com/tonywonguf/keel/internal/kvclient"
	"github.com/tonywonguf/keel/internal/store"
)

func msd(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestPercentile(t *testing.T) {
	var s []time.Duration
	for i := 1; i <= 100; i++ {
		s = append(s, msd(i))
	}
	for _, c := range []struct {
		p    float64
		want time.Duration
	}{{50, msd(50)}, {90, msd(90)}, {99, msd(99)}, {100, msd(100)}, {0.5, msd(1)}, {1, msd(1)}, {50.5, msd(51)}} {
		if got := Percentile(s, c.p); got != c.want {
			t.Errorf("p%v = %v, want %v", c.p, got, c.want)
		}
	}
	if Percentile(nil, 50) != 0 {
		t.Error("empty percentile not 0")
	}
	three := []time.Duration{msd(10), msd(20), msd(30)}
	if got := Percentile(three, 50); got != msd(20) {
		t.Errorf("p50 of 3 = %v", got)
	}
	if got := Percentile(three, 99); got != msd(30) {
		t.Errorf("p99 of 3 = %v", got)
	}
	if got := Percentile(three, 34); got != msd(20) {
		t.Errorf("p34 of 3 = %v", got)
	}
	if got := Percentile(three, 33); got != msd(10) {
		t.Errorf("p33 of 3 = %v", got)
	}
}

func TestSummarize(t *testing.T) {
	in := []time.Duration{msd(30), msd(10), msd(20), 1500 * time.Microsecond}
	s := Summarize(in)
	if s.N != 4 || s.MinMS != 1.5 || s.MaxMS != 30 || s.P50MS != 10 || s.P90MS != 30 || s.P99MS != 30 {
		t.Fatalf("summary = %+v", s)
	}
	if in[0] != msd(30) {
		t.Fatal("Summarize changed its input")
	}
	if (Summarize(nil) != Summary{}) {
		t.Fatal("empty summary not zero")
	}
}

func TestFirstAckAfter(t *testing.T) {
	evs := []ProbeEvent{
		{Seq: 1, Call: msd(0), Ret: msd(50), OK: true},
		{Seq: 2, Call: msd(10), Ret: msd(900), OK: true}, // before t
		{Seq: 3, Call: msd(100), Ret: msd(400), OK: false},
		{Seq: 4, Call: msd(100), Ret: msd(700), OK: true},
		{Seq: 5, Call: msd(200), Ret: msd(600), OK: true},
		{Seq: 6, Call: msd(300), Ret: msd(650), OK: true},
	}
	got, ok := FirstAckAfter(evs, msd(100))
	if !ok || got != msd(600) {
		t.Fatalf("FirstAckAfter = %v %v, want 600ms", got, ok)
	}
	if got, ok := FirstAckAfter(evs, msd(300)); !ok || got != msd(650) {
		t.Fatalf("a probe called exactly at t must count: %v %v", got, ok)
	}
	if _, ok := FirstAckAfter(evs, msd(301)); ok {
		t.Fatal("found an ack after the last call")
	}
}

func TestLongestGap(t *testing.T) {
	evs := []ProbeEvent{
		{Ret: msd(100), OK: true},
		{Ret: msd(120), OK: true},
		{Ret: msd(500), OK: false},
		{Ret: msd(900), OK: true},
		{Ret: msd(950), OK: true},
		{Ret: msd(5000), OK: true},
	}
	if g := LongestGap(evs, 0, msd(1000)); g != msd(780) {
		t.Fatalf("gap = %v, want 780ms", g)
	}
	if g := LongestGap(evs, msd(120), msd(900)); g != msd(780) {
		t.Fatalf("gap with inclusive bounds = %v", g)
	}
	if g := LongestGap(evs, msd(121), msd(899)); g != 0 {
		t.Fatalf("gap with no acks = %v", g)
	}
}

type fakeStore struct {
	mu    sync.Mutex
	data  map[string]string
	fail  func(key string) error
	delay time.Duration
	calls int
}

func (f *fakeStore) Put(ctx context.Context, key, value string) error {
	f.mu.Lock()
	f.calls++
	fail := f.fail
	f.mu.Unlock()
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if fail != nil {
		if err := fail(key); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data[key] = value
	return nil
}

func (f *fakeStore) Get(_ context.Context, key string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.data[key]
	if !ok {
		return "", store.ErrNotFound
	}
	return v, nil
}

func (f *fakeStore) CAS(_ context.Context, key, old, newV string) (bool, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.data[key] != old {
		return false, f.data[key], nil
	}
	f.data[key] = newV
	return true, newV, nil
}

func TestProberRunAndCheck(t *testing.T) {
	st := &fakeStore{data: map[string]string{}}
	p := &Prober{Client: st, Prefix: "p-", Interval: time.Millisecond, Timeout: time.Second, MaxInFlight: 4, Start: time.Now()}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	p.Run(ctx)
	evs := p.Events()
	if len(evs) < 5 {
		t.Fatalf("only %d probes", len(evs))
	}
	for i, e := range evs {
		if !e.OK || e.Ret < e.Call {
			t.Fatalf("bad event %+v", e)
		}
		if i > 0 && evs[i-1].Call > e.Call {
			t.Fatal("events not sorted by call")
		}
	}
	if evs[0].Seq != 1 {
		t.Fatalf("first probe seq = %d, want 1", evs[0].Seq)
	}
	if p.Key(7) != "p-7" || p.Value(7) != "v7" {
		t.Fatalf("key/value = %s %s", p.Key(7), p.Value(7))
	}
	res := p.CheckAcked(context.Background(), st, 3, 2)
	if res.Checked != len(evs) || len(res.Lost) != 0 || len(res.Errors) != 0 {
		t.Fatalf("check = %+v", res)
	}
	// Lose one write and change another.
	st.mu.Lock()
	delete(st.data, p.Key(evs[0].Seq))
	st.data[p.Key(evs[1].Seq)] = "wrong"
	st.mu.Unlock()
	res = p.CheckAcked(context.Background(), st, 2, 2)
	if len(res.Lost) != 2 {
		t.Fatalf("lost = %v, want 2", res.Lost)
	}
}

func TestProberFailuresAndSkips(t *testing.T) {
	st := &fakeStore{data: map[string]string{}, delay: 30 * time.Millisecond,
		fail: func(string) error { return errors.New("down") }}
	p := &Prober{Client: st, Prefix: "p-", Interval: time.Millisecond, Timeout: time.Second, MaxInFlight: 1, Start: time.Now()}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	p.Run(ctx)
	evs := p.Events()
	if len(evs) == 0 || len(evs) > 3 {
		t.Fatalf("with 1 slot and 30ms writes, %d probes in 50ms", len(evs))
	}
	if p.Skipped() <= 0 {
		t.Fatalf("skipped ticks = %d, want > 0", p.Skipped())
	}
	for _, e := range evs {
		if e.OK {
			t.Fatal("failed write marked ok")
		}
	}
	if res := p.CheckAcked(context.Background(), st, 1, 1); res.Checked != 0 {
		t.Fatalf("unacked probes checked: %+v", res)
	}
}

type errGetter struct{ n int }

func (g *errGetter) Get(context.Context, string) (string, error) {
	g.n++
	return "", errors.New("unavailable")
}

func TestCheckAckedReadErrors(t *testing.T) {
	p := &Prober{Prefix: "p-"}
	p.events = []ProbeEvent{{Seq: 1, OK: true}, {Seq: 2, OK: false}}
	g := &errGetter{}
	res := p.CheckAcked(context.Background(), g, 1, 3)
	if res.Checked != 1 || len(res.Errors) != 1 || len(res.Lost) != 0 || g.n != 3 {
		t.Fatalf("res = %+v, reads = %d", res, g.n)
	}
	if !strings.Contains(res.Errors[0], "p-1") {
		t.Fatalf("error does not name the key: %v", res.Errors)
	}
}

func TestClassify(t *testing.T) {
	no := false
	notApplied := &store.StatusError{Code: 503, Body: store.ErrorResp{Applied: &no}}
	timeout := &store.StatusError{Code: 504}
	refused := fmt.Errorf("dial: %w", syscall.ECONNREFUSED)
	for _, c := range []struct {
		op   string
		err  error
		want Outcome
	}{
		{"put", nil, OutcomeOK},
		{"get", nil, OutcomeOK},
		{"get", timeout, OutcomeFailedRead},
		{"get", refused, OutcomeFailedRead},
		{"put", refused, OutcomeNotSent},
		{"cas", notApplied, OutcomeNotApplied},
		{"put", timeout, OutcomeUnknown},
		{"cas", context.DeadlineExceeded, OutcomeUnknown},
	} {
		if got := Classify(c.op, c.err); got != c.want {
			t.Errorf("Classify(%s, %v) = %v, want %v", c.op, c.err, got, c.want)
		}
	}
}

// flakyStore fails every third write with an unknown or not-applied error.
type flakyStore struct {
	fakeStore
	n int
}

func (f *flakyStore) Put(ctx context.Context, key, value string) error {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	switch n % 6 {
	case 1:
		no := false
		return &store.StatusError{Code: 503, Body: store.ErrorResp{Applied: &no}}
	case 3:
		// Unknown outcome; here the write does happen.
		_ = f.fakeStore.Put(ctx, key, value)
		return &store.StatusError{Code: 504}
	case 5:
		return fmt.Errorf("dial: %w", syscall.ECONNREFUSED)
	}
	return f.fakeStore.Put(ctx, key, value)
}

func TestWorkloadHistoryIsLinearizable(t *testing.T) {
	st := &flakyStore{fakeStore: fakeStore{data: map[string]string{}}}
	rec := history.NewRecorder()
	w := &Workload{Client: st, Rec: rec, Clients: 4, Keys: 3, Prefix: "k", Timeout: time.Second, Seed: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	w.Run(ctx)
	ops := rec.Ops()
	c := history.Count(ops)
	if c.OK["get"] == 0 || c.OK["put"] == 0 || c.OK["cas"] == 0 || c.Unknown["put"] == 0 {
		t.Fatalf("missing op kinds: %+v", c)
	}
	notSent, notApplied, failed := w.Dropped()
	if notSent <= 0 || notApplied <= 0 || failed != 0 {
		t.Fatalf("dropped = %d %d %d", notSent, notApplied, failed)
	}
	for _, op := range ops {
		if !strings.HasPrefix(op.In.Key, "k") || op.In.ClientID < 0 || op.In.ClientID > 3 {
			t.Fatalf("bad op %+v", op)
		}
		if !op.Out.Unknown && op.Return < op.Call {
			t.Fatalf("return before call: %+v", op)
		}
	}
	if res, _ := history.Check(ops, 30*time.Second); res != porcupine.Ok {
		t.Fatalf("workload on a correct store is %v", res)
	}
}

func TestWorkloadPause(t *testing.T) {
	st := &fakeStore{data: map[string]string{}}
	rec := history.NewRecorder()
	w := &Workload{Client: st, Rec: rec, Clients: 1, Keys: 1, Prefix: "k", Timeout: time.Second, Pause: 20 * time.Millisecond, Seed: 2}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	w.Run(ctx)
	if n := len(rec.Ops()); n < 2 || n > 7 {
		t.Fatalf("%d ops in 100ms with a 20ms pause", n)
	}
}

func pod(name string, ready bool) *corev1.Pod {
	st := corev1.ConditionFalse
	if ready {
		st = corev1.ConditionTrue
	}
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.PodStatus{PodIP: "10.0.0.1", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: st}}}}
}

func status(id, leader, term uint64, members ...uint64) *kvclient.Status {
	st := &kvclient.Status{ID: id, Leader: leader, Term: term}
	for _, m := range members {
		st.Members = append(st.Members, kvclient.Member{ID: m, PeerURL: fmt.Sprintf("http://kv-%d.kv-peer.ns.svc:2380", m-1)})
	}
	return st
}

func TestLeaderAndHealthy(t *testing.T) {
	ms := []Member{
		{Ordinal: 0, Pod: pod("kv-0", true), Status: status(1, 2, 5, 1, 2, 3)},
		{Ordinal: 1, Pod: pod("kv-1", true), Status: status(2, 2, 5, 3, 1, 2)},
		{Ordinal: 2, Pod: pod("kv-2", true), Status: status(3, 2, 5, 1, 2, 3)},
	}
	l, ok := Leader(ms)
	if !ok || l.ID() != 2 {
		t.Fatalf("leader = %v %v", l.ID(), ok)
	}
	if ok, why := Healthy(ms, 3); !ok {
		t.Fatalf("not healthy: %s", why)
	}
	if ok, _ := Healthy(ms, 5); ok {
		t.Fatal("healthy with 3 of 5 pods")
	}
	// An old leader in a lower term loses to the new one.
	stale := append([]Member(nil), ms...)
	stale[0].Status = status(1, 1, 4, 1, 2, 3)
	if l, _ := Leader(stale); l.ID() != 2 {
		t.Fatalf("leader with a stale claim = %d", l.ID())
	}
	if ok, why := Healthy(stale, 3); ok || !strings.Contains(why, "follows 1") {
		t.Fatalf("stale follower healthy: %v %s", ok, why)
	}
	late := append([]Member(nil), ms...)
	late[0].Status = status(1, 2, 4, 1, 2, 3) // the same leader in an older term
	if ok, why := Healthy(late, 3); ok || !strings.Contains(why, "follows 2 in term 4") {
		t.Fatalf("follower in an old term: %v %s", ok, why)
	}
	// The leader knows the pod kv-0 as member 1 and not as member 7.
	other := append([]Member(nil), ms...)
	other[0].Status = status(7, 2, 5, 1, 2, 3)
	if ok, why := Healthy(other, 3); ok || !strings.Contains(why, "kv-0 with id 7") {
		t.Fatalf("pod with another id: %v %s", ok, why)
	}
	// Pod names and raft ids are independent.
	grown := append([]Member(nil), ms...)
	grown[2].Status = status(9, 2, 5, 1, 2, 9)
	grown[1].Status = status(2, 2, 5, 1, 2, 9)
	grown[1].Status.Members[2].PeerURL = "http://kv-2.kv-peer.ns.svc:2380"
	if ok, why := Healthy(grown, 3); !ok {
		t.Fatalf("member 9 in pod kv-2: %s", why)
	}
	grown[1].Status.Members[2].Learner = true
	if ok, why := Healthy(grown, 3); ok || !strings.Contains(why, "kv-2 with id 9") {
		t.Fatalf("a learner counts as healthy: %v %s", ok, why)
	}
	if id := (Member{}).ID(); id != 0 {
		t.Fatalf("id of a silent pod = %d", id)
	}
	notReady := append([]Member(nil), ms...)
	notReady[2].Pod = pod("kv-2", false)
	if ok, why := Healthy(notReady, 3); ok || !strings.Contains(why, "not ready") {
		t.Fatalf("not-ready pod: %v %s", ok, why)
	}
	silent := append([]Member(nil), ms...)
	silent[0].Status = nil
	if ok, why := Healthy(silent, 3); ok || !strings.Contains(why, "did not answer") {
		t.Fatalf("silent pod: %v %s", ok, why)
	}
	extra := append([]Member(nil), ms...)
	extra[1].Status = status(2, 2, 5, 1, 2, 3, 4)
	if ok, why := Healthy(extra, 3); ok || !strings.Contains(why, "members") {
		t.Fatalf("extra member: %v %s", ok, why)
	}
	noLeader := []Member{{Ordinal: 0, Pod: pod("kv-0", true), Status: status(1, 0, 3)}}
	if ok, why := Healthy(noLeader, 1); ok || why != "no leader" {
		t.Fatalf("no leader: %v %s", ok, why)
	}
	learner := &kvclient.Status{Members: []kvclient.Member{{ID: 3}, {ID: 1}, {ID: 4, Learner: true}}}
	if ids := MemberIDs(learner); len(ids) != 2 || ids[0] != 1 || ids[1] != 3 {
		t.Fatalf("member ids = %v", ids)
	}
}

func TestOrdinalAndReady(t *testing.T) {
	for _, c := range []struct {
		pod  string
		ord  int32
		okay bool
	}{{"kv-0", 0, true}, {"kv-12", 12, true}, {"kv-x", 0, false}, {"other-1", 0, false}, {"kv--1", 0, false}} {
		ord, ok := Ordinal("kv", c.pod)
		if ord != c.ord || ok != c.okay {
			t.Errorf("Ordinal(%s) = %d %v", c.pod, ord, ok)
		}
	}
	if !PodReady(pod("a", true)) || PodReady(pod("a", false)) || PodReady(&corev1.Pod{}) {
		t.Fatal("PodReady wrong")
	}
}

func TestClusterStatusAndWaitLeader(t *testing.T) {
	var mu sync.Mutex
	leader := uint64(0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		l := leader
		mu.Unlock()
		fmt.Fprintf(w, `{"id":2,"leader":%d,"term":7,"members":[{"id":1},{"id":2},{"id":3}]}`, l)
	}))
	defer srv.Close()
	c := &Cluster{Namespace: "ns", Name: "kv", HTTP: srv.Client()}
	if got := c.ServiceURL(); got != "http://kv.ns.svc:8080" {
		t.Fatalf("service url = %s", got)
	}
	st, err := c.Status(context.Background(), srv.URL)
	if err != nil || st.ID != 2 || st.Term != 7 || len(st.Members) != 3 {
		t.Fatalf("status = %+v %v", st, err)
	}
	if _, err := c.Status(context.Background(), srv.URL+"/nope"); err == nil {
		t.Fatal("404 status accepted")
	}
	m := Member{Ordinal: 1, Pod: pod("kv-1", true)}
	if m.URL() != "http://10.0.0.1:8080" {
		t.Fatalf("member url = %s", m.URL())
	}
	// Point the member at the test server by its host:port.
	host := strings.TrimPrefix(srv.URL, "http://")
	ip, port, _ := strings.Cut(host, ":")
	if port != "8080" {
		// WaitLeader uses m.URL(), which has port 8080; test through a
		// transport that rewrites the address instead.
		c.HTTP = &http.Client{Transport: rewrite{to: host}}
	}
	m.Pod.Status.PodIP = ip
	go func() {
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		leader = 2
		mu.Unlock()
	}()
	id, err := c.WaitLeader(context.Background(), []Member{m}, 1, 6, 2*time.Second)
	if err != nil || id != 2 {
		t.Fatalf("WaitLeader = %d %v", id, err)
	}
	if _, err := c.WaitLeader(context.Background(), []Member{m}, 1, 7, 100*time.Millisecond); err == nil {
		t.Fatal("WaitLeader accepted a leader in a term that is not newer")
	}
	if _, err := c.WaitLeader(context.Background(), []Member{m}, 2, 0, 100*time.Millisecond); err == nil {
		t.Fatal("WaitLeader accepted the excluded member")
	}
	if id, err := c.WaitLeader(context.Background(), []Member{m}, 0, 6, 2*time.Second); err != nil || id != 2 {
		t.Fatalf("WaitLeader with no excluded member = %d %v", id, err)
	}
}

type rewrite struct{ to string }

func (r rewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.URL.Host = r.to
	return http.DefaultTransport.RoundTrip(req)
}

// TestWorkloadSingleClientCASSucceeds: a client alone on a correct store
// always knows the current value (from its reads and writes), so every cas
// succeeds.
func TestWorkloadSingleClientCASSucceeds(t *testing.T) {
	st := &fakeStore{data: map[string]string{}}
	rec := history.NewRecorder()
	w := &Workload{Client: st, Rec: rec, Clients: 1, Keys: 2, Prefix: "k", Timeout: time.Second, Seed: 3}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	w.Run(ctx)
	cas := 0
	for _, op := range rec.Ops() {
		if op.In.Op == "cas" {
			cas++
			if !op.Out.OK {
				t.Fatalf("cas failed for a lone client: %+v", op)
			}
		}
	}
	if cas == 0 {
		t.Fatal("no cas operations")
	}
}

func TestWaitServing(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if r.URL.Path != "/readyz" {
			t.Errorf("path = %s", r.URL.Path)
		}
		// Not ready, ready, not ready again, then ready for good.
		if calls == 1 || calls == 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	if err := WaitServing(context.Background(), srv.Client(), srv.URL, 2, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := calls
	mu.Unlock()
	if got != 5 {
		t.Fatalf("calls = %d, want 5 (2 successes in a row after the last failure)", got)
	}

	// A closed port never serves: the error names the URL and the cause.
	srv.Close()
	err := WaitServing(context.Background(), http.DefaultClient, srv.URL, 1, 300*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), srv.URL) {
		t.Fatalf("closed server: err = %v", err)
	}
	if !strings.Contains(err.Error(), "refused") {
		t.Fatalf("error does not give the cause: %v", err)
	}
}

// TestWaitServingKeepsCause: when the last try only fails because the time is
// up, the error still gives the earlier real cause.
func TestWaitServingKeepsCause(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		select { // hang until the client gives up
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	err := WaitServing(context.Background(), srv.Client(), srv.URL, 1, 500*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("err = %v, want the 503 cause", err)
	}
}
