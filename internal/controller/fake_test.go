package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
	"github.com/tonywonguf/keel/internal/kvclient"
)

// eventLog records KV calls and pod deletions in order.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(format string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, fmt.Sprintf(format, a...))
}

func (l *eventLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

func (l *eventLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = nil
}

// fakeKV is an in-memory raft cluster behind the kvclient.Client interface.
// Endpoints are "fake://<ordinal>".
type fakeKV struct {
	mu      sync.Mutex
	kc      *keelv1.KVCluster
	log     *eventLog
	members []uint64
	// learners are the members without a vote.
	learners []uint64
	lastID   uint64
	// disk holds the raft id on the volume of each pod.
	disk    map[int32]uint64
	peerURL map[uint64]string
	leader  uint64
	term    uint64
	commit  uint64
	up      map[uint64]bool
	applied map[uint64]uint64
	// statusCalls counts Status calls.
	statusCalls int
	// failAdd and failPromote, when set, are returned by these calls.
	failAdd, failPromote error
	// override changes the status reply of one member, for example to make
	// it claim leadership in an old term.
	override map[uint64]func(*kvclient.Status)
}

func newFakeKV(kc *keelv1.KVCluster, log *eventLog) *fakeKV {
	f := &fakeKV{kc: kc, log: log, peerURL: map[uint64]string{}, up: map[uint64]bool{}, applied: map[uint64]uint64{}, leader: 1, term: 1, commit: 100, disk: map[int32]uint64{}, lastID: BootstrapMembers}
	for ord := range int32(BootstrapMembers) {
		id := uint64(ord) + 1
		f.members = append(f.members, id)
		f.peerURL[id] = PeerURL(kc, ord)
		f.disk[ord] = id
	}
	return f
}

func fakeEndpoint(_ *keelv1.KVCluster, ordinal int32) string {
	return fmt.Sprintf("fake://%d", ordinal)
}

func (f *fakeKV) endpointID(ep string) uint64 {
	n, err := strconv.Atoi(strings.TrimPrefix(ep, "fake://"))
	if err != nil {
		panic(ep)
	}
	return f.disk[int32(n)]
}

// startPod plays the start of a process: with an empty disk it asks the
// cluster for the id of the member at its address.
func (f *fakeKV) startPod(ord int32) {
	if f.disk[ord] == 0 {
		for _, id := range slices.Concat(f.members, f.learners) {
			if f.peerURL[id] == PeerURL(f.kc, ord) {
				f.disk[ord] = id
			}
		}
	}
	f.up[f.disk[ord]] = true
	f.applied[f.disk[ord]] = 0
}

func (f *fakeKV) isMember(id uint64) bool { return slices.Contains(f.members, id) }

func (f *fakeKV) Status(_ context.Context, ep string) (*kvclient.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusCalls++
	id := f.endpointID(ep)
	if !f.up[id] {
		return nil, errors.New("connection refused")
	}
	st := &kvclient.Status{ID: id, Term: f.term, Commit: f.commit, Applied: f.applied[id]}
	if (f.isMember(id) || slices.Contains(f.learners, id)) && f.up[f.leader] {
		st.Leader = f.leader
	}
	for _, m := range f.members {
		st.Members = append(st.Members, kvclient.Member{ID: m, PeerURL: f.peerURL[m]})
	}
	for _, m := range f.learners {
		st.Members = append(st.Members, kvclient.Member{ID: m, PeerURL: f.peerURL[m], Learner: true})
	}
	if o := f.override[id]; o != nil {
		o(st)
	}
	return st, nil
}

func (f *fakeKV) checkLeader(ep string) error {
	if id := f.endpointID(ep); id != f.leader || !f.up[id] {
		return fmt.Errorf("node %d is not the leader", id)
	}
	return nil
}

func (f *fakeKV) AddLearner(_ context.Context, ep, peerURL string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.checkLeader(ep); err != nil {
		return err
	}
	if f.failAdd != nil {
		return f.failAdd
	}
	if n := len(f.members) + len(f.learners); peerURL != PeerURL(f.kc, int32(n)) {
		return fmt.Errorf("bad peer url %q for member number %d", peerURL, n+1)
	}
	f.lastID++
	f.learners = append(f.learners, f.lastID)
	f.peerURL[f.lastID] = peerURL
	f.log.add("add %d", f.lastID)
	return nil
}

func (f *fakeKV) Promote(_ context.Context, ep string, id uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.checkLeader(ep); err != nil {
		return err
	}
	if f.failPromote != nil {
		return f.failPromote
	}
	if !slices.Contains(f.learners, id) || !f.up[id] || f.applied[id] != f.commit {
		return fmt.Errorf("learner %d is not ready", id)
	}
	f.learners = nil
	f.members = append(f.members, id)
	f.log.add("promote %d", id)
	return nil
}

func (f *fakeKV) RemoveMember(_ context.Context, ep string, id uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.checkLeader(ep); err != nil {
		return err
	}
	if id == f.leader {
		return errors.New("cannot remove the leader")
	}
	if !f.isMember(id) && !slices.Contains(f.learners, id) {
		return fmt.Errorf("member %d not found", id)
	}
	gone := func(m uint64) bool { return m == id }
	f.members, f.learners = slices.DeleteFunc(f.members, gone), slices.DeleteFunc(f.learners, gone)
	f.log.add("remove %d", id)
	return nil
}

func (f *fakeKV) TransferLeader(_ context.Context, ep string, to uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.checkLeader(ep); err != nil {
		return err
	}
	if !f.isMember(to) || !f.up[to] {
		return fmt.Errorf("bad transfer target %d", to)
	}
	f.leader = to
	f.term++
	f.log.add("transfer %d", to)
	return nil
}

func (f *fakeKV) set(fn func(f *fakeKV)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

// harness wires a reconciler to a fake client and a fake KV cluster, and
// plays the StatefulSet controller and the kubelet in tick().
type harness struct {
	t   *testing.T
	ctx context.Context
	c   client.Client
	r   *KVClusterReconciler
	kv  *fakeKV
	log *eventLog
	kc  types.NamespacedName
	// lagOnce holds ordinals of pods created in the last tick; they become
	// ready (and caught up) one tick later.
	lagOnce map[int32]bool
	// maxDown is the most member pods seen not ready at the same time.
	maxDown int
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := keelv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func newCluster(replicas int32, image string) *keelv1.KVCluster {
	return &keelv1.KVCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "kv", Namespace: "ns", Generation: 1},
		Spec: keelv1.KVClusterSpec{
			Replicas: replicas,
			Image:    image,
			Storage:  keelv1.StorageSpec{Size: resource.MustParse("2Gi")},
		},
	}
}

func newHarness(t *testing.T, kc *keelv1.KVCluster) *harness {
	t.Helper()
	log := &eventLog{}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&keelv1.KVCluster{}, &corev1.Pod{}, &appsv1.StatefulSet{}).
		WithObjects(kc).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				// Only the operator deletes with a UID precondition; the
				// simulated StatefulSet controller does not, and is not logged.
				do := &client.DeleteOptions{}
				do.ApplyOptions(opts)
				if _, ok := obj.(*corev1.Pod); ok && do.Preconditions != nil {
					log.add("delete %s", obj.GetName())
				}
				return cl.Delete(ctx, obj, opts...)
			},
		}).
		Build()
	kv := newFakeKV(kc, log)
	h := &harness{
		t: t, ctx: context.Background(), c: c, kv: kv, log: log,
		kc:      client.ObjectKeyFromObject(kc),
		lagOnce: map[int32]bool{},
		r: &KVClusterReconciler{
			Client: c, Scheme: c.Scheme(), KV: kv, Endpoint: fakeEndpoint, MaxAppliedLag: 5,
		},
	}
	return h
}

func (h *harness) reconcile() (ctrl.Result, error) {
	return h.r.Reconcile(h.ctx, ctrl.Request{NamespacedName: h.kc})
}

func (h *harness) mustReconcile() {
	h.t.Helper()
	if _, err := h.reconcile(); err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
}

func (h *harness) cluster() *keelv1.KVCluster {
	h.t.Helper()
	kc := &keelv1.KVCluster{}
	if err := h.c.Get(h.ctx, h.kc, kc); err != nil {
		h.t.Fatal(err)
	}
	return kc
}

func (h *harness) sts() *appsv1.StatefulSet {
	h.t.Helper()
	sts := &appsv1.StatefulSet{}
	if err := h.c.Get(h.ctx, h.kc, sts); err != nil {
		h.t.Fatal(err)
	}
	return sts
}

func (h *harness) pods() map[int32]*corev1.Pod {
	h.t.Helper()
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(h.kc.Namespace)); err != nil {
		h.t.Fatal(err)
	}
	out := map[int32]*corev1.Pod{}
	for i := range list.Items {
		p := &list.Items[i]
		ord, ok := podOrdinal(h.cluster(), p.Name)
		if ok {
			out[ord] = p
		}
	}
	return out
}

func revisionOf(sts *appsv1.StatefulSet) string {
	return "rev-" + sts.Spec.Template.Spec.Containers[0].Image
}

func setReady(p *corev1.Pod, ready bool) {
	st := corev1.ConditionFalse
	if ready {
		st = corev1.ConditionTrue
	}
	p.Status.Phase = corev1.PodRunning
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: st}}
}

// tick plays one round of the StatefulSet controller and the kubelet.
func (h *harness) tick() {
	h.t.Helper()
	sts := h.sts()
	rev := revisionOf(sts)
	if sts.Status.UpdateRevision != rev {
		sts.Status.UpdateRevision = rev
		if err := h.c.Status().Update(h.ctx, sts); err != nil {
			h.t.Fatal(err)
		}
	}
	n := *sts.Spec.Replicas
	pods := h.pods()
	for ord, p := range pods {
		if ord >= n {
			if err := h.c.Delete(h.ctx, p); err != nil {
				h.t.Fatal(err)
			}
			h.kv.set(func(f *fakeKV) { f.up[f.disk[ord]] = false; delete(f.disk, ord) })
			continue
		}
		if h.lagOnce[ord] {
			delete(h.lagOnce, ord)
			setReady(p, true)
			if err := h.c.Status().Update(h.ctx, p); err != nil {
				h.t.Fatal(err)
			}
			h.kv.set(func(f *fakeKV) { f.applied[f.disk[ord]] = f.commit })
		}
	}
	for ord := int32(0); ord < n; ord++ {
		if _, ok := pods[ord]; ok {
			continue
		}
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: PodName(h.cluster(), ord), Namespace: h.kc.Namespace,
			Labels: map[string]string{labelName: "keel-kv", labelInstance: h.kc.Name, RevisionLabel: rev},
		}}
		setReady(p, false)
		if err := h.c.Create(h.ctx, p); err != nil {
			h.t.Fatal(err)
		}
		setReady(p, false)
		if err := h.c.Status().Update(h.ctx, p); err != nil {
			h.t.Fatal(err)
		}
		h.lagOnce[ord] = true
		// The process starts at once but has not caught up yet.
		h.kv.set(func(f *fakeKV) { f.startPod(ord) })
	}
	h.checkInvariant()
}

// checkInvariant records how many raft members are down at once.
func (h *harness) checkInvariant() {
	pods := h.pods()
	h.kv.mu.Lock()
	members := slices.Clone(h.kv.members)
	disk := maps.Clone(h.kv.disk)
	h.kv.mu.Unlock()
	down := 0
	for ord, id := range disk {
		if !slices.Contains(members, id) {
			continue
		}
		p, ok := pods[ord]
		if !ok || !podReady(p) {
			down++
		}
	}
	h.maxDown = max(h.maxDown, down)
}

func (h *harness) settled() bool {
	kc := h.cluster()
	sts := h.sts()
	if kc.Status.Phase != keelv1.PhaseRunning || *sts.Spec.Replicas != kc.Spec.Replicas {
		return false
	}
	for _, p := range h.pods() {
		if !podReady(p) || p.Labels[RevisionLabel] != revisionOf(sts) {
			return false
		}
	}
	return true
}

// converge runs reconcile and tick until the cluster settles.
func (h *harness) converge(maxRounds int) {
	h.t.Helper()
	for i := 0; i < maxRounds; i++ {
		h.mustReconcile()
		h.tick()
		if h.settled() {
			h.mustReconcile()
			return
		}
	}
	kc := h.cluster()
	h.t.Fatalf("no convergence after %d rounds: phase=%s status=%+v events=%v", maxRounds, kc.Status.Phase, kc.Status, h.log.all())
}

func (h *harness) updateSpec(fn func(kc *keelv1.KVCluster)) {
	h.t.Helper()
	kc := h.cluster()
	fn(kc)
	kc.Generation++
	if err := h.c.Update(h.ctx, kc); err != nil {
		h.t.Fatal(err)
	}
}
