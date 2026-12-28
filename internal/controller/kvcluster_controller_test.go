package controller

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
	"github.com/tonywonguf/keel/internal/kvclient"
)

// settledHarness returns a harness with a running cluster of n members.
func settledHarness(t *testing.T, n int32) *harness {
	t.Helper()
	h := newHarness(t, newCluster(n, "keel-kv:v1"))
	h.converge(40)
	h.log.reset()
	h.maxDown = 0
	return h
}

func TestCreateMakesObjects(t *testing.T) {
	h := newHarness(t, newCluster(3, "keel-kv:v1"))
	res, err := h.reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter == 0 {
		t.Fatal("want a requeue after create")
	}
	kc := h.cluster()

	sts := h.sts()
	if *sts.Spec.Replicas != 3 {
		t.Fatalf("replicas = %d", *sts.Spec.Replicas)
	}
	if sts.Spec.ServiceName != "kv-peer" || sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
		t.Fatalf("service name %q policy %q", sts.Spec.ServiceName, sts.Spec.PodManagementPolicy)
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
		t.Fatalf("update strategy %q", sts.Spec.UpdateStrategy.Type)
	}
	if p := sts.Spec.PersistentVolumeClaimRetentionPolicy; p == nil || p.WhenScaled != appsv1.DeletePersistentVolumeClaimRetentionPolicyType {
		t.Fatalf("pvc retention %+v", p)
	}
	c := sts.Spec.Template.Spec.Containers[0]
	if c.Image != "keel-kv:v1" {
		t.Fatalf("image %q", c.Image)
	}
	if c.ReadinessProbe == nil || c.ReadinessProbe.PeriodSeconds != 1 || c.ReadinessProbe.HTTPGet.Path != "/readyz" || c.ReadinessProbe.HTTPGet.Port.IntValue() != ClientPort {
		t.Fatalf("readiness probe %+v", c.ReadinessProbe)
	}
	if len(c.VolumeMounts) != 2 || c.VolumeMounts[0].MountPath != "/data" || c.VolumeMounts[1].MountPath != "/keel-tools" {
		t.Fatalf("mounts %+v", c.VolumeMounts)
	}
	if c.Command[0] != "/keel-tools/sh" || c.Command[2] != startScript {
		t.Fatalf("command %q", c.Command)
	}
	ps := sts.Spec.Template.Spec
	if len(ps.InitContainers) != 1 || ps.InitContainers[0].Image != DefaultToolsImage ||
		!slices.Equal(ps.InitContainers[0].Command, []string{"cp", "/bin/busybox", "/keel-tools/sh"}) {
		t.Fatalf("init containers %+v", ps.InitContainers)
	}
	if ps.SecurityContext == nil || ps.SecurityContext.FSGroup == nil || *ps.SecurityContext.FSGroup != 65532 || !*ps.SecurityContext.RunAsNonRoot {
		t.Fatalf("pod security context %+v", ps.SecurityContext)
	}
	h.r.ToolsImage = "registry.local/busybox:x"
	if _, _, err := h.r.ensureStatefulSet(h.ctx, kc); err != nil {
		t.Fatal(err)
	}
	if img := h.sts().Spec.Template.Spec.InitContainers[0].Image; img != "registry.local/busybox:x" {
		t.Fatalf("tools image %q", img)
	}
	if got := sts.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage]; got.String() != "2Gi" {
		t.Fatalf("storage %s", got.String())
	}
	if !metav1.IsControlledBy(sts, kc) {
		t.Fatal("statefulset has no controller reference")
	}

	peer := &corev1.Service{}
	if err := h.c.Get(h.ctx, types.NamespacedName{Namespace: "ns", Name: "kv-peer"}, peer); err != nil {
		t.Fatal(err)
	}
	if peer.Spec.ClusterIP != corev1.ClusterIPNone || !peer.Spec.PublishNotReadyAddresses || len(peer.Spec.Ports) != 2 {
		t.Fatalf("headless service %+v", peer.Spec)
	}
	cs := &corev1.Service{}
	if err := h.c.Get(h.ctx, types.NamespacedName{Namespace: "ns", Name: "kv"}, cs); err != nil {
		t.Fatal(err)
	}
	if len(cs.Spec.Ports) != 1 || cs.Spec.Ports[0].Port != 8080 || cs.Spec.ClusterIP == corev1.ClusterIPNone {
		t.Fatalf("client service %+v", cs.Spec)
	}
	pdb := &policyv1.PodDisruptionBudget{}
	if err := h.c.Get(h.ctx, h.kc, pdb); err != nil {
		t.Fatal(err)
	}
	if pdb.Spec.MinAvailable.IntValue() != 2 {
		t.Fatalf("pdb minAvailable %v", pdb.Spec.MinAvailable)
	}
	if kc.Status.Phase != keelv1.PhaseCreating {
		t.Fatalf("phase %q", kc.Status.Phase)
	}
	if !meta.IsStatusConditionTrue(kc.Status.Conditions, keelv1.ConditionProgressing) {
		t.Fatal("Progressing should be true on create")
	}
	if h.kv.statusCalls != 0 || len(h.log.all()) != 0 {
		t.Fatalf("no KV calls expected on create, got %d status calls, events %v", h.kv.statusCalls, h.log.all())
	}
}

func TestCreateLargerClusterBootstrapsThreeThenAdds(t *testing.T) {
	h := newHarness(t, newCluster(5, "keel-kv:v1"))
	h.mustReconcile()
	if got := *h.sts().Spec.Replicas; got != BootstrapMembers {
		t.Fatalf("initial replicas = %d, want %d", got, BootstrapMembers)
	}
	h.converge(40)
	if got, want := h.log.all(), []string{"add 4", "promote 4", "add 5", "promote 5"}; !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	// All three bootstrap pods start together, so maxDown is not checked here.
}

func TestStatusOfSettledCluster(t *testing.T) {
	h := settledHarness(t, 3)
	kc := h.cluster()
	st := kc.Status
	if st.Phase != keelv1.PhaseRunning || st.ReadyReplicas != 3 || st.Replicas != 3 || st.Leader != 1 || st.Term != 1 {
		t.Fatalf("status %+v", st)
	}
	if st.ObservedGeneration != kc.Generation {
		t.Fatalf("observedGeneration %d, generation %d", st.ObservedGeneration, kc.Generation)
	}
	if len(st.Members) != 3 || st.Members[2].ID != 3 || st.Members[2].PeerURL != "http://kv-2.kv-peer.ns.svc:2380" || !st.Members[2].Ready {
		t.Fatalf("members %+v", st.Members)
	}
	if !meta.IsStatusConditionTrue(st.Conditions, keelv1.ConditionAvailable) {
		t.Fatal("Available is not true")
	}
	if !meta.IsStatusConditionFalse(st.Conditions, keelv1.ConditionProgressing) {
		t.Fatal("Progressing is not false")
	}
	if v := testutil.ToFloat64(membersGauge.WithLabelValues("ns", "kv")); v != 3 {
		t.Fatalf("members gauge %v", v)
	}
	if v := testutil.ToFloat64(readyMembersGauge.WithLabelValues("ns", "kv")); v != 3 {
		t.Fatalf("ready members gauge %v", v)
	}
	if v := testutil.ToFloat64(leaderGauge.WithLabelValues("ns", "kv")); v != 1 {
		t.Fatalf("leader gauge %v", v)
	}
	if v := testutil.ToFloat64(quorumGauge.WithLabelValues("ns", "kv")); v != 1 {
		t.Fatalf("quorum gauge %v", v)
	}
	if v := testutil.ToFloat64(reconcileTotal.WithLabelValues("ns", "kv", "success")); v < 1 {
		t.Fatalf("reconcile counter %v", v)
	}
	res, err := h.reconcile()
	if err != nil || res.RequeueAfter != DefaultRequeueSteady {
		t.Fatalf("steady requeue %v %v", res, err)
	}
	// A member that lags marks itself not ready in the status.
	h.kv.set(func(f *fakeKV) { f.applied[3] = f.commit - 50 })
	h.mustReconcile()
	st = h.cluster().Status
	if st.ReadyReplicas != 2 || st.Members[2].Ready || st.Phase != keelv1.PhaseDegraded {
		t.Fatalf("status with a lagging member %+v", st)
	}
	if !meta.IsStatusConditionTrue(st.Conditions, keelv1.ConditionAvailable) {
		t.Fatal("Available should stay true with a quorum")
	}
}

func TestScaleUpAndDown(t *testing.T) {
	h := settledHarness(t, 3)

	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	// The first step adds member 4 to raft before the StatefulSet grows.
	h.mustReconcile()
	if got := h.log.all(); !slices.Equal(got, []string{"add 4"}) {
		t.Fatalf("first step events %v", got)
	}
	if got := *h.sts().Spec.Replicas; got != 4 {
		t.Fatalf("replicas after first step = %d", got)
	}
	if ph := h.cluster().Status.Phase; ph != keelv1.PhaseScaling {
		t.Fatalf("phase %q", ph)
	}
	// While member 4 is not ready, nothing else happens.
	h.tick()
	h.mustReconcile()
	if got := h.log.all(); len(got) != 1 || *h.sts().Spec.Replicas != 4 {
		t.Fatalf("acted while new member not ready: %v replicas %d", got, *h.sts().Spec.Replicas)
	}
	// It has no vote yet, and so it is no member for the user.
	if st := h.cluster().Status; len(st.Members) != 3 || st.ReadyReplicas != 3 || st.Phase != keelv1.PhaseScaling {
		t.Fatalf("status with a learner %+v", st)
	}
	h.converge(40)
	if got, want := h.log.all(), []string{"add 4", "promote 4", "add 5", "promote 5"}; !slices.Equal(got, want) {
		t.Fatalf("scale up events %v, want %v", got, want)
	}
	pdb := &policyv1.PodDisruptionBudget{}
	if err := h.c.Get(h.ctx, h.kc, pdb); err != nil || pdb.Spec.MinAvailable.IntValue() != 3 {
		t.Fatalf("pdb after scale up: %v %v", pdb.Spec.MinAvailable, err)
	}
	if st := h.cluster().Status; st.ReadyReplicas != 5 || len(st.Members) != 5 {
		t.Fatalf("status after scale up %+v", st)
	}

	h.log.reset()
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 3 })
	// Remove from raft first, then lower replicas.
	h.mustReconcile()
	if got := h.log.all(); !slices.Equal(got, []string{"remove 5"}) {
		t.Fatalf("first scale down step %v", got)
	}
	if got := *h.sts().Spec.Replicas; got != 4 {
		t.Fatalf("replicas after first scale down step = %d", got)
	}
	// The PDB keeps the quorum of the larger size while scaling down.
	if err := h.c.Get(h.ctx, h.kc, pdb); err != nil || pdb.Spec.MinAvailable.IntValue() != 3 {
		t.Fatalf("pdb during scale down: %v %v", pdb.Spec.MinAvailable, err)
	}
	h.converge(40)
	if got, want := h.log.all(), []string{"remove 5", "remove 4"}; !slices.Equal(got, want) {
		t.Fatalf("scale down events %v, want %v", got, want)
	}
	if len(h.pods()) != 3 {
		t.Fatalf("pods after scale down: %d", len(h.pods()))
	}
	if err := h.c.Get(h.ctx, h.kc, pdb); err != nil || pdb.Spec.MinAvailable.IntValue() != 2 {
		t.Fatalf("pdb after scale down: %v %v", pdb.Spec.MinAvailable, err)
	}
	if h.maxDown > 1 {
		t.Fatalf("%d members down at once", h.maxDown)
	}

	// A raft id is used one time. The same pods get new ones.
	h.log.reset()
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.converge(40)
	if got, want := h.log.all(), []string{"add 6", "promote 6", "add 7", "promote 7"}; !slices.Equal(got, want) {
		t.Fatalf("second scale up events %v, want %v", got, want)
	}
	st := h.cluster().Status
	if st.ReadyReplicas != 5 || len(st.Members) != 5 || st.Members[4].ID != 7 || st.Members[4].PeerURL != "http://kv-4.kv-peer.ns.svc:2380" {
		t.Fatalf("status after the second scale up %+v", st)
	}
	// Ids and pod numbers are different now: all steps must use the right pod.
	h.log.reset()
	h.kv.set(func(f *fakeKV) { f.leader = 7; f.term++ })
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Image = "keel-kv:v2" })
	h.converge(60)
	got := h.log.all()
	if len(got) != 6 || !slices.Equal(got[:4], []string{"delete kv-3", "delete kv-2", "delete kv-1", "delete kv-0"}) || got[5] != "delete kv-4" {
		t.Fatalf("upgrade events %v", got)
	}
}

func TestScaleDownMovesLeadershipFirst(t *testing.T) {
	h := settledHarness(t, 5)
	h.kv.set(func(f *fakeKV) { f.leader = 5; f.term++ })
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 3 })
	h.converge(40)
	got := h.log.all()
	if len(got) != 3 || !strings.HasPrefix(got[0], "transfer ") || got[1] != "remove 5" || got[2] != "remove 4" {
		t.Fatalf("events %v, want transfer, remove 5, remove 4", got)
	}
	if got[0] == "transfer 5" || got[0] == "transfer 4" {
		t.Fatalf("leadership moved to a member that is being removed: %v", got)
	}
}

// A pod that never becomes ready must not block the way back to the old size.
// All other members must be healthy, so the smaller cluster has its majority.
func TestScaleUpCanBeTakenBack(t *testing.T) {
	h := settledHarness(t, 5)
	h.kv.set(func(f *fakeKV) { f.up[5] = false; f.up[2] = false })
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 3 })
	h.mustReconcile()
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("acted with a second member down: %v", got)
	}
	h.kv.set(func(f *fakeKV) { f.up[2] = true })
	h.converge(40)
	if got := h.log.all(); !slices.Equal(got, []string{"remove 5", "remove 4"}) {
		t.Fatalf("events %v, want remove 5, remove 4", got)
	}
	// The wish for more members does not remove anybody.
	h.kv.set(func(f *fakeKV) { f.up[3] = false })
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.mustReconcile()
	if got := h.log.all(); len(got) != 2 {
		t.Fatalf("acted with a member down: %v", got)
	}
}

func TestRollingUpgradeFollowersFirstLeaderLast(t *testing.T) {
	h := settledHarness(t, 3)
	h.kv.set(func(f *fakeKV) { f.leader = 2; f.term++ })
	h.mustReconcile()
	h.log.reset()

	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Image = "keel-kv:v2" })
	h.converge(40)
	got := h.log.all()
	// Followers kv-2 and kv-0 first (highest ordinal first), then a transfer
	// to an upgraded follower, then the old leader kv-1.
	if len(got) != 4 || got[0] != "delete kv-2" || got[1] != "delete kv-0" || !strings.HasPrefix(got[2], "transfer ") || got[3] != "delete kv-1" {
		t.Fatalf("upgrade events %v", got)
	}
	if got[2] == "transfer 2" {
		t.Fatalf("transfer to the old leader: %v", got)
	}
	if h.maxDown > 1 {
		t.Fatalf("%d members down at once", h.maxDown)
	}
	for _, p := range h.pods() {
		if p.Labels[RevisionLabel] != "rev-keel-kv:v2" {
			t.Fatalf("pod %s still on %s", p.Name, p.Labels[RevisionLabel])
		}
	}
	if img := h.sts().Spec.Template.Spec.Containers[0].Image; img != "keel-kv:v2" {
		t.Fatalf("template image %q", img)
	}
	if v := testutil.ToFloat64(actionsTotal.WithLabelValues("ns", "kv", "delete_pod")); v < 3 {
		t.Fatalf("delete_pod counter %v", v)
	}
}

func TestUpgradeWaitsForCaughtUpFollower(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Image = "keel-kv:v2" })
	h.mustReconcile() // template update; no update revision yet
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("acted before the update revision exists: %v", got)
	}
	h.tick() // update revision appears
	// Member 2 lags far behind the leader's commit index.
	h.kv.set(func(f *fakeKV) { f.applied[2] = f.commit - 50 })
	for i := 0; i < 3; i++ {
		h.mustReconcile()
	}
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("acted while a member lags: %v", got)
	}
	if ph := h.cluster().Status.Phase; ph != keelv1.PhaseUpgrading {
		t.Fatalf("phase %q", ph)
	}
	// Within the allowed lag (5) counts as caught up.
	h.kv.set(func(f *fakeKV) { f.applied[2] = f.commit - 5 })
	h.mustReconcile()
	if got := h.log.all(); len(got) != 1 || got[0] != "delete kv-2" {
		t.Fatalf("events after catch up: %v", got)
	}
}

func TestNoActionWithoutQuorum(t *testing.T) {
	h := settledHarness(t, 3)
	h.kv.set(func(f *fakeKV) { f.up[2] = false; f.up[3] = false })
	h.updateSpec(func(kc *keelv1.KVCluster) {
		kc.Spec.Replicas = 5
		kc.Spec.Image = "keel-kv:v2"
	})
	h.tick() // update revision appears; pods stay as they are
	podsBefore := len(h.pods())
	for i := 0; i < 3; i++ {
		res, err := h.reconcile()
		if err != nil {
			t.Fatal(err)
		}
		if res.RequeueAfter != DefaultRequeueBusy {
			t.Fatalf("requeue %v", res.RequeueAfter)
		}
	}
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("acted without quorum: %v", got)
	}
	if got := *h.sts().Spec.Replicas; got != 3 {
		t.Fatalf("replicas changed to %d", got)
	}
	if len(h.pods()) != podsBefore {
		t.Fatal("pods changed")
	}
	st := h.cluster().Status
	if st.Phase != keelv1.PhaseDegraded || !meta.IsStatusConditionFalse(st.Conditions, keelv1.ConditionAvailable) {
		t.Fatalf("status %+v", st)
	}
	if v := testutil.ToFloat64(quorumGauge.WithLabelValues("ns", "kv")); v != 0 {
		t.Fatalf("quorum gauge %v", v)
	}
	// One member back gives a quorum (2 of 3) but not a healthy cluster, so
	// the operator still takes no disruptive step.
	h.kv.set(func(f *fakeKV) { f.up[2] = true })
	h.mustReconcile()
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("acted with a member down: %v", got)
	}
	if !meta.IsStatusConditionTrue(h.cluster().Status.Conditions, keelv1.ConditionAvailable) {
		t.Fatal("Available should be true with 2 of 3")
	}
	h.kv.set(func(f *fakeKV) { f.up[3] = true })
	h.converge(60)
	if got := h.log.all(); !slices.Contains(got, "add 4") || !slices.Contains(got, "add 5") {
		t.Fatalf("no recovery after quorum came back: %v", got)
	}
	if h.maxDown > 1 {
		t.Fatalf("%d members down at once after recovery", h.maxDown)
	}
}

func TestNoLeaderMeansNoAction(t *testing.T) {
	h := settledHarness(t, 3)
	// The leader process is down: followers report no leader.
	h.kv.set(func(f *fakeKV) { f.up[1] = false })
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.mustReconcile()
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("acted without leader: %v", got)
	}
	if st := h.cluster().Status; st.Leader != 0 || st.Phase != keelv1.PhaseDegraded {
		t.Fatalf("status %+v", st)
	}
}

func TestLearnersDoNotCountForQuorum(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.mustReconcile()
	h.tick()
	// The learner answers and one voter does not: 2 of 3.
	h.kv.set(func(f *fakeKV) { f.up[3] = false })
	h.mustReconcile()
	if st := h.cluster().Status; !meta.IsStatusConditionTrue(st.Conditions, keelv1.ConditionAvailable) || st.Phase != keelv1.PhaseScaling {
		t.Fatalf("status with 2 of 3 voters %+v", st)
	}
	// The learner is no help for a majority.
	h.kv.set(func(f *fakeKV) { f.up[2] = false })
	h.mustReconcile()
	if st := h.cluster().Status; !meta.IsStatusConditionFalse(st.Conditions, keelv1.ConditionAvailable) {
		t.Fatalf("status with 1 of 3 voters %+v", st)
	}
}

// A learner that never catches up has no vote, and it can be taken back.
func TestLearnerIsTakenBack(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.mustReconcile()
	h.tick()
	h.kv.set(func(f *fakeKV) { f.up[4] = false })
	h.mustReconcile()
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 3 })
	h.converge(40)
	if got := h.log.all(); !slices.Equal(got, []string{"add 4", "remove 4"}) {
		t.Fatalf("events %v", got)
	}
}

func TestPromoteErrorIsReturned(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.mustReconcile()
	h.tick()
	h.tick()
	h.kv.set(func(f *fakeKV) { f.failPromote = errors.New("HTTP 400: behind") })
	if _, err := h.reconcile(); err == nil || !strings.Contains(err.Error(), "promote_member: HTTP 400") {
		t.Fatalf("want the error from Promote, got %v", err)
	}
	if got := h.log.all(); !slices.Equal(got, []string{"add 4"}) {
		t.Fatalf("events %v", got)
	}
}

func TestResumesInterruptedScaleSteps(t *testing.T) {
	// Member 4 is in raft but the StatefulSet was not raised (crash between
	// the two steps): the next reconcile raises replicas without a second add.
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.kv.set(func(f *fakeKV) { f.learners = []uint64{4}; f.peerURL[4] = PeerURL(f.kc, 3) })
	h.mustReconcile()
	if got := *h.sts().Spec.Replicas; got != 4 {
		t.Fatalf("replicas = %d", got)
	}
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("events %v", got)
	}

	// Member 5 was removed but replicas were not lowered.
	h2 := settledHarness(t, 5)
	h2.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 3 })
	h2.kv.set(func(f *fakeKV) { f.members = f.members[:4] })
	h2.mustReconcile()
	if got := *h2.sts().Spec.Replicas; got != 4 {
		t.Fatalf("replicas = %d", got)
	}
	if got := h2.log.all(); len(got) != 0 {
		t.Fatalf("events %v", got)
	}
}

// A person removed a member by hand. Its disk can never be used again, so the
// operator says so and does nothing.
func TestRemovedMemberIsReported(t *testing.T) {
	for _, members := range [][]uint64{{1, 2}, {1, 3}} {
		h := settledHarness(t, 3)
		h.kv.set(func(f *fakeKV) { f.members = members })
		h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Image, kc.Spec.Replicas = "keel-kv:v2", 5 })
		h.tick()
		h.mustReconcile()
		if got := h.log.all(); len(got) != 0 {
			t.Fatalf("events %v", got)
		}
		st := h.cluster().Status
		if c := meta.FindStatusCondition(st.Conditions, keelv1.ConditionAvailable); st.Phase != keelv1.PhaseDegraded || !strings.Contains(c.Message, "is not a member") {
			t.Fatalf("status %+v", st)
		}
	}
}

// The cluster knows its leader by an address that belongs to no pod.
func TestUnknownLeaderAddress(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	h.kv.set(func(f *fakeKV) { f.peerURL[1] = "http://elsewhere:2380" })
	h.mustReconcile()
	if st := h.cluster().Status; len(h.log.all()) != 0 || st.Phase != keelv1.PhaseDegraded {
		t.Fatalf("events %v, status %+v", h.log.all(), st)
	}
}

// TestStaleLeaderClaimIsIgnored: an old leader that has not heard of the new
// term still says that it leads. The operator must follow the member that
// the newest term names.
func TestStaleLeaderClaimIsIgnored(t *testing.T) {
	h := settledHarness(t, 3)
	h.kv.set(func(f *fakeKV) {
		f.leader, f.term = 2, 7
		f.override = map[uint64]func(*kvclient.Status){1: func(st *kvclient.Status) { st.Leader, st.Term = 1, 6 }}
	})
	h.mustReconcile()
	if st := h.cluster().Status; st.Leader != 2 || st.Term != 7 {
		t.Fatalf("leader %d term %d, want leader 2 term 7", st.Leader, st.Term)
	}
}

// With replicas equal to the spec, the last pod without a member goes away with
// its disk, and a new pod with a new raft id takes its place.
func TestReplacesLastMember(t *testing.T) {
	h := settledHarness(t, 5)
	h.kv.set(func(f *fakeKV) { f.members = []uint64{1, 2, 3, 4} })
	h.mustReconcile()
	if got := *h.sts().Spec.Replicas; got != 4 {
		t.Fatalf("replicas = %d, want 4", got)
	}
	h.tick()
	h.converge(40)
	if got := h.log.all(); !slices.Equal(got, []string{"add 6", "promote 6"}) {
		t.Fatalf("events %v", got)
	}
}

func TestWrongRaftIDIsIgnored(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	// Pod kv-2 answers as raft id 2: it is ignored, which leaves 2 of 3
	// responding: a quorum, but not healthy, so nothing happens.
	h.r.Endpoint = func(kc *keelv1.KVCluster, ord int32) string {
		if ord == 2 {
			return fakeEndpoint(kc, 1)
		}
		return fakeEndpoint(kc, ord)
	}
	h.mustReconcile()
	if got := h.log.all(); len(got) != 0 {
		t.Fatalf("events %v", got)
	}
	if st := h.cluster().Status; st.ReadyReplicas != 2 {
		t.Fatalf("ready %d", st.ReadyReplicas)
	}
}

func TestKVErrorsAreReturned(t *testing.T) {
	h := settledHarness(t, 3)
	h.updateSpec(func(kc *keelv1.KVCluster) { kc.Spec.Replicas = 5 })
	before := testutil.ToFloat64(reconcileErrors.WithLabelValues("ns", "kv"))
	h.kv.set(func(f *fakeKV) { f.failAdd = errors.New("HTTP 504: timeout") })
	if _, err := h.reconcile(); err == nil || !strings.Contains(err.Error(), "add_member: HTTP 504") {
		t.Fatalf("want error from AddMember, got %v", err)
	}
	if after := testutil.ToFloat64(reconcileErrors.WithLabelValues("ns", "kv")); after != before+1 {
		t.Fatalf("error counter %v -> %v", before, after)
	}
	if got := *h.sts().Spec.Replicas; got != 3 {
		t.Fatalf("replicas raised after a failed add: %d", got)
	}
	if c := meta.FindStatusCondition(h.cluster().Status.Conditions, keelv1.ConditionProgressing); c == nil || !strings.Contains(c.Message, "add_member: HTTP 504") {
		t.Fatalf("error not in status: %+v", c)
	}
	h.kv.set(func(f *fakeKV) { f.failAdd = nil })
	h.converge(40)
	if got := h.log.all(); !slices.Equal(got, []string{"add 4", "promote 4", "add 5", "promote 5"}) {
		t.Fatalf("events after recovery %v", got)
	}
}

func TestTemplateUpdateKeepsReplicas(t *testing.T) {
	h := settledHarness(t, 5)
	h.updateSpec(func(kc *keelv1.KVCluster) {
		kc.Spec.Resources = corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")}}
	})
	if _, _, err := h.r.ensureStatefulSet(h.ctx, h.cluster()); err != nil {
		t.Fatal(err)
	}
	sts := h.sts()
	if *sts.Spec.Replicas != 5 {
		t.Fatalf("replicas %d", *sts.Spec.Replicas)
	}
	if got := sts.Spec.Template.Spec.Containers[0].Resources.Limits.Memory().String(); got != "256Mi" {
		t.Fatalf("limits %s", got)
	}
	// A second call is a no-op.
	rv := sts.ResourceVersion
	if _, _, err := h.r.ensureStatefulSet(h.ctx, h.cluster()); err != nil {
		t.Fatal(err)
	}
	if h.sts().ResourceVersion != rv {
		t.Fatal("statefulset updated without a change")
	}
}

func TestForeignStatefulSetIsRefused(t *testing.T) {
	h := newHarness(t, newCluster(3, "img"))
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "kv", Namespace: "ns"},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"a": "b"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"a": "b"}}},
		},
	}
	if err := h.c.Create(h.ctx, sts); err != nil {
		t.Fatal(err)
	}
	if _, err := h.reconcile(); err == nil || !strings.Contains(err.Error(), "not owned") {
		t.Fatalf("want ownership error, got %v", err)
	}
}

func TestDeletedClusterIsIgnored(t *testing.T) {
	h := newHarness(t, newCluster(3, "img"))
	if err := h.c.Delete(h.ctx, h.cluster()); err != nil {
		t.Fatal(err)
	}
	res, err := h.r.Reconcile(h.ctx, ctrl.Request{NamespacedName: h.kc})
	if err != nil || res.RequeueAfter != 0 {
		t.Fatalf("%v %v", res, err)
	}
}

func TestHelpers(t *testing.T) {
	for n, q := range map[int32]int32{1: 1, 3: 2, 4: 3, 5: 3, 7: 4} {
		if Quorum(n) != q {
			t.Errorf("Quorum(%d) = %d, want %d", n, Quorum(n), q)
		}
	}
	kc := newCluster(3, "img")
	for name, want := range map[string]int32{"kv-0": 0, "kv-12": 12} {
		if got, ok := podOrdinal(kc, name); !ok || got != want {
			t.Errorf("podOrdinal(%q) = %d %v", name, got, ok)
		}
	}
	for _, name := range []string{"kv", "kv-", "kv-x", "other-1", "kv--1"} {
		if _, ok := podOrdinal(kc, name); ok {
			t.Errorf("podOrdinal(%q) accepted", name)
		}
	}
	if got := DNSEndpoint(kc, 2); got != "http://kv-2.kv-peer.ns.svc:8080" {
		t.Errorf("DNSEndpoint = %q", got)
	}
	if got := PeerURL(kc, 0); got != "http://kv-0.kv-peer.ns.svc:2380" {
		t.Errorf("PeerURL = %q", got)
	}
	r := &KVClusterReconciler{}
	if r.endpoint(kc, 0) != DNSEndpoint(kc, 0) || r.maxLag() != DefaultMaxAppliedLag || r.busy() != DefaultRequeueBusy || r.steady() != DefaultRequeueSteady {
		t.Error("defaults")
	}
	empty := newCluster(3, "img")
	empty.Spec.Storage = keelv1.StorageSpec{}
	if got := storageSize(empty); got.String() != "1Gi" {
		t.Errorf("default storage %s", got.String())
	}
}

// TestStartScript runs the pod start script with a stub keel-kv and checks the
// flags it passes for bootstrap and joining members.
func TestStartScript(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	dir := t.TempDir()
	stub := filepath.Join(dir, "keel-kv")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nfor a in \"$@\"; do echo \"$a\"; done\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(pod string, extra ...string) []string {
		cmd := exec.Command(sh, "-c", startScript)
		cmd.Env = append([]string{"PATH=" + dir + ":/usr/bin:/bin", "POD_NAME=" + pod, "POD_NAMESPACE=ns", "KEEL_CLUSTER=kv"}, extra...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v: %s", pod, err, out)
		}
		return strings.Split(strings.TrimSpace(string(out)), "\n")
	}
	peers3 := "1=http://kv-0.kv-peer.ns.svc:2380,2=http://kv-1.kv-peer.ns.svc:2380,3=http://kv-2.kv-peer.ns.svc:2380"
	got := run("kv-1")
	want := []string{"--id=2", "--client-addr=:8080", "--peer-addr=:2380", "--peers", peers3, "--data-dir=/data"}
	if !slices.Equal(got, want) {
		t.Fatalf("kv-1 args\n got %q\nwant %q", got, want)
	}
	got = run("kv-4")
	want = []string{"--join", "--peer-url=http://kv-4.kv-peer.ns.svc:2380", "--client-addr=:8080", "--peer-addr=:2380", "--peers", peers3, "--data-dir=/data"}
	if !slices.Equal(got, want) {
		t.Fatalf("kv-4 args\n got %q\nwant %q", got, want)
	}
	// KEEL_EXTRA_ARGS is split into separate flags at the end.
	got = run("kv-0", "KEEL_EXTRA_ARGS=--allow-crash --tick=50ms")
	want = []string{"--id=1", "--client-addr=:8080", "--peer-addr=:2380", "--peers", peers3, "--data-dir=/data", "--allow-crash", "--tick=50ms"}
	if !slices.Equal(got, want) {
		t.Fatalf("kv-0 args with extra\n got %q\nwant %q", got, want)
	}
}

// TestKVExtraArgs checks that --kv-extra-args reaches the pod template as
// KEEL_EXTRA_ARGS, and that no variable is set without it.
func TestKVExtraArgs(t *testing.T) {
	kc := newCluster(3, "img")
	envOf := func(opts podOptions) map[string]string {
		out := map[string]string{}
		for _, e := range podTemplate(kc, opts).Spec.Containers[0].Env {
			out[e.Name] = e.Value
		}
		return out
	}
	if _, ok := envOf(podOptions{})["KEEL_EXTRA_ARGS"]; ok {
		t.Fatal("KEEL_EXTRA_ARGS set without extra args")
	}
	env := envOf(podOptions{ExtraArgs: "--allow-crash"})
	if env["KEEL_EXTRA_ARGS"] != "--allow-crash" || env["KEEL_CLUSTER"] != kc.Name {
		t.Fatalf("env = %v", env)
	}
	r := &KVClusterReconciler{ToolsImage: "t:1", KVExtraArgs: "--x"}
	if o := r.podOptions(); o.ToolsImage != "t:1" || o.ExtraArgs != "--x" {
		t.Fatalf("podOptions = %+v", o)
	}
}

// TestDefaultToolsImageIsStatic guards the e2e bug where the glibc busybox
// (the default tag) was copied into the distroless keel-kv image and could
// not run there. Only the musl and uclibc variants are static.
func TestDefaultToolsImageIsStatic(t *testing.T) {
	_, tag, ok := strings.Cut(DefaultToolsImage, ":")
	if !ok || !strings.HasPrefix(DefaultToolsImage, "busybox:") {
		t.Fatalf("tools image %q is not a tagged busybox image", DefaultToolsImage)
	}
	if !strings.HasSuffix(tag, "-musl") && !strings.HasSuffix(tag, "-uclibc") {
		t.Fatalf("tools image tag %q is not a static busybox variant", tag)
	}
}

// TestTransferTarget checks the choice of the member that gets leadership:
// a healthy follower, on the update revision if possible, then the one with
// the highest applied index.
func TestTransferTarget(t *testing.T) {
	mk := func(rev string, applied map[uint64]uint64, revs map[uint64]string, down ...uint64) (*observation, *appsv1.StatefulSet) {
		obs := &observation{maxLag: 10}
		leader := &kvclient.Status{ID: 1, Leader: 1, Term: 3, Commit: 100}
		for id := uint64(1); id <= 3; id++ {
			st := &kvclient.Status{ID: id, Leader: 1, Term: 3, Commit: 100, Applied: applied[id]}
			if id == 1 {
				st = leader
			}
			v := memberView{id: id, ordinal: int32(id - 1), podReady: !slices.Contains(down, id), status: st,
				pod: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{RevisionLabel: revs[id]}}}}
			obs.views = append(obs.views, v)
			obs.members = append(obs.members, kvclient.Member{ID: id})
		}
		obs.leader = leader
		sts := &appsv1.StatefulSet{}
		sts.Status.UpdateRevision = rev
		return obs, sts
	}
	r := &KVClusterReconciler{}
	all := map[uint64]uint64{1: 100, 2: 100, 3: 100}
	// An updated follower wins over an outdated one with a higher applied index.
	obs, sts := mk("new", map[uint64]uint64{1: 100, 2: 100, 3: 95}, map[uint64]string{1: "old", 2: "old", 3: "new"})
	if got := r.transferTarget(obs, 1, sts); got != 3 {
		t.Errorf("updated follower: got %d, want 3", got)
	}
	// Same revision: the higher applied index wins.
	obs, sts = mk("new", map[uint64]uint64{1: 100, 2: 99, 3: 95}, map[uint64]string{2: "new", 3: "new"})
	if got := r.transferTarget(obs, 1, sts); got != 2 {
		t.Errorf("higher applied: got %d, want 2", got)
	}
	// No update in progress: every member counts as updated.
	obs, sts = mk("", map[uint64]uint64{1: 100, 2: 95, 3: 99}, map[uint64]string{2: "a", 3: "b"})
	if got := r.transferTarget(obs, 1, sts); got != 3 {
		t.Errorf("no update: got %d, want 3", got)
	}
	// The highest member can be the target.
	obs, sts = mk("", all, nil, 2)
	if got := r.transferTarget(obs, 1, sts); got != 3 {
		t.Errorf("only member 3 healthy: got %d, want 3", got)
	}
	// No healthy follower: no target.
	obs, sts = mk("", all, nil, 2, 3)
	if got := r.transferTarget(obs, 1, sts); got != 0 {
		t.Errorf("no healthy follower: got %d, want 0", got)
	}
}
