// Package controller holds the reconcile loop of the KVCluster operator.
package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
	"github.com/tonywonguf/keel/internal/kvclient"
)

// Default timings and limits of the reconciler.
const (
	DefaultMaxAppliedLag = 10
	DefaultRequeueBusy   = 2 * time.Second
	DefaultRequeueSteady = 15 * time.Second
	kvStatusTimeout      = 3 * time.Second
	// kvAdminTimeout is above the 5 s request timeout of keel-kv, which a
	// membership change or a leader transfer can use in full.
	kvAdminTimeout = 8 * time.Second
)

// KVClusterReconciler reconciles a KVCluster.
type KVClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// KV talks to the admin API of the keel-kv pods.
	KV kvclient.Client
	// Endpoint returns the admin API base URL of a pod. Default: DNSEndpoint.
	Endpoint func(kc *keelv1.KVCluster, ordinal int32) string
	// MaxAppliedLag is how far (in raft entries) a member's applied index may be
	// behind the leader's commit index and still count as caught up.
	MaxAppliedLag uint64
	// RequeueBusy is the requeue delay while the cluster changes or is unhealthy.
	RequeueBusy time.Duration
	// RequeueSteady is the requeue delay of a healthy, settled cluster.
	RequeueSteady time.Duration
	// ToolsImage provides the static shell for the pod start script.
	// Default: DefaultToolsImage.
	ToolsImage string
	// KVExtraArgs are appended to the keel-kv command line of every pod.
	KVExtraArgs string
}

func (r *KVClusterReconciler) podOptions() podOptions {
	return podOptions{ToolsImage: r.ToolsImage, ExtraArgs: r.KVExtraArgs}
}

// +kubebuilder:rbac:groups=keel.tonywonguf.dev,resources=kvclusters,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=keel.tonywonguf.dev,resources=kvclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=keel.tonywonguf.dev,resources=kvclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch

// memberView is what the operator sees of one pod.
type memberView struct {
	ordinal  int32
	pod      *corev1.Pod
	podReady bool
	status   *kvclient.Status
	err      error
}

func (v *memberView) id() uint64 { return uint64(v.ordinal) + 1 }

// observation is a snapshot of the cluster from the pods and their /status.
type observation struct {
	views   []memberView // index = ordinal, 0..replicas-1
	leader  *kvclient.Status
	members []kvclient.Member // as the leader reports them, sorted by id
	quorum  bool
	maxLag  uint64
}

func (o *observation) leaderID() uint64 {
	if o.leader == nil {
		return 0
	}
	return o.leader.ID
}

func (o *observation) hasMember(id uint64) bool {
	return slices.ContainsFunc(o.members, func(m kvclient.Member) bool { return m.ID == id })
}

func (o *observation) view(id uint64) *memberView {
	if id == 0 || id > uint64(len(o.views)) {
		return nil
	}
	return &o.views[id-1]
}

// responding is true when the member's pod is ready and answers /status.
func (o *observation) responding(id uint64) bool {
	v := o.view(id)
	return v != nil && v.podReady && v.status != nil
}

// healthy is true when the member responds, follows the current leader and
// its applied index is caught up with the leader's commit index.
func (o *observation) healthy(id uint64) bool {
	if !o.responding(id) || o.leader == nil {
		return false
	}
	st := o.view(id).status
	if st.Leader != o.leader.ID {
		return false
	}
	return st.Applied+o.maxLag >= o.leader.Commit
}

func (o *observation) readyCount() int32 {
	var n int32
	for _, m := range o.members {
		if o.healthy(m.ID) {
			n++
		}
	}
	return n
}

// Reconcile moves a KVCluster one safe step toward its spec.
func (r *KVClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	defer func() {
		result := "success"
		if err != nil {
			result = "error"
			reconcileErrors.WithLabelValues(req.Namespace, req.Name).Inc()
		}
		reconcileTotal.WithLabelValues(req.Namespace, req.Name, result).Inc()
	}()

	kc := &keelv1.KVCluster{}
	if err := r.Get(ctx, req.NamespacedName, kc); err != nil {
		if apierrors.IsNotFound(err) {
			deleteClusterGauges(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if !kc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	if err := r.ensureServices(ctx, kc); err != nil {
		return ctrl.Result{}, err
	}
	sts, created, err := r.ensureStatefulSet(ctx, kc)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.ensurePDB(ctx, kc, max(kc.Spec.Replicas, *sts.Spec.Replicas)); err != nil {
		return ctrl.Result{}, err
	}
	if created {
		obs := &observation{maxLag: r.maxLag()}
		return ctrl.Result{RequeueAfter: r.busy()}, r.updateStatus(ctx, kc, sts, obs, keelv1.PhaseCreating, "StatefulSet created")
	}

	obs, err := r.observe(ctx, kc, sts)
	if err != nil {
		return ctrl.Result{}, err
	}
	phase, msg, err := r.step(ctx, kc, sts, obs)
	if err != nil {
		_ = r.updateStatus(ctx, kc, sts, obs, phase, err.Error())
		return ctrl.Result{}, err
	}
	if err := r.updateStatus(ctx, kc, sts, obs, phase, msg); err != nil {
		return ctrl.Result{}, err
	}
	if phase == keelv1.PhaseRunning {
		return ctrl.Result{RequeueAfter: r.steady()}, nil
	}
	return ctrl.Result{RequeueAfter: r.busy()}, nil
}

func (r *KVClusterReconciler) maxLag() uint64 {
	if r.MaxAppliedLag == 0 {
		return DefaultMaxAppliedLag
	}
	return r.MaxAppliedLag
}

func (r *KVClusterReconciler) busy() time.Duration {
	if r.RequeueBusy == 0 {
		return DefaultRequeueBusy
	}
	return r.RequeueBusy
}

func (r *KVClusterReconciler) steady() time.Duration {
	if r.RequeueSteady == 0 {
		return DefaultRequeueSteady
	}
	return r.RequeueSteady
}

func (r *KVClusterReconciler) endpoint(kc *keelv1.KVCluster, ordinal int32) string {
	if r.Endpoint != nil {
		return r.Endpoint(kc, ordinal)
	}
	return DNSEndpoint(kc, ordinal)
}

func (r *KVClusterReconciler) ensureServices(ctx context.Context, kc *keelv1.KVCluster) error {
	peer := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: PeerServiceName(kc), Namespace: kc.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, peer, func() error {
		headlessService(kc, peer)
		return controllerutil.SetControllerReference(kc, peer, r.Scheme)
	}); err != nil {
		return fmt.Errorf("headless service: %w", err)
	}
	cs := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: kc.Name, Namespace: kc.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cs, func() error {
		clientService(kc, cs)
		return controllerutil.SetControllerReference(kc, cs, r.Scheme)
	}); err != nil {
		return fmt.Errorf("client service: %w", err)
	}
	return nil
}

func (r *KVClusterReconciler) ensurePDB(ctx context.Context, kc *keelv1.KVCluster, size int32) error {
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: kc.Name, Namespace: kc.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		podDisruptionBudget(kc, pdb, Quorum(size))
		return controllerutil.SetControllerReference(kc, pdb, r.Scheme)
	}); err != nil {
		return fmt.Errorf("pod disruption budget: %w", err)
	}
	return nil
}

// ensureStatefulSet creates the StatefulSet or keeps its template in sync.
// It never changes replicas of an existing StatefulSet.
func (r *KVClusterReconciler) ensureStatefulSet(ctx context.Context, kc *keelv1.KVCluster) (*appsv1.StatefulSet, bool, error) {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{Namespace: kc.Namespace, Name: kc.Name}, sts)
	if apierrors.IsNotFound(err) {
		sts = newStatefulSet(kc, r.podOptions())
		if err := controllerutil.SetControllerReference(kc, sts, r.Scheme); err != nil {
			return nil, false, err
		}
		if err := r.Create(ctx, sts); err != nil {
			return nil, false, fmt.Errorf("create statefulset: %w", err)
		}
		return sts, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	if !metav1.IsControlledBy(sts, kc) {
		return nil, false, fmt.Errorf("statefulset %s/%s exists and is not owned by this KVCluster", sts.Namespace, sts.Name)
	}
	want := sts.DeepCopy()
	setMutableStatefulSetFields(kc, want, r.podOptions())
	// DeepDerivative ignores fields that are unset in the desired object, so
	// defaults that the API server adds do not cause an update every time.
	if equality.Semantic.DeepDerivative(want.Spec.Template, sts.Spec.Template) &&
		equality.Semantic.DeepEqual(want.Spec.UpdateStrategy, sts.Spec.UpdateStrategy) &&
		equality.Semantic.DeepEqual(want.Spec.PersistentVolumeClaimRetentionPolicy, sts.Spec.PersistentVolumeClaimRetentionPolicy) &&
		equality.Semantic.DeepDerivative(want.Labels, sts.Labels) {
		return sts, false, nil
	}
	if err := r.Update(ctx, want); err != nil {
		return nil, false, fmt.Errorf("update statefulset: %w", err)
	}
	return want, false, nil
}

// observe reads the pods and the /status of each member.
func (r *KVClusterReconciler) observe(ctx context.Context, kc *keelv1.KVCluster, sts *appsv1.StatefulSet) (*observation, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(kc.Namespace), client.MatchingLabels(selectorLabels(kc))); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	n := *sts.Spec.Replicas
	obs := &observation{views: make([]memberView, n), maxLag: r.maxLag()}
	for i := range obs.views {
		obs.views[i].ordinal = int32(i)
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		ord, ok := podOrdinal(kc, p.Name)
		if !ok || ord >= n || !p.DeletionTimestamp.IsZero() {
			continue
		}
		obs.views[ord].pod = p
		obs.views[ord].podReady = podReady(p)
	}
	for i := range obs.views {
		v := &obs.views[i]
		if v.pod == nil || v.pod.Status.Phase != corev1.PodRunning {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, kvStatusTimeout)
		v.status, v.err = r.KV.Status(cctx, r.endpoint(kc, v.ordinal))
		cancel()
		if v.status != nil && v.status.ID != v.id() {
			v.err = fmt.Errorf("pod %s reports raft id %d, want %d", v.pod.Name, v.status.ID, v.id())
			v.status = nil
		}
	}

	// The leader is the member that the highest term names, if that member
	// itself answers and agrees that it leads.
	var best *kvclient.Status
	for i := range obs.views {
		st := obs.views[i].status
		if st == nil || st.Leader == 0 {
			continue
		}
		if best == nil || st.Term > best.Term {
			best = st
		}
	}
	if best != nil {
		if lv := obs.view(best.Leader); lv != nil && lv.status != nil && lv.status.Leader == lv.status.ID && lv.status.Term >= best.Term {
			obs.leader = lv.status
			// Learners do not vote, so they do not count for quorum.
			obs.members = slices.DeleteFunc(slices.Clone(lv.status.Members), func(m kvclient.Member) bool { return m.Learner })
			slices.SortFunc(obs.members, func(a, b kvclient.Member) int { return cmp.Compare(a.ID, b.ID) })
		}
	}
	if obs.leader != nil && len(obs.members) > 0 {
		var up int32
		for _, m := range obs.members {
			if obs.responding(m.ID) {
				up++
			}
		}
		obs.quorum = up >= Quorum(int32(len(obs.members)))
	}
	return obs, nil
}

// step takes at most one disruptive action. It returns the phase for the status.
func (r *KVClusterReconciler) step(ctx context.Context, kc *keelv1.KVCluster, sts *appsv1.StatefulSet, obs *observation) (string, string, error) {
	logger := log.FromContext(ctx)
	cur := *sts.Spec.Replicas
	want := kc.Spec.Replicas

	if !obs.quorum {
		return keelv1.PhaseDegraded, "no leader or no quorum; waiting, no action taken", nil
	}
	leader := obs.leader.ID
	leaderURL := r.endpoint(kc, int32(leader)-1)

	// 1. A member was added but the StatefulSet was not raised yet: raise it.
	if obs.hasMember(uint64(cur) + 1) {
		return keelv1.PhaseScaling, "raising replicas for an added member", r.setReplicas(ctx, kc, sts, cur+1, "scale_up")
	}
	// 2. The highest member was removed but its pod still exists: lower replicas.
	if want < cur && cur > BootstrapMembers && !obs.hasMember(uint64(cur)) {
		return keelv1.PhaseScaling, "lowering replicas after member removal", r.setReplicas(ctx, kc, sts, cur-1, "scale_down")
	}
	// 3. Every pod must be a member. Repair a member that is missing.
	for id := uint64(1); id <= uint64(cur); id++ {
		if !obs.hasMember(id) {
			if !r.allHealthy(obs) {
				return keelv1.PhaseScaling, fmt.Sprintf("member %d missing; waiting for a healthy cluster", id), nil
			}
			logger.Info("adding missing member", "id", id)
			if err := r.addMember(ctx, kc, leaderURL, id); err != nil {
				return keelv1.PhaseScaling, "", err
			}
			return keelv1.PhaseScaling, fmt.Sprintf("added missing member %d", id), nil
		}
	}
	// 4. Never take a step while a member is down or behind. The highest member
	// can go although it is not healthy, if all others are: this takes back a
	// scale-up with a pod that cannot start.
	if !r.allHealthy(obs) && (want >= cur || !r.allHealthy(obs, uint64(cur))) {
		// Available stays true (there is a quorum); Degraded here means a
		// member is down or behind while nothing else is in progress.
		phase := keelv1.PhaseDegraded
		switch {
		case want != cur:
			phase = keelv1.PhaseScaling
		case len(r.outdated(sts, obs)) > 0:
			phase = keelv1.PhaseUpgrading
		}
		return phase, "waiting for all members to be ready and caught up", nil
	}
	// 5. Scale up: add the member to raft first, then raise replicas.
	if want > cur {
		id := uint64(cur) + 1
		logger.Info("scale up", "id", id)
		if err := r.addMember(ctx, kc, leaderURL, id); err != nil {
			return keelv1.PhaseScaling, "", err
		}
		return keelv1.PhaseScaling, fmt.Sprintf("added member %d", id), r.setReplicas(ctx, kc, sts, cur+1, "scale_up")
	}
	// 6. Scale down: move leadership off the highest member, remove it from
	// raft, then lower replicas.
	if want < cur {
		id := uint64(cur)
		if leader == id {
			to := r.transferTarget(obs, id, sts)
			if to == 0 {
				return keelv1.PhaseScaling, "no healthy transfer target", nil
			}
			logger.Info("transfer leadership before removal", "from", id, "to", to)
			return keelv1.PhaseScaling, fmt.Sprintf("leadership moving %d -> %d", id, to), r.transfer(ctx, kc, leaderURL, to)
		}
		logger.Info("scale down", "id", id)
		cctx, cancel := context.WithTimeout(ctx, kvAdminTimeout)
		err := r.KV.RemoveMember(cctx, leaderURL, id)
		cancel()
		if err != nil {
			return keelv1.PhaseScaling, "", fmt.Errorf("remove member %d: %w", id, err)
		}
		actionsTotal.WithLabelValues(kc.Namespace, kc.Name, "remove_member").Inc()
		return keelv1.PhaseScaling, fmt.Sprintf("removed member %d", id), r.setReplicas(ctx, kc, sts, cur-1, "scale_down")
	}
	// 7. Rolling upgrade: followers one at a time, the leader last.
	outdated := r.outdated(sts, obs)
	if len(outdated) == 0 {
		return keelv1.PhaseRunning, "cluster settled", nil
	}
	for i := len(outdated) - 1; i >= 0; i-- {
		v := outdated[i]
		if v.id() == leader {
			continue
		}
		logger.Info("upgrade follower", "pod", v.pod.Name)
		return keelv1.PhaseUpgrading, fmt.Sprintf("restarting follower %s", v.pod.Name), r.deletePod(ctx, kc, v.pod)
	}
	to := r.transferTarget(obs, leader, sts)
	if to == 0 {
		return keelv1.PhaseUpgrading, "no healthy transfer target for the leader", nil
	}
	logger.Info("transfer leadership before leader upgrade", "from", leader, "to", to)
	return keelv1.PhaseUpgrading, fmt.Sprintf("leadership moving %d -> %d before upgrade", leader, to), r.transfer(ctx, kc, leaderURL, to)
}

// allHealthy ignores the members in except.
func (r *KVClusterReconciler) allHealthy(obs *observation, except ...uint64) bool {
	for _, m := range obs.members {
		if !obs.healthy(m.ID) && !slices.Contains(except, m.ID) {
			return false
		}
	}
	return true
}

// outdated returns the member pods whose revision is not the update revision,
// in ordinal order.
func (r *KVClusterReconciler) outdated(sts *appsv1.StatefulSet, obs *observation) []*memberView {
	rev := sts.Status.UpdateRevision
	if rev == "" {
		return nil
	}
	var out []*memberView
	for i := range obs.views {
		v := &obs.views[i]
		if v.pod != nil && v.pod.Labels[RevisionLabel] != rev {
			out = append(out, v)
		}
	}
	return out
}

// transferTarget picks a healthy follower other than from. It prefers a
// member on the update revision, then the highest applied index, then the
// lowest id. It returns 0 when there is none.
func (r *KVClusterReconciler) transferTarget(obs *observation, from uint64, sts *appsv1.StatefulSet) uint64 {
	var best uint64
	bestScore := func(id uint64) (int, uint64) {
		v := obs.view(id)
		upd := 0
		if sts.Status.UpdateRevision == "" || v.pod.Labels[RevisionLabel] == sts.Status.UpdateRevision {
			upd = 1
		}
		return upd, v.status.Applied
	}
	for _, m := range obs.members {
		if m.ID == from || m.ID > uint64(len(obs.views)) || !obs.healthy(m.ID) {
			continue
		}
		if best == 0 {
			best = m.ID
			continue
		}
		bu, ba := bestScore(best)
		mu, ma := bestScore(m.ID)
		if mu > bu || (mu == bu && ma > ba) {
			best = m.ID
		}
	}
	return best
}

func (r *KVClusterReconciler) addMember(ctx context.Context, kc *keelv1.KVCluster, leaderURL string, id uint64) error {
	cctx, cancel := context.WithTimeout(ctx, kvAdminTimeout)
	defer cancel()
	if err := r.KV.AddMember(cctx, leaderURL, id, PeerURL(kc, id)); err != nil {
		return fmt.Errorf("add member %d: %w", id, err)
	}
	actionsTotal.WithLabelValues(kc.Namespace, kc.Name, "add_member").Inc()
	return nil
}

func (r *KVClusterReconciler) transfer(ctx context.Context, kc *keelv1.KVCluster, leaderURL string, to uint64) error {
	cctx, cancel := context.WithTimeout(ctx, kvAdminTimeout)
	defer cancel()
	if err := r.KV.TransferLeader(cctx, leaderURL, to); err != nil {
		return fmt.Errorf("transfer leadership to %d: %w", to, err)
	}
	actionsTotal.WithLabelValues(kc.Namespace, kc.Name, "transfer_leader").Inc()
	return nil
}

func (r *KVClusterReconciler) setReplicas(ctx context.Context, kc *keelv1.KVCluster, sts *appsv1.StatefulSet, n int32, action string) error {
	patch := client.MergeFrom(sts.DeepCopy())
	sts.Spec.Replicas = ptr.To(n)
	if err := r.Patch(ctx, sts, patch); err != nil {
		return fmt.Errorf("set statefulset replicas to %d: %w", n, err)
	}
	actionsTotal.WithLabelValues(kc.Namespace, kc.Name, action).Inc()
	return nil
}

func (r *KVClusterReconciler) deletePod(ctx context.Context, kc *keelv1.KVCluster, pod *corev1.Pod) error {
	if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete pod %s: %w", pod.Name, err)
	}
	actionsTotal.WithLabelValues(kc.Namespace, kc.Name, "delete_pod").Inc()
	return nil
}

func (r *KVClusterReconciler) updateStatus(ctx context.Context, kc *keelv1.KVCluster, sts *appsv1.StatefulSet, obs *observation, phase, msg string) error {
	orig := kc.DeepCopy()
	st := &kc.Status
	st.Replicas = *sts.Spec.Replicas
	st.Phase = phase
	st.ObservedGeneration = kc.Generation
	st.Leader = int64(obs.leaderID())
	st.Term = 0
	if obs.leader != nil {
		st.Term = int64(obs.leader.Term)
	}
	st.ReadyReplicas = obs.readyCount()
	st.Members = nil
	for _, m := range obs.members {
		st.Members = append(st.Members, keelv1.Member{ID: int64(m.ID), PeerURL: m.PeerURL, Ready: obs.healthy(m.ID)})
	}

	avail := metav1.Condition{Type: keelv1.ConditionAvailable, Status: metav1.ConditionFalse, Reason: "NoQuorum", Message: msg, ObservedGeneration: kc.Generation}
	if obs.quorum {
		avail.Status, avail.Reason = metav1.ConditionTrue, "Quorum"
	}
	meta.SetStatusCondition(&st.Conditions, avail)
	prog := metav1.Condition{Type: keelv1.ConditionProgressing, Status: metav1.ConditionFalse, Reason: phase, Message: msg, ObservedGeneration: kc.Generation}
	if phase == keelv1.PhaseCreating || phase == keelv1.PhaseScaling || phase == keelv1.PhaseUpgrading {
		prog.Status = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&st.Conditions, prog)

	membersGauge.WithLabelValues(kc.Namespace, kc.Name).Set(float64(len(obs.members)))
	readyMembersGauge.WithLabelValues(kc.Namespace, kc.Name).Set(float64(st.ReadyReplicas))
	leaderGauge.WithLabelValues(kc.Namespace, kc.Name).Set(float64(obs.leaderID()))
	q := 0.0
	if obs.quorum {
		q = 1
	}
	quorumGauge.WithLabelValues(kc.Namespace, kc.Name).Set(q)

	if equality.Semantic.DeepEqual(orig.Status, kc.Status) {
		return nil
	}
	if err := r.Status().Patch(ctx, kc, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("update status: %w", err)
	}
	return nil
}

func podOrdinal(kc *keelv1.KVCluster, name string) (int32, bool) {
	rest, ok := strings.CutPrefix(name, kc.Name+"-")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(rest, 10, 32)
	if err != nil || n < 0 {
		return 0, false
	}
	return int32(n), true
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// SetupWithManager registers the controller. Pod events of a cluster wake its
// reconcile, so upgrades move on as soon as a pod is ready.
func (r *KVClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&keelv1.KVCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []ctrl.Request {
			l := o.GetLabels()
			if l[labelName] != "keel-kv" || l[labelInstance] == "" {
				return nil
			}
			return []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: l[labelInstance]}}}
		})).
		Named("kvcluster").
		Complete(r)
}
