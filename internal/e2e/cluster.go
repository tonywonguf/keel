package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
	"github.com/tonywonguf/keel/internal/controller"
	"github.com/tonywonguf/keel/internal/kvclient"
)

// Cluster observes and changes one KVCluster from inside Kubernetes.
type Cluster struct {
	K8s       client.Client
	Namespace string
	Name      string
	HTTP      *http.Client
}

// Member is one pod with its raft status (nil if it did not answer).
type Member struct {
	Ordinal int32
	Pod     *corev1.Pod
	Status  *kvclient.Status
}

// ID is the raft id that the pod reports, or 0 if it did not answer. A pod name
// gets a new raft id each time the cluster grows again.
func (m Member) ID() uint64 {
	if m.Status == nil {
		return 0
	}
	return m.Status.ID
}

// URL is the client API base URL of the member's pod IP.
func (m Member) URL() string {
	return fmt.Sprintf("http://%s:%d", m.Pod.Status.PodIP, controller.ClientPort)
}

// ServiceURL is the base URL of the client Service.
func (c *Cluster) ServiceURL() string {
	return fmt.Sprintf("http://%s.%s.svc:%d", c.Name, c.Namespace, controller.ClientPort)
}

// KVCluster reads the custom resource.
func (c *Cluster) KVCluster(ctx context.Context) (*keelv1.KVCluster, error) {
	kc := &keelv1.KVCluster{}
	return kc, c.K8s.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: c.Name}, kc)
}

// StatefulSet reads the StatefulSet of the cluster.
func (c *Cluster) StatefulSet(ctx context.Context) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{}
	return sts, c.K8s.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: c.Name}, sts)
}

// Pods lists the live pods of the cluster (not being deleted), by ordinal.
func (c *Cluster) Pods(ctx context.Context) (map[int32]*corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := c.K8s.List(ctx, pods, client.InNamespace(c.Namespace), client.MatchingLabels{
		"app.kubernetes.io/name": "keel-kv", "app.kubernetes.io/instance": c.Name,
	}); err != nil {
		return nil, err
	}
	out := map[int32]*corev1.Pod{}
	for i := range pods.Items {
		p := &pods.Items[i]
		ord, ok := Ordinal(c.Name, p.Name)
		if !ok || p.DeletionTimestamp != nil {
			continue
		}
		out[ord] = p
	}
	return out, nil
}

// Ordinal parses the ordinal from pod name "<cluster>-<i>".
func Ordinal(cluster, pod string) (int32, bool) {
	rest, ok := strings.CutPrefix(pod, cluster+"-")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(rest, 10, 32)
	if err != nil || n < 0 {
		return 0, false
	}
	return int32(n), true
}

// Members lists the pods and asks each running pod with an IP for /status.
func (c *Cluster) Members(ctx context.Context) ([]Member, error) {
	pods, err := c.Pods(ctx)
	if err != nil {
		return nil, err
	}
	var out []Member
	for ord, p := range pods {
		m := Member{Ordinal: ord, Pod: p}
		if p.Status.PodIP != "" && p.Status.Phase == corev1.PodRunning {
			m.Status, _ = c.Status(ctx, m.URL())
		}
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b Member) int { return int(a.Ordinal - b.Ordinal) })
	return out, nil
}

// Status calls GET /status on one pod.
func (c *Cluster) Status(ctx context.Context, base string) (*kvclient.Status, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/status", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status: http %d", resp.StatusCode)
	}
	st := &kvclient.Status{}
	return st, json.NewDecoder(resp.Body).Decode(st)
}

// Leader returns the member that says it leads with the highest term.
func Leader(ms []Member) (Member, bool) {
	var best Member
	found := false
	for _, m := range ms {
		if m.Status == nil || m.Status.Leader != m.Status.ID {
			continue
		}
		if !found || m.Status.Term > best.Status.Term {
			best, found = m, true
		}
	}
	return best, found
}

// Healthy reports whether n members exist, every pod is ready, every member
// names the same leader in the same term, and the members of the leader are
// exactly these pods, all with a vote. It returns a reason when it is not
// healthy.
func Healthy(ms []Member, n int) (bool, string) {
	if len(ms) != n {
		return false, fmt.Sprintf("%d pods, want %d", len(ms), n)
	}
	lead, ok := Leader(ms)
	if !ok {
		return false, "no leader"
	}
	for _, m := range ms {
		if !PodReady(m.Pod) {
			return false, fmt.Sprintf("pod %s not ready", m.Pod.Name)
		}
		if m.Status == nil {
			return false, fmt.Sprintf("pod %s did not answer /status", m.Pod.Name)
		}
		if m.Status.Leader != lead.ID() || m.Status.Term != lead.Status.Term {
			return false, fmt.Sprintf("pod %s follows %d in term %d, leader %d term %d",
				m.Pod.Name, m.Status.Leader, m.Status.Term, lead.ID(), lead.Status.Term)
		}
	}
	for _, m := range ms {
		if !slices.ContainsFunc(lead.Status.Members, func(x kvclient.Member) bool {
			return x.ID == m.ID() && !x.Learner && strings.HasPrefix(x.PeerURL, "http://"+m.Pod.Name+".")
		}) {
			return false, fmt.Sprintf("pod %s with id %d is not in the members %v", m.Pod.Name, m.ID(), lead.Status.Members)
		}
	}
	if got := len(lead.Status.Members); got != n {
		return false, fmt.Sprintf("leader reports %d members, want %d", got, n)
	}
	return true, ""
}

// MemberIDs returns the sorted voter ids of a status.
func MemberIDs(st *kvclient.Status) []uint64 {
	var ids []uint64
	for _, m := range st.Members {
		if !m.Learner {
			ids = append(ids, m.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

// PodReady reports whether the pod has condition Ready=True.
func PodReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// WaitHealthy waits until the cluster has n healthy members and the
// KVCluster reports phase Running with n ready replicas.
func (c *Cluster) WaitHealthy(ctx context.Context, n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	reason := ""
	for time.Now().Before(deadline) {
		ms, err := c.Members(ctx)
		if err != nil {
			reason = err.Error()
		} else if ok, why := Healthy(ms, n); !ok {
			reason = why
		} else if kc, err := c.KVCluster(ctx); err != nil {
			reason = err.Error()
		} else if kc.Status.Phase != keelv1.PhaseRunning || int(kc.Status.ReadyReplicas) != n || int(kc.Spec.Replicas) != n {
			reason = fmt.Sprintf("kvcluster phase %s ready %d spec %d", kc.Status.Phase, kc.Status.ReadyReplicas, kc.Spec.Replicas)
		} else {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("cluster not healthy after %v: %s", timeout, reason)
}

// WaitLeader polls the given members (by pod IP, no API server call) until one
// other than not (0: any) says it leads in a term above minTerm. It returns the
// new leader id.
func (c *Cluster) WaitLeader(ctx context.Context, ms []Member, not, minTerm uint64, timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	excluded := func(m Member) bool { return not != 0 && m.ID() == not }
	for time.Now().Before(deadline) {
		polled := make([]Member, 0, len(ms))
		for _, m := range ms {
			if excluded(m) || m.Pod.Status.PodIP == "" {
				continue
			}
			if m.Status, _ = c.Status(ctx, m.URL()); !excluded(m) {
				polled = append(polled, m)
			}
		}
		if l, ok := Leader(polled); ok && l.Status.Term > minTerm {
			return l.ID(), nil
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0, fmt.Errorf("no new leader after %v", timeout)
}

// WaitServing polls GET url+"/readyz" until it returns 200 OK n times in a
// row, or until timeout. A Service can refuse connections for a short time
// after its pods are ready, until kube-proxy has programmed the endpoints on
// every node.
func WaitServing(ctx context.Context, h *http.Client, url string, n int, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ok := 0
	var last error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/readyz", nil)
		if err != nil {
			return err
		}
		resp, err := h.Do(req)
		switch {
		case err != nil:
			// Keep the real cause, not the deadline of the last try.
			if ctx.Err() == nil || last == nil {
				last = err
			}
			ok = 0
		case resp.StatusCode != http.StatusOK:
			resp.Body.Close()
			ok, last = 0, fmt.Errorf("readyz: %s", resp.Status)
		default:
			resp.Body.Close()
			ok++
			if ok >= n {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s not serving after %v: %v", url, timeout, last)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
