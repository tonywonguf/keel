package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Operator metrics. controller-runtime serves them on its metrics endpoint,
// next to its own controller_runtime_reconcile_* series.
var (
	reconcileTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "keel_operator_reconcile_total",
		Help: "Reconciles of a KVCluster by result (success or error).",
	}, []string{"namespace", "name", "result"})

	reconcileErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "keel_operator_reconcile_errors_total",
		Help: "Reconciles of a KVCluster that returned an error.",
	}, []string{"namespace", "name"})

	actionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "keel_operator_actions_total",
		Help: "Disruptive actions by kind: add_member, promote_member, remove_member, transfer_leader, scale_up, scale_down, delete_pod.",
	}, []string{"namespace", "name", "action"})

	membersGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "keel_kvcluster_members",
		Help: "Raft members with a vote, as the leader reports them.",
	}, []string{"namespace", "name"})

	readyMembersGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "keel_kvcluster_ready_members",
		Help: "Raft members that are ready and caught up.",
	}, []string{"namespace", "name"})

	leaderGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "keel_kvcluster_leader_id",
		Help: "Raft id of the leader, 0 when there is no known leader.",
	}, []string{"namespace", "name"})

	quorumGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "keel_kvcluster_quorum",
		Help: "1 when the cluster has a leader and a quorum, else 0.",
	}, []string{"namespace", "name"})
)

func init() {
	ctrlmetrics.Registry.MustRegister(reconcileTotal, reconcileErrors, actionsTotal,
		membersGauge, readyMembersGauge, leaderGauge, quorumGauge)
}

func deleteClusterGauges(namespace, name string) {
	for _, g := range []*prometheus.GaugeVec{membersGauge, readyMembersGauge, leaderGauge, quorumGauge} {
		g.DeleteLabelValues(namespace, name)
	}
}
