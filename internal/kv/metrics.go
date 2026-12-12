package kv

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are per node. Each node has its own registry, so several nodes can
// run in one process (the in-process cluster tests do this).
type metrics struct {
	reg             *prometheus.Registry
	leaderChanges   prometheus.Counter
	isLeader        prometheus.Gauge
	term            prometheus.Gauge
	commit          prometheus.Gauge
	applied         prometheus.Gauge
	proposalLatency prometheus.Histogram
	requests        *prometheus.CounterVec
	requestLatency  *prometheus.HistogramVec
	snapshots       prometheus.Counter
}

func newMetrics(withProcess bool) *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		leaderChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "keel_kv_leader_changes_total",
			Help: "Number of times this node saw a new leader.",
		}),
		isLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "keel_kv_is_leader",
			Help: "1 if this node is the raft leader, else 0.",
		}),
		term: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "keel_kv_term",
			Help: "Current raft term.",
		}),
		commit: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "keel_kv_commit_index",
			Help: "Raft commit index.",
		}),
		applied: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "keel_kv_applied_index",
			Help: "Index of the last entry applied to the state machine.",
		}),
		proposalLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "keel_kv_proposal_duration_seconds",
			Help:    "Time from proposal to apply on this node, for successful writes.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
		}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "keel_kv_http_requests_total",
			Help: "Client API requests by route and status code.",
		}, []string{"route", "code"}),
		requestLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "keel_kv_http_request_duration_seconds",
			Help:    "Client API request duration by route, as the server sees it.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
		}, []string{"route"}),
		snapshots: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "keel_kv_snapshots_total",
			Help: "Snapshots taken or installed by this node.",
		}),
	}
	m.reg.MustRegister(m.leaderChanges, m.isLeader, m.term, m.commit, m.applied,
		m.proposalLatency, m.requests, m.requestLatency, m.snapshots)
	if withProcess {
		m.reg.MustRegister(collectors.NewGoCollector(),
			collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}
	return m
}
