package store

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/tonywonguf/keel/internal/lsm"
)

// metrics belong to one node. Each node has its own registry, so that several
// nodes can run in one process.
type metrics struct {
	reg            *prometheus.Registry
	elected        int
	leaderChanges  prometheus.Counter
	isLeader       prometheus.Gauge
	term           prometheus.Gauge
	commit         prometheus.Gauge
	applied        prometheus.Gauge
	tables         prometheus.Gauge
	debt           prometheus.Gauge
	writes         prometheus.Histogram
	syncs          prometheus.Histogram
	jobs           *prometheus.HistogramVec
	written        *prometheus.CounterVec
	requests       *prometheus.CounterVec
	requestLatency *prometheus.HistogramVec
}

func newMetrics(withProcess bool) *metrics {
	m := &metrics{reg: prometheus.NewRegistry()}
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "keel_kv_" + name, Help: help})
		m.reg.MustRegister(g)
		return g
	}
	m.isLeader = gauge("is_leader", "1 if this node is the raft leader, else 0.")
	m.term = gauge("term", "Current raft term.")
	m.commit = gauge("commit_index", "Raft commit index.")
	m.applied = gauge("applied_index", "Index of the last entry applied to the tree.")
	m.tables = gauge("tables", "Table files of the tree.")
	m.debt = gauge("merge_debt", "Memory tables that the merges are behind. Above 8 this node makes writes slower.")
	m.leaderChanges = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "keel_kv_leader_changes_total",
		Help: "Number of times this node saw a new leader.",
	})
	m.writes = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "keel_kv_proposal_duration_seconds",
		Help:    "Time from proposal to apply on this node, for successful writes.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
	})
	m.syncs = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "keel_kv_log_sync_duration_seconds",
		Help:    "Time of one write and sync of the log.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	})
	m.jobs = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "keel_kv_tree_job_duration_seconds",
		Help:    "Time of one flush or merge of the tree.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 14),
	}, []string{"job"})
	m.written = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "keel_kv_tree_written_bytes_total",
		Help: "Bytes in table files that flushes and merges wrote.",
	}, []string{"job"})
	m.requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "keel_kv_http_requests_total",
		Help: "Client API requests by route and status code.",
	}, []string{"route", "code"})
	m.requestLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "keel_kv_http_request_duration_seconds",
		Help:    "Client API request duration by route, as the server sees it.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
	}, []string{"route"})
	m.reg.MustRegister(m.leaderChanges, m.writes, m.syncs, m.jobs, m.written, m.requests, m.requestLatency)
	if withProcess {
		m.reg.MustRegister(collectors.NewGoCollector(),
			collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}
	return m
}

// publish is called in the loop.
func (x *metrics) publish(m *member) {
	x.leaderChanges.Add(float64(m.elected - x.elected))
	x.elected = m.elected
	x.isLeader.Set(0)
	if m.leads {
		x.isLeader.Set(1)
	}
	x.term.Set(float64(m.hard.GetTerm()))
	x.commit.Set(float64(max(m.hard.GetCommit(), m.applied)))
	x.applied.Set(float64(m.applied))
	x.tables.Set(float64(len(m.man.Tables)))
	x.debt.Set(m.debt)
}

func (x *metrics) job(j *lsm.Job, took time.Duration) {
	name := "merge"
	if j.Flush() {
		name = "flush"
	}
	x.jobs.WithLabelValues(name).Observe(took.Seconds())
	x.written.WithLabelValues(name).Add(float64(j.Written()))
}
