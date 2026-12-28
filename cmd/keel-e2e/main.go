// Command keel-e2e is the end-to-end driver. It runs as a pod inside the
// Kubernetes cluster next to a KVCluster, so it reaches the client Service
// and every pod IP directly. It runs these phases in order and writes the
// results to --out:
//
//	basic       wait until the cluster is ready, write and read through the Service
//	scale       scale 3 to 5 to 3 and check the raft membership
//	kills       force-delete the leader pod --kills times under load
//	partitions  isolate the leader with the fault injector --partitions times
//	upgrade     change the image tag under load (rolling upgrade)
//
// During kills, partitions and upgrade a workload of clients records a
// history that porcupine checks, and a prober writes a new key every
// --probe-interval. Every acknowledged probe must be readable at the end.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	keelv1 "github.com/tonywonguf/keel/api/v1alpha1"
	"github.com/tonywonguf/keel/internal/controller"
	"github.com/tonywonguf/keel/internal/e2e"
	"github.com/tonywonguf/keel/internal/history"
)

type config struct {
	namespace     string
	name          string
	out           string
	phases        string
	kills         int
	partitions    int
	partitionHold time.Duration
	upgradeImage  string
	probeInterval time.Duration
	clients       int
	keys          int
	checkTimeout  time.Duration
	settle        time.Duration
}

// killResult is one leader kill. Durations count from the delete call.
type killResult struct {
	N          int     `json:"n"`
	OldLeader  uint64  `json:"old_leader"`
	NewLeader  uint64  `json:"new_leader"`
	OldTerm    uint64  `json:"old_term"`
	DeadMS     float64 `json:"kill_to_dead_ms"`    // old leader stops answering /healthz
	LeaderMS   float64 `json:"kill_to_leader_ms"`  // a survivor says it leads
	AckMS      float64 `json:"kill_to_ack_ms"`     // first ack of a probe sent after the old leader died
	DeadAckMS  float64 `json:"dead_to_ack_ms"`     // same ack, from the death
	GapMS      float64 `json:"longest_ack_gap_ms"` // longest gap between probe acks around the kill
	RecoveryMS float64 `json:"kill_to_healthy_ms"` // all members ready again
	Error      string  `json:"error,omitempty"`
}

type partitionResult struct {
	N          int     `json:"n"`
	OldLeader  uint64  `json:"old_leader"`
	NewLeader  uint64  `json:"new_leader"`
	LeaderMS   float64 `json:"partition_to_new_leader_ms"`
	StepDownMS float64 `json:"partition_to_step_down_ms"` // isolated leader stops claiming to lead
	AckMS      float64 `json:"partition_to_ack_ms"`       // first ack of a probe sent after the partition
	GapMS      float64 `json:"longest_ack_gap_ms"`
	HealedMS   float64 `json:"heal_to_healthy_ms"`
	Error      string  `json:"error,omitempty"`
}

type linResult struct {
	Ops     history.Counts `json:"ops"`
	Result  string         `json:"result"` // Ok, Illegal or Unknown (timeout)
	CheckMS float64        `json:"check_ms"`
	// Writes that were not sent, writes the server did not apply, failed reads.
	NotSent    int `json:"writes_not_sent"`
	NotApplied int `json:"writes_not_applied"`
	FailedRead int `json:"failed_reads"`
}

type phaseLoad struct {
	Lin         linResult      `json:"linearizability"`
	Probes      int            `json:"probes"`
	ProbesOK    int            `json:"probes_acked"`
	ProbeSkip   int            `json:"probe_ticks_skipped"`
	Durability  e2e.LostResult `json:"acked_probe_readback"`
	WriteLatOK  e2e.Summary    `json:"acked_probe_latency"`
	DurationSec float64        `json:"duration_s"`
}

type scaleStep struct {
	From    int      `json:"from"`
	To      int      `json:"to"`
	Seconds float64  `json:"seconds"`
	Members []uint64 `json:"members"`
	Pods    []string `json:"pods"`
	PVCs    int      `json:"pvcs"`
	Error   string   `json:"error,omitempty"`
}

type upgradeResult struct {
	FromImage      string    `json:"from_image"`
	ToImage        string    `json:"to_image"`
	Seconds        float64   `json:"seconds"`
	LeaderChanges  int       `json:"leader_changes_seen"`
	LeaderSequence []uint64  `json:"leader_sequence"`
	Load           phaseLoad `json:"load"`
	Error          string    `json:"error,omitempty"`
}

type summary struct {
	Started    time.Time              `json:"started"`
	Finished   time.Time              `json:"finished"`
	Config     map[string]string      `json:"config"`
	Basic      string                 `json:"basic"`
	Scale      []scaleStep            `json:"scale,omitempty"`
	Kills      []killResult           `json:"kills,omitempty"`
	KillStats  map[string]e2e.Summary `json:"kill_stats,omitempty"`
	KillLoad   *phaseLoad             `json:"kill_load,omitempty"`
	Crashes    []killResult           `json:"crashes,omitempty"`
	CrashStats map[string]e2e.Summary `json:"crash_stats,omitempty"`
	CrashLoad  *phaseLoad             `json:"crash_load,omitempty"`
	Parts      []partitionResult      `json:"partitions,omitempty"`
	PartStats  map[string]e2e.Summary `json:"partition_stats,omitempty"`
	PartLoad   *phaseLoad             `json:"partition_load,omitempty"`
	Upgrade    *upgradeResult         `json:"upgrade,omitempty"`
	Failures   []string               `json:"failures,omitempty"`
}

type driver struct {
	cfg   config
	c     *e2e.Cluster
	start time.Time
	sum   summary
	logf  func(string, ...any)
}

func main() {
	var cfg config
	flag.StringVar(&cfg.namespace, "namespace", "keel-e2e", "namespace of the KVCluster")
	flag.StringVar(&cfg.name, "name", "kv", "name of the KVCluster")
	flag.StringVar(&cfg.out, "out", "/results", "output directory")
	flag.StringVar(&cfg.phases, "phases", "basic,scale,kills,crashes,partitions,upgrade", "phases to run, in this order")
	flag.IntVar(&cfg.kills, "kills", 50, "leader pod kills (force delete) and, separately, leader crashes")
	flag.IntVar(&cfg.partitions, "partitions", 10, "leader partitions")
	flag.DurationVar(&cfg.partitionHold, "partition-hold", 6*time.Second, "how long a partition lasts")
	flag.StringVar(&cfg.upgradeImage, "upgrade-image", "", "image for the rolling upgrade")
	flag.DurationVar(&cfg.probeInterval, "probe-interval", 20*time.Millisecond, "time between probe writes")
	flag.IntVar(&cfg.clients, "clients", 6, "workload clients")
	flag.IntVar(&cfg.keys, "keys", 24, "workload keys")
	flag.DurationVar(&cfg.checkTimeout, "check-timeout", 10*time.Minute, "porcupine time limit per history")
	flag.DurationVar(&cfg.settle, "settle", 2*time.Second, "wait after the cluster is healthy before the next fault")
	checkFile := flag.String("check-history", "", "only check a saved history (.jsonl.gz) with porcupine and exit")
	corrupt := flag.Bool("corrupt", false, "with --check-history: change one acknowledged read to a value never written first; the check must then fail")
	flag.Parse()

	if *checkFile != "" {
		os.Exit(checkHistory(*checkFile, *corrupt, cfg.checkTimeout))
	}
	if err := os.MkdirAll(cfg.out, 0o755); err != nil {
		log.Fatal(err)
	}
	lf, err := os.Create(filepath.Join(cfg.out, "driver.log"))
	if err != nil {
		log.Fatal(err)
	}
	logger := log.New(&teeWriter{a: os.Stdout, b: lf}, "", log.LstdFlags|log.Lmicroseconds)

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(keelv1.AddToScheme(scheme))
	k8s, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		logger.Fatal(err)
	}
	d := &driver{
		cfg:   cfg,
		c:     &e2e.Cluster{K8s: k8s, Namespace: cfg.namespace, Name: cfg.name, HTTP: &http.Client{Timeout: 300 * time.Millisecond}},
		start: time.Now(),
		logf:  logger.Printf,
	}
	d.sum.Started = d.start.UTC()
	d.sum.Config = map[string]string{}
	flag.VisitAll(func(f *flag.Flag) { d.sum.Config[f.Name] = f.Value.String() })

	ctx := context.Background()
	for _, ph := range strings.Split(cfg.phases, ",") {
		d.logf("=== phase %s", ph)
		var err error
		switch ph {
		case "basic":
			err = d.basic(ctx)
		case "scale":
			err = d.scale(ctx)
		case "kills":
			err = d.killPhase(ctx, "kills")
		case "crashes":
			err = d.killPhase(ctx, "crashes")
		case "partitions":
			err = d.partitionPhase(ctx)
		case "upgrade":
			err = d.upgrade(ctx)
		default:
			err = fmt.Errorf("unknown phase %q", ph)
		}
		if err != nil {
			d.fail("%s: %v", ph, err)
		}
		d.write()
	}
	d.sum.Finished = time.Now().UTC()
	d.write()
	d.logf("=== done; failures: %d", len(d.sum.Failures))
	if len(d.sum.Failures) > 0 {
		os.Exit(1)
	}
}

type teeWriter struct {
	a, b interface{ Write([]byte) (int, error) }
}

func (t *teeWriter) Write(p []byte) (int, error) {
	_, _ = t.b.Write(p)
	return t.a.Write(p)
}

func (d *driver) fail(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	d.logf("FAIL %s", msg)
	d.sum.Failures = append(d.sum.Failures, msg)
}

func (d *driver) now() time.Duration { return time.Since(d.start) }

func ms(x time.Duration) float64 { return float64(x.Microseconds()) / 1000 }

func (d *driver) write() {
	b, _ := json.MarshalIndent(d.sum, "", "  ")
	_ = os.WriteFile(filepath.Join(d.cfg.out, "summary.json"), b, 0o644)
}

func (d *driver) basic(ctx context.Context) error {
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		return err
	}
	// The Service can refuse connections for a short time after the pods are
	// ready (kube-proxy programs the endpoints on each node).
	if err := e2e.WaitServing(ctx, &http.Client{Timeout: 2 * time.Second}, d.c.ServiceURL(), 5, 2*time.Minute); err != nil {
		return err
	}
	cl := e2e.NewKVClient(d.c.ServiceURL(), 5*time.Second)
	for i := range 20 {
		key, val := fmt.Sprintf("basic-%d", i), fmt.Sprintf("value-%d", i)
		if err := cl.Put(ctx, key, val); err != nil {
			return fmt.Errorf("put %s: %w", key, err)
		}
		got, err := cl.Get(ctx, key)
		if err != nil || got != val {
			return fmt.Errorf("get %s = %q, %v; want %q", key, got, err, val)
		}
	}
	ok, cur, err := cl.CAS(ctx, "basic-0", "value-0", "swapped")
	if err != nil || !ok || cur != "swapped" {
		return fmt.Errorf("cas = %v %q %v", ok, cur, err)
	}
	d.sum.Basic = "20 puts and reads and one cas through the client Service: ok"
	d.logf("basic: ok")
	return nil
}

func (d *driver) setReplicas(ctx context.Context, n int32) error {
	kc, err := d.c.KVCluster(ctx)
	if err != nil {
		return err
	}
	patch := client.MergeFrom(kc.DeepCopy())
	kc.Spec.Replicas = n
	return d.c.K8s.Patch(ctx, kc, patch)
}

func (d *driver) scale(ctx context.Context) error {
	// Two rounds, because the pods of the second round come back with the same
	// names and need new raft ids.
	for _, step := range [][2]int{{3, 5}, {5, 3}, {3, 5}, {5, 3}} {
		s := scaleStep{From: step[0], To: step[1]}
		t0 := time.Now()
		err := d.setReplicas(ctx, int32(step[1]))
		if err == nil {
			err = d.c.WaitHealthy(ctx, step[1], 8*time.Minute)
		}
		s.Seconds = time.Since(t0).Seconds()
		if err == nil {
			mem, merr := d.c.Members(ctx)
			if l, ok := e2e.Leader(mem); merr == nil && ok {
				s.Members = e2e.MemberIDs(l.Status)
			}
			for _, m := range mem {
				s.Pods = append(s.Pods, m.Pod.Name)
			}
			s.PVCs, err = d.countPVCs(ctx)
			if err == nil && len(s.Members) != step[1] {
				err = fmt.Errorf("members %v after scale to %d", s.Members, step[1])
			}
			if err == nil && s.PVCs != step[1] {
				err = fmt.Errorf("%d PVCs after scale to %d", s.PVCs, step[1])
			}
		}
		if err != nil {
			s.Error = err.Error()
		}
		d.sum.Scale = append(d.sum.Scale, s)
		d.logf("scale %d -> %d: %.1fs members %v pods %v pvcs %d err %v", s.From, s.To, s.Seconds, s.Members, s.Pods, s.PVCs, err)
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *driver) countPVCs(ctx context.Context) (int, error) {
	// PVCs are deleted asynchronously after a scale down; wait a little.
	var n int
	for range 60 {
		list := &corev1.PersistentVolumeClaimList{}
		if err := d.c.K8s.List(ctx, list, client.InNamespace(d.cfg.namespace)); err != nil {
			return 0, err
		}
		n = 0
		for _, p := range list.Items {
			if p.DeletionTimestamp == nil && strings.HasPrefix(p.Name, "data-"+d.cfg.name+"-") {
				n++
			}
		}
		kc, err := d.c.KVCluster(ctx)
		if err == nil && n == int(kc.Spec.Replicas) {
			return n, nil
		}
		time.Sleep(time.Second)
	}
	return n, nil
}

// load runs the workload and the prober until stop is called.
type load struct {
	rec    *history.Recorder
	wl     *e2e.Workload
	pr     *e2e.Prober
	cancel context.CancelFunc
	wg     sync.WaitGroup
	t0     time.Time
}

func (d *driver) startLoad(prefix string) *load {
	l := &load{rec: history.NewRecorderAt(d.start), t0: time.Now()}
	l.wl = &e2e.Workload{
		Client:  e2e.NewKVClient(d.c.ServiceURL(), 3*time.Second),
		Rec:     l.rec,
		Clients: d.cfg.clients,
		Keys:    d.cfg.keys,
		Prefix:  prefix + "-lin-",
		Timeout: 3 * time.Second,
		Pause:   5 * time.Millisecond,
		Seed:    uint64(time.Now().UnixNano()),
	}
	l.pr = &e2e.Prober{
		Client:      e2e.NewKVClient(d.c.ServiceURL(), 3*time.Second),
		Prefix:      prefix + "-probe-",
		Interval:    d.cfg.probeInterval,
		Timeout:     3 * time.Second,
		MaxInFlight: 1024,
		Start:       d.start,
	}
	ctx, cancel := context.WithCancel(context.Background())
	l.cancel = cancel
	l.wg.Add(2)
	go func() { defer l.wg.Done(); l.wl.Run(ctx) }()
	go func() { defer l.wg.Done(); l.pr.Run(ctx) }()
	return l
}

// finish stops the load, reads back every acknowledged probe and checks the
// history with porcupine. It saves the history as <name>.jsonl.gz.
func (d *driver) finish(ctx context.Context, l *load, name string) phaseLoad {
	l.cancel()
	l.wg.Wait()
	var pl phaseLoad
	pl.DurationSec = time.Since(l.t0).Seconds()
	evs := l.pr.Events()
	pl.Probes = len(evs)
	var lat []time.Duration
	for _, e := range evs {
		if e.OK {
			pl.ProbesOK++
			lat = append(lat, e.Ret-e.Call)
		}
	}
	pl.WriteLatOK = e2e.Summarize(lat)
	pl.ProbeSkip = l.pr.Skipped()
	d.logf("%s: reading back %d acknowledged probes", name, pl.ProbesOK)
	pl.Durability = l.pr.CheckAcked(ctx, e2e.NewKVClient(d.c.ServiceURL(), 5*time.Second), 16, 20)
	if len(pl.Durability.Lost) > 0 || len(pl.Durability.Errors) > 0 {
		d.fail("%s: %d acknowledged probes lost, %d unreadable", name, len(pl.Durability.Lost), len(pl.Durability.Errors))
	}
	saveProbes(filepath.Join(d.cfg.out, name+"-probes.csv"), evs)

	ops := l.rec.Ops()
	if err := saveHistory(filepath.Join(d.cfg.out, name+"-history.jsonl.gz"), ops); err != nil {
		d.logf("save history: %v", err)
	}
	pl.Lin.Ops = history.Count(ops)
	pl.Lin.NotSent, pl.Lin.NotApplied, pl.Lin.FailedRead = l.wl.Dropped()
	d.logf("%s: porcupine on %d ops (time limit %v)", name, len(ops), d.cfg.checkTimeout)
	t0 := time.Now()
	res, info := history.Check(ops, d.cfg.checkTimeout)
	pl.Lin.CheckMS = ms(time.Since(t0))
	pl.Lin.Result = map[porcupine.CheckResult]string{porcupine.Ok: "Ok", porcupine.Illegal: "Illegal", porcupine.Unknown: "Unknown"}[res]
	if res == porcupine.Illegal {
		_ = porcupine.VisualizePath(history.Model, info, filepath.Join(d.cfg.out, name+"-porcupine.html"))
		d.fail("%s: history is not linearizable", name)
	}
	d.logf("%s: porcupine %s in %.0f ms; ops %+v", name, pl.Lin.Result, pl.Lin.CheckMS, pl.Lin.Ops)
	return pl
}

func saveHistory(path string, ops []history.Op) error {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := history.WriteJSON(zw, ops); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

func saveProbes(path string, evs []e2e.ProbeEvent) {
	f, err := os.Create(path)
	if err != nil {
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"seq", "call_ms", "ret_ms", "ok"})
	for _, e := range evs {
		_ = w.Write([]string{fmt.Sprint(e.Seq), fmt.Sprintf("%.3f", ms(e.Call)), fmt.Sprintf("%.3f", ms(e.Ret)), fmt.Sprint(e.OK)})
	}
	w.Flush()
}

func (d *driver) leader(ctx context.Context) (e2e.Member, []e2e.Member, error) {
	mem, err := d.c.Members(ctx)
	if err != nil {
		return e2e.Member{}, nil, err
	}
	l, ok := e2e.Leader(mem)
	if !ok {
		return e2e.Member{}, nil, errors.New("no leader")
	}
	return l, mem, nil
}

// waitDead polls the old leader's /healthz until it stops answering.
func (d *driver) waitDead(url string, timeout time.Duration) (time.Duration, error) {
	hc := &http.Client{Timeout: 100 * time.Millisecond, Transport: &http.Transport{DisableKeepAlives: true}}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := hc.Get(url + "/healthz")
		if err != nil {
			return d.now(), nil
		}
		resp.Body.Close()
		time.Sleep(5 * time.Millisecond)
	}
	return 0, fmt.Errorf("old leader still answers after %v", timeout)
}

// waitAck waits until a probe called at or after t is acknowledged.
func (d *driver) waitAck(pr *e2e.Prober, t, timeout time.Duration) (time.Duration, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ack, ok := e2e.FirstAckAfter(pr.Events(), t); ok {
			return ack, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0, fmt.Errorf("no acknowledged write within %v", timeout)
}

// killPhase kills the leader --kills times. mode "kills" force-deletes the
// leader pod (grace period 0, like kubectl delete --force --grace-period=0;
// the kubelet still sends SIGTERM first, so keel-kv may hand off leadership).
// mode "crashes" calls POST /admin/crash on the leader, which exits the
// process at once with no hand-off, and then force-deletes the crashed pod so
// that the next kill does not wait for a CrashLoopBackOff delay.
func (d *driver) killPhase(ctx context.Context, mode string) error {
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		return err
	}
	l := d.startLoad(mode[:4])
	var phaseErr error
	var results []killResult
	for i := 1; i <= d.cfg.kills; i++ {
		r := d.killOnce(ctx, l, i, mode)
		results = append(results, r)
		if mode == "kills" {
			d.sum.Kills = results
		} else {
			d.sum.Crashes = results
		}
		d.logf("%s %d: leader %d -> %d dead %.0fms leader %.0fms ack %.0fms (dead->ack %.0fms) gap %.0fms healthy %.0fms %s",
			mode, i, r.OldLeader, r.NewLeader, r.DeadMS, r.LeaderMS, r.AckMS, r.DeadAckMS, r.GapMS, r.RecoveryMS, r.Error)
		if r.Error != "" {
			d.fail("%s %d: %s", mode, i, r.Error)
			if r.RecoveryMS <= 0 {
				phaseErr = errors.New("cluster did not recover; stopped")
				break
			}
		}
		d.write()
	}
	pl := d.finish(ctx, l, mode)
	if mode == "kills" {
		d.sum.KillLoad, d.sum.KillStats = &pl, killStats(results)
	} else {
		d.sum.CrashLoad, d.sum.CrashStats = &pl, killStats(results)
	}
	saveKills(filepath.Join(d.cfg.out, mode+".csv"), results)
	return phaseErr
}

func (d *driver) killOnce(ctx context.Context, l *load, n int, mode string) killResult {
	r := killResult{N: n}
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		r.Error = err.Error()
		return r
	}
	time.Sleep(d.cfg.settle)
	lead, mem, err := d.leader(ctx)
	if err != nil {
		r.Error = err.Error()
		r.RecoveryMS = -1
		return r
	}
	r.OldLeader, r.OldTerm = lead.ID(), lead.Status.Term
	tKill := d.now()
	uid := lead.Pod.UID
	forceDelete := func() error {
		err := d.c.K8s.Delete(ctx, lead.Pod, client.GracePeriodSeconds(0), client.Preconditions{UID: &uid})
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			return nil
		}
		return err
	}
	if mode == "crashes" {
		// The process exits at once; the answer may or may not arrive.
		_ = d.post(ctx, lead.URL()+"/admin/crash", nil)
	} else if err := forceDelete(); err != nil {
		r.Error = "delete: " + err.Error()
		r.RecoveryMS = -1
		return r
	}
	tDead, err := d.waitDead(lead.URL(), 20*time.Second)
	if err != nil {
		r.Error = err.Error()
		r.RecoveryMS = -1
		return r
	}
	r.DeadMS = ms(tDead - tKill)
	not := lead.ID()
	if mode == "crashes" {
		// Kubernetes starts the crashed process again in the same pod, and it can
		// win the election.
		not = 0
	}
	newLead, err := d.c.WaitLeader(ctx, mem, not, lead.Status.Term, 30*time.Second)
	if err != nil {
		r.Error = err.Error()
	}
	r.NewLeader = newLead
	r.LeaderMS = ms(d.now() - tKill)
	ack, err := d.waitAck(l.pr, tDead, 30*time.Second)
	if err != nil {
		r.Error = err.Error()
	} else {
		r.AckMS = ms(ack - tKill)
		r.DeadAckMS = ms(ack - tDead)
	}
	if mode == "crashes" {
		if err := forceDelete(); err != nil {
			r.Error = "delete crashed pod: " + err.Error()
		}
	}
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		r.Error = err.Error()
		return r
	}
	r.RecoveryMS = ms(d.now() - tKill)
	r.GapMS = ms(e2e.LongestGap(l.pr.Events(), tKill-time.Second, d.now()))
	return r
}

func killStats(ks []killResult) map[string]e2e.Summary {
	var ack, dead, lead, deadAck, gap, rec []time.Duration
	f := func(x float64) time.Duration { return time.Duration(x * float64(time.Millisecond)) }
	for _, k := range ks {
		if k.Error != "" {
			continue
		}
		ack = append(ack, f(k.AckMS))
		dead = append(dead, f(k.DeadMS))
		lead = append(lead, f(k.LeaderMS))
		deadAck = append(deadAck, f(k.DeadAckMS))
		gap = append(gap, f(k.GapMS))
		rec = append(rec, f(k.RecoveryMS))
	}
	return map[string]e2e.Summary{
		"kill_to_ack":        e2e.Summarize(ack),
		"kill_to_dead":       e2e.Summarize(dead),
		"kill_to_new_leader": e2e.Summarize(lead),
		"dead_to_ack":        e2e.Summarize(deadAck),
		"longest_ack_gap":    e2e.Summarize(gap),
		"kill_to_healthy":    e2e.Summarize(rec),
	}
}

func saveKills(path string, ks []killResult) {
	f, err := os.Create(path)
	if err != nil {
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"n", "old_leader", "new_leader", "old_term", "kill_to_dead_ms", "kill_to_leader_ms", "kill_to_ack_ms", "dead_to_ack_ms", "longest_ack_gap_ms", "kill_to_healthy_ms", "error"})
	for _, k := range ks {
		_ = w.Write([]string{fmt.Sprint(k.N), fmt.Sprint(k.OldLeader), fmt.Sprint(k.NewLeader), fmt.Sprint(k.OldTerm),
			fmt.Sprintf("%.1f", k.DeadMS), fmt.Sprintf("%.1f", k.LeaderMS), fmt.Sprintf("%.1f", k.AckMS),
			fmt.Sprintf("%.1f", k.DeadAckMS), fmt.Sprintf("%.1f", k.GapMS), fmt.Sprintf("%.1f", k.RecoveryMS), k.Error})
	}
	w.Flush()
}

func (d *driver) partitionPhase(ctx context.Context) error {
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		return err
	}
	l := d.startLoad("part")
	var phaseErr error
	for i := 1; i <= d.cfg.partitions; i++ {
		r := d.partitionOnce(ctx, l, i)
		d.sum.Parts = append(d.sum.Parts, r)
		d.logf("partition %d: leader %d -> %d new leader %.0fms step down %.0fms ack %.0fms gap %.0fms healed %.0fms %s",
			i, r.OldLeader, r.NewLeader, r.LeaderMS, r.StepDownMS, r.AckMS, r.GapMS, r.HealedMS, r.Error)
		if r.Error != "" {
			d.fail("partition %d: %s", i, r.Error)
			if r.HealedMS == 0 {
				phaseErr = errors.New("cluster did not recover; partitions stopped")
				break
			}
		}
		d.write()
	}
	pl := d.finish(ctx, l, "partitions")
	d.sum.PartLoad = &pl
	var lead, step, ack, gap, heal []time.Duration
	f := func(x float64) time.Duration { return time.Duration(x * float64(time.Millisecond)) }
	for _, p := range d.sum.Parts {
		if p.Error != "" {
			continue
		}
		lead, step, ack = append(lead, f(p.LeaderMS)), append(step, f(p.StepDownMS)), append(ack, f(p.AckMS))
		gap, heal = append(gap, f(p.GapMS)), append(heal, f(p.HealedMS))
	}
	d.sum.PartStats = map[string]e2e.Summary{
		"partition_to_new_leader": e2e.Summarize(lead),
		"partition_to_step_down":  e2e.Summarize(step),
		"partition_to_ack":        e2e.Summarize(ack),
		"longest_ack_gap":         e2e.Summarize(gap),
		"heal_to_healthy":         e2e.Summarize(heal),
	}
	return phaseErr
}

func (d *driver) post(ctx context.Context, url string, body any) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: http %d", url, resp.StatusCode)
	}
	return nil
}

func (d *driver) partitionOnce(ctx context.Context, l *load, n int) partitionResult {
	r := partitionResult{N: n}
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		r.Error = err.Error()
		return r
	}
	time.Sleep(d.cfg.settle)
	lead, mem, err := d.leader(ctx)
	if err != nil {
		r.Error, r.HealedMS = err.Error(), -1
		return r
	}
	r.OldLeader = lead.ID()
	var others []uint64
	for _, id := range e2e.MemberIDs(lead.Status) {
		if id != lead.ID() {
			others = append(others, id)
		}
	}
	tPart := d.now()
	if err := d.post(ctx, lead.URL()+"/admin/partition", map[string]any{"drop_peers": others}); err != nil {
		r.Error, r.HealedMS = err.Error(), -1
		return r
	}
	heal := func() error { return d.post(ctx, lead.URL()+"/admin/heal", nil) }
	newLead, err := d.c.WaitLeader(ctx, mem, lead.ID(), lead.Status.Term, 30*time.Second)
	r.NewLeader, r.LeaderMS = newLead, ms(d.now()-tPart)
	if err != nil {
		r.Error = err.Error()
	}
	// The isolated leader must step down (CheckQuorum).
	stepDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(stepDeadline) {
		st, err := d.c.Status(ctx, lead.URL())
		if err == nil && st.Leader != st.ID {
			r.StepDownMS = ms(d.now() - tPart)
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r.StepDownMS == 0 && r.Error == "" {
		r.Error = "isolated leader did not step down"
	}
	if ack, err := d.waitAck(l.pr, tPart, 30*time.Second); err != nil {
		if r.Error == "" {
			r.Error = err.Error()
		}
	} else {
		r.AckMS = ms(ack - tPart)
	}
	if wait := d.cfg.partitionHold - (d.now() - tPart); wait > 0 {
		time.Sleep(wait)
	}
	tHeal := d.now()
	if err := heal(); err != nil {
		r.Error, r.HealedMS = "heal: "+err.Error(), -1
		return r
	}
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		r.Error = err.Error()
		return r
	}
	r.HealedMS = ms(d.now() - tHeal)
	r.GapMS = ms(e2e.LongestGap(l.pr.Events(), tPart-time.Second, tHeal))
	return r
}

func (d *driver) upgrade(ctx context.Context) error {
	if d.cfg.upgradeImage == "" {
		return errors.New("--upgrade-image is empty")
	}
	if err := d.c.WaitHealthy(ctx, 3, 5*time.Minute); err != nil {
		return err
	}
	kc, err := d.c.KVCluster(ctx)
	if err != nil {
		return err
	}
	sts, err := d.c.StatefulSet(ctx)
	if err != nil {
		return err
	}
	oldRev := sts.Status.UpdateRevision
	u := &upgradeResult{FromImage: kc.Spec.Image, ToImage: d.cfg.upgradeImage}
	d.sum.Upgrade = u
	l := d.startLoad("upg")
	time.Sleep(5 * time.Second) // load before the upgrade starts

	// Watch the leader during the upgrade.
	watchCtx, stopWatch := context.WithCancel(ctx)
	var seq []uint64
	var wmu sync.Mutex
	var wwg sync.WaitGroup
	wwg.Add(1)
	go func() {
		defer wwg.Done()
		for watchCtx.Err() == nil {
			if mem, err := d.c.Members(watchCtx); err == nil {
				if l, ok := e2e.Leader(mem); ok {
					wmu.Lock()
					if len(seq) == 0 || seq[len(seq)-1] != l.ID() {
						seq = append(seq, l.ID())
					}
					wmu.Unlock()
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()

	t0 := time.Now()
	patch := client.MergeFrom(kc.DeepCopy())
	kc.Spec.Image = d.cfg.upgradeImage
	err = d.c.K8s.Patch(ctx, kc, patch)
	if err == nil {
		err = d.waitUpgraded(ctx, oldRev, 10*time.Minute)
	}
	u.Seconds = time.Since(t0).Seconds()
	time.Sleep(5 * time.Second) // load after the upgrade
	stopWatch()
	wwg.Wait()
	u.LeaderSequence = seq
	u.LeaderChanges = max(len(seq)-1, 0)
	if err != nil {
		u.Error = err.Error()
	}
	u.Load = d.finish(ctx, l, "upgrade")
	d.logf("upgrade %s -> %s: %.1fs, leader sequence %v, err %v", u.FromImage, u.ToImage, u.Seconds, seq, err)
	return err
}

func (d *driver) waitUpgraded(ctx context.Context, oldRev string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	reason := ""
	for time.Now().Before(deadline) {
		sts, err := d.c.StatefulSet(ctx)
		if err != nil {
			reason = err.Error()
		} else if rev := sts.Status.UpdateRevision; rev == oldRev || rev == "" {
			reason = "update revision not changed yet"
		} else if pods, err := d.c.Pods(ctx); err != nil {
			reason = err.Error()
		} else {
			done := len(pods) == 3
			for _, p := range pods {
				if p.Labels[controller.RevisionLabel] != rev || p.Spec.Containers[0].Image != d.cfg.upgradeImage {
					done = false
					reason = "pod " + p.Name + " on old revision"
				}
			}
			if done {
				return d.c.WaitHealthy(ctx, 3, time.Until(deadline))
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("upgrade not done after %v: %s", timeout, reason)
}

// checkHistory re-checks a saved history. It returns 0 when the history is
// linearizable, 1 when it is not, and 2 on an error or a timeout.
func checkHistory(path string, corrupt bool, timeout time.Duration) int {
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ops, err := history.ReadJSON(zr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if corrupt {
		// Change the last acknowledged read of a key that has a value.
		for i := len(ops) - 1; i >= 0; i-- {
			if ops[i].In.Op == "get" && !ops[i].Out.Unknown && ops[i].Out.Value != "" {
				ops[i].Out.Value = "never-written"
				fmt.Printf("corrupted op %d: get(%s)\n", i, ops[i].In.Key)
				break
			}
		}
	}
	t0 := time.Now()
	res, _ := history.Check(ops, timeout)
	fmt.Printf("%s: %d ops %+v, porcupine %v in %v\n", path, len(ops), history.Count(ops), res, time.Since(t0).Round(time.Millisecond))
	switch res {
	case porcupine.Ok:
		return 0
	case porcupine.Illegal:
		return 1
	}
	return 2
}
