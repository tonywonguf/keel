package store

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"syscall"
	"testing"
	"testing/cryptotest"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
	"github.com/tonywonguf/keel/internal/wal"
)

// The simulation runs a complete cluster in one goroutine. The members, their
// logs and their trees are the real code. The network, the disks, the time and
// the order of all events come from one random seed, so each run can be
// repeated exactly.
//
// The reference is one list: the entry that each index had when the first
// member applied it. Everything is checked against it:
//
//   - each member applies the same entry at the same index, also after a crash;
//   - the tree of a member has at each time what a plain map has at that index;
//   - an operation that starts after another one ended is not before it in the
//     list (this is linearizability, because the list gives the order);
//   - a write that was refused is not in the list, and no write is there twice;
//   - at the end, when all faults are over, all members have the same state and
//     each request got its answer.
var (
	simSeeds = flag.Int("sim.seeds", 300, "number of simulated clusters")
	simFirst = flag.Uint64("sim.first", 1, "first seed")
	simTrace = flag.Bool("sim.trace", false, "print each event")
)

const (
	simSteps  = 6000 // events with faults
	simFinish = 60000
)

func TestSimulation(t *testing.T) {
	total := map[string]int{}
	for i := range *simSeeds {
		seed := *simFirst + uint64(i)
		w, err := simulate(t, seed)
		if err != nil {
			t.Fatalf("seed %d, event %d: %v\nrepeat it with: go test ./internal/store -run TestSimulation -sim.seeds=1 -sim.first=%d -sim.trace", seed, w.steps, err, seed)
		}
		for k, n := range w.seen {
			total[k] += n
		}
	}
	for _, k := range slices.Sorted(maps.Keys(total)) {
		t.Logf("%-40s %9d", k, total[k])
	}
	// A state that never happens is not tested.
	if *simSeeds >= 300 {
		for _, k := range []string{
			"write acknowledged", "write refused", "write with unknown outcome", "read", "old view read again",
			"process killed", "power lost", "power lost in a disk operation", "all members lost power",
			"new leader", "hint that the leader is dead", "partition", "disk stalled", "stuck leader replaced",
			"flush", "merge", "merge to level 2 or deeper", "flush on a full disk",
			"files sent", "files refused", "job of no use after files", "job waits for the list of another job",
			"ack held back", "leader refused writes", "log kept for a slow member",
			"learner added", "learner promoted", "member removed", "illegal change of the members",
			"start with files", "start without files", "cluster that starts with one member",
		} {
			if total[k] == 0 {
				t.Errorf("never happened: %s", k)
			}
		}
	}
}

func TestSimulationIsRepeatable(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		a, errA := simulate(t, seed)
		b, errB := simulate(t, seed)
		if a.trace.Sum64() != b.trace.Sum64() || fmt.Sprint(errA) != fmt.Sprint(errB) {
			t.Errorf("seed %d: two runs are different", seed)
		}
	}
}

type simMember struct {
	id     uint64
	disk   *disk.Sim
	log    *wal.Log
	m      *member
	saves  []*save // the log did not start them
	ended  []*save // on the disk; the member does not know it
	err    error   // of the log
	back   []func()
	saving bool
	jobs   []*lsm.Job // must run
	ran    []ranJob
	hint   uint64 // this member seems to be dead
	hintAt int
	stall  int    // the log does nothing until this step
	doom   int    // the power goes at this step
	noRoom bool   // what the log says about its next segment
	seen   uint64 // the last index that was compared
	gone   bool   // removed from the cluster and stopped
	elects int
	lead   uint64
}

type ranJob struct {
	*lsm.Job
	err error
}

type transferEvent struct {
	from *simMember
	proc *member // the process that sends
	transfer
}

type simOp struct {
	r       *request
	at      *member
	floor   uint64 // the last index that was visible to a client at the start
	res     *result
	applied uint64 // at the answer
	kind    byte
	key     string
	value   string
}

type version struct {
	index uint64
	value string
	there bool
}

type world struct {
	t     *testing.T
	rnd   *rand.Rand
	steps int
	seen  map[string]int
	trace interface {
		io.Writer
		Sum64() uint64
	}
	members []*simMember
	net     []*pb.Message
	files   []transferEvent
	ops     []*simOp
	cut     map[[2]uint64]bool
	views   []oldView

	list     []*pb.Entry          // list[i] has the index i+1
	keys     map[string][]version // what a plain map had after each index
	byID     map[uint64]uint64    // request id: index
	casDone  map[uint64]result    // request id: the right answer
	values   map[string]uint64    // each value is written by one request
	refused  map[string]bool
	conf     map[uint64]bool   // members after the list; true: voter
	urls     map[uint64]string // of members
	retired  map[uint64]bool   // ids of old members
	floor    uint64
	unique   int
	changing *simOp

	// How often things happen in this run. Different runs stress different
	// parts.
	tick, start, drop, crash, power, partition, stalls, change float64
	keysN, valueLen, segment                                   int
	tree                                                       lsm.Options
}

type oldView struct {
	view  *lsm.View
	index uint64
}

type simError struct{ error }

func (w *world) fail(format string, args ...any) { panic(simError{fmt.Errorf(format, args...)}) }

func (w *world) log(format string, args ...any) {
	fmt.Fprintf(w.trace, format, args...)
	if *simTrace {
		w.t.Logf("%d: "+format, append([]any{w.steps}, args...)...)
	}
}

func (w *world) chance(p float64) bool { return w.rnd.Float64() < p }

func simulate(t *testing.T, seed uint64) (w *world, err error) {
	cryptotest.SetGlobalRandom(t, seed) // raft takes its election timeouts from crypto/rand
	rnd := rand.New(rand.NewPCG(seed, 1))
	some := func(max float64) float64 { // often zero, else up to max
		if rnd.IntN(3) == 0 {
			return 0
		}
		return max * rnd.Float64()
	}
	w = &world{
		t: t, rnd: rnd, seen: map[string]int{}, trace: fnv.New64a(),
		cut: map[[2]uint64]bool{}, keys: map[string][]version{}, byID: map[uint64]uint64{},
		casDone: map[uint64]result{}, values: map[string]uint64{}, refused: map[string]bool{},
		retired: map[uint64]bool{}, conf: map[uint64]bool{}, urls: map[uint64]string{},
		tick: 0.02 + 0.1*rnd.Float64(), start: 0.05 + 0.3*rnd.Float64(), drop: some(0.1),
		crash: some(0.004), power: rnd.Float64(), partition: some(0.004), stalls: some(0.003), change: some(0.02),
		keysN: 1 + rnd.IntN(60), valueLen: rnd.IntN(120), segment: 4096 * (1 + rnd.IntN(16)),
		tree: lsm.Options{MemtableSize: 500 + rnd.IntN(4000), TableSize: int64(300 + rnd.IntN(2000)), Level1Size: int64(1000 + rnd.IntN(8000))},
	}
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(simError); ok {
				err = e.error
				return
			}
			err = fmt.Errorf("panic: %v", r)
			if *simTrace {
				panic(r)
			}
		}
	}()
	size := 3
	if rnd.IntN(6) == 0 {
		size = 1 // it can grow to 3
		w.seen["cluster that starts with one member"]++
	}
	peers := map[uint64]string{}
	for id := range size {
		peers[uint64(id+1)] = fmt.Sprint("http://", id+1)
	}
	for _, id := range slices.Sorted(maps.Keys(peers)) {
		s := &simMember{id: id, disk: disk.NewSim()}
		w.members = append(w.members, s)
		w.boot(s, peers, false)
	}
	for ; w.steps < simSteps; w.steps++ {
		w.event(true)
	}
	w.finish()
	return w, nil
}

func (w *world) config(s *simMember, peers map[uint64]string, join bool) Config {
	return Config{ID: s.id, Peers: peers, Join: join, Tree: w.tree, ElectionTick: 10, HeartbeatTick: 1, MaxLag: 20,
		TickInterval: 1, RequestTimeout: 50}
}

func (w *world) boot(s *simMember, peers map[uint64]string, join bool) {
	log, st, err := wal.Open(s.disk, wal.Options{SegmentSize: w.segment, Go: func(f func()) {
		if s.saving { // a frame that is larger than a segment waits for this
			f()
		} else {
			s.back = append(s.back, f)
		}
	}})
	if errors.Is(err, disk.ErrPower) {
		return
	}
	if err != nil {
		w.fail("member %d: open the log: %v", s.id, err)
	}
	fs := disk.RemoveBeside(s.disk, func(f func()) { s.back = append(s.back, f) })
	m, err := newMember(w.config(s, peers, join), fs, st, w.rnd.Uint64())
	if errors.Is(err, disk.ErrPower) {
		return
	}
	if err != nil {
		w.fail("member %d: start: %v", s.id, err)
	}
	s.log, s.m, s.seen, s.elects = log, m, m.applied, 0
	if len(m.man.Tables) > 0 {
		w.seen["start with files"]++
	} else {
		w.seen["start without files"]++
	}
	if m.applied > uint64(len(w.list)) {
		w.fail("member %d starts at %d, but nobody applied that", s.id, m.applied)
	}
	w.log("member %d starts at %d, term %d", s.id, m.applied, m.hard.GetTerm())
	w.compare(s, m.tree.View(m.applied), m.applied, true)
	w.pump(s)
}

// stop ends the process of s. Without power, what was not synced can be gone.
func (w *world) stop(s *simMember, power bool) {
	w.log("member %d stops, power loss %v", s.id, power)
	if power {
		s.disk = s.disk.PowerLoss(w.rnd)
		w.seen["power lost"]++
	} else {
		s.disk = s.disk.Restart()
		w.seen["process killed"]++
	}
	id := s.id
	*s = simMember{id: id, disk: s.disk, gone: s.gone}
	for _, x := range w.up() {
		if w.chance(0.5) {
			x.hint, x.hintAt = id, w.steps+w.rnd.IntN(200)
		}
	}
	w.ops = slices.DeleteFunc(w.ops, func(o *simOp) bool { return w.memberOf(o.at) == nil })
	w.files = slices.DeleteFunc(w.files, func(f transferEvent) bool { return w.memberOf(f.proc) == nil })
}

func (w *world) memberOf(m *member) *simMember {
	for _, s := range w.members {
		if s.m == m && m != nil {
			return s
		}
	}
	return nil
}

func (w *world) get(id uint64) *simMember {
	for _, s := range w.members {
		if s.id == id && s.m != nil && !s.gone {
			return s
		}
	}
	return nil
}

func (w *world) up() (out []*simMember) {
	for _, s := range w.members {
		if s.m != nil && !s.gone {
			out = append(out, s)
		}
	}
	return out
}

// event does one random thing.
func (w *world) event(faults bool) {
	// The release of an old view deletes files. So it can cut the power of a
	// member that has no event at that moment.
	for _, s := range w.up() {
		w.checkPower(s)
	}
	if faults {
		w.fault()
	}
	up := w.up()
	if len(up) == 0 {
		return
	}
	s := up[w.rnd.IntN(len(up))]
	if w.chance(w.tick) {
		s.m.tick()
		w.pump(s)
		return
	}
	if faults && w.chance(w.start) {
		w.request(s)
		return
	}
	// Else some work that waits, on any member.
	type work struct {
		s *simMember
		f func(*simMember)
	}
	var all []work
	for _, s := range up {
		if w.steps >= s.stall {
			if len(s.saves) > 0 {
				all = append(all, work{s, w.sync}, work{s, w.sync})
			}
			if len(s.back) > 0 {
				all = append(all, work{s, w.background})
			}
			if len(s.jobs) > 0 {
				all = append(all, work{s, w.runJob})
			}
		}
		if len(s.ended) > 0 {
			all = append(all, work{s, w.saved}, work{s, w.saved})
		}
		if s.hint > 0 && w.steps >= s.hintAt {
			all = append(all, work{s, func(s *simMember) {
				if s.m.lead == s.hint {
					w.seen["hint that the leader is dead"]++
				}
				s.m.leaderDied(s.hint)
				s.hint = 0
				w.pump(s)
			}})
		}
		if len(s.ran) > 0 {
			all = append(all, work{s, w.jobDone})
		}
	}
	n := len(w.net) + len(w.files) + len(all)
	if n == 0 {
		s.m.tick()
		w.pump(s)
		return
	}
	switch i := w.rnd.IntN(n); {
	case i < len(w.net):
		w.deliver(i)
	case i < len(w.net)+len(w.files):
		w.transfer(i - len(w.net))
	default:
		j := all[i-len(w.net)-len(w.files)]
		j.f(j.s)
	}
	if len(w.views) > 0 && w.chance(0.01) {
		v := w.views[0]
		w.views = w.views[1:]
		w.seen["old view read again"]++
		w.compare(nil, v.view, v.index, true)
	}
}

func (w *world) fault() {
	if w.chance(w.crash) {
		s := w.members[w.rnd.IntN(len(w.members))]
		switch {
		case s.gone || s.m == nil:
		case w.chance(0.1):
			w.seen["all members lost power"]++
			for _, s := range w.up() {
				w.stop(s, true)
			}
		case w.chance(0.5):
			s.disk.PowerOffAt = s.disk.Ops() + 1 + w.rnd.IntN(30)
		default:
			w.stop(s, w.chance(w.power))
		}
	}
	for _, s := range w.members {
		if s.m != nil && s.doom > 0 && w.steps > s.doom {
			w.seen["power lost at the start of a leader"]++
			w.stop(s, true)
			clear(w.cut)
			if w.chance(0.7) {
				w.boot(s, maps.Clone(w.urls), true)
				for i := 0; i < 20 && s.m != nil && s.m.lead == 0; i++ { // a fast clock
					s.m.tick()
					w.pump(s)
				}
			}
		}
		if s.m == nil && !s.gone && w.chance(0.005) {
			w.boot(s, maps.Clone(w.urls), true)
			w.checkPower(s)
		}
	}
	if w.chance(w.partition) {
		clear(w.cut)
		if w.chance(0.6) {
			w.seen["partition"]++
			alone := w.members[w.rnd.IntN(len(w.members))].id
			oneWay := w.chance(0.3)
			for _, s := range w.members {
				w.cut[[2]uint64{alone, s.id}] = true
				w.cut[[2]uint64{s.id, alone}] = !oneWay
			}
		}
		w.log("cut %v", len(w.cut))
	}
	if up := w.up(); len(up) > 0 && w.chance(w.stalls) {
		s := up[w.rnd.IntN(len(up))]
		if s.m.leads && w.chance(0.5) || w.chance(0.3) {
			s.stall = w.steps + w.rnd.IntN(1500)
			w.seen["disk stalled"]++
			w.log("disk of %d stalls until %d", s.id, s.stall)
		} else {
			s.noRoom = !s.noRoom
		}
		s.hint = s.m.lead // a wrong hint
	}
	if w.chance(w.change) {
		w.changeMembers()
	}
}

// checkPower stops a member whose disk lost its power in the last operation.
func (w *world) checkPower(s *simMember) bool {
	if at := s.disk.PowerOffAt; at > 0 && s.disk.Ops() >= at {
		w.seen["power lost in a disk operation"]++
		w.stop(s, true)
		return true
	}
	return false
}

// pump takes the outputs of a member, and compares what it applied.
func (w *world) pump(s *simMember) {
	if w.checkPower(s) {
		return
	}
	m := s.m
	out, err := m.flush()
	if w.checkPower(s) {
		return
	}
	if err != nil {
		w.fail("member %d: %v", s.id, err)
	}
	if s.elects != m.elected {
		s.elects = m.elected
		if old := w.get(s.lead); old != nil && m.lead != s.lead && old.m.stuck() {
			w.seen["stuck leader replaced"]++
		}
		s.lead = m.lead
		if m.leads && w.crash > 0 && w.chance(0.2) {
			// It leads, but nothing of this is on its disk. It reaches only some
			// members, and soon its power goes for a moment.
			s.stall = w.steps + 400
			s.doom = w.steps + w.rnd.IntN(200)
			clear(w.cut)
			x := w.members[w.rnd.IntN(len(w.members))].id
			w.cut[[2]uint64{s.id, x}], w.cut[[2]uint64{x, s.id}] = true, true
			defer func() {
				for range w.rnd.IntN(4) {
					if s.m == m {
						w.request(s)
					}
				}
			}()
		}
		w.seen["new leader"]++
		w.log("member %d sees leader %d in term %d", s.id, m.lead, m.hard.GetTerm())
	}
	if len(m.held) > 0 {
		w.seen["ack held back"]++
	}
	if m.full() {
		w.seen["leader refused writes"]++
	}
	if len(m.cuts) > 2 {
		w.seen["log kept for a slow member"]++
	}
	w.observe(s)
	w.answers()
	s.saves = append(s.saves, out.saves...)
	for _, msg := range out.msgs {
		w.net = append(w.net, proto.Clone(msg).(*pb.Message))
	}
	for _, f := range out.files {
		f.msg = proto.Clone(f.msg).(*pb.Message)
		w.files = append(w.files, transferEvent{s, m, f})
	}
	s.jobs = append(s.jobs, out.jobs...)
}

// observe compares each entry that the member applied since the last time.
func (w *world) observe(s *simMember) {
	m := s.m
	if m.applied > uint64(len(w.list)) && m.man.Index == m.applied {
		w.fail("member %d got a state at %d, but nobody applied that", s.id, m.applied)
	}
	if s.seen < m.man.Index {
		s.seen = m.man.Index
	}
	if s.seen > m.applied {
		w.fail("member %d went back from %d to %d", s.id, s.seen, m.applied)
	}
	if s.seen == m.applied {
		return
	}
	ents, err := m.storage.Entries(s.seen+1, m.applied+1, 1<<40)
	if err != nil {
		w.fail("member %d: entries %d to %d: %v", s.id, s.seen+1, m.applied, err)
	}
	for _, e := range ents {
		i := e.GetIndex()
		if i > uint64(len(w.list)) {
			w.list = append(w.list, e)
			w.apply(e)
			continue
		}
		if was := w.list[i-1]; was.GetTerm() != e.GetTerm() || !bytes.Equal(was.GetData(), e.GetData()) {
			w.fail("member %d has another entry at %d: term %d, before it was term %d", s.id, i, e.GetTerm(), was.GetTerm())
		}
	}
	s.seen = m.applied
	if w.chance(0.02) {
		w.compare(s, m.tree.View(m.applied), m.applied, true)
	}
}

// apply is the plain map.
func (w *world) apply(e *pb.Entry) {
	i := e.GetIndex()
	if e.GetType() == pb.EntryConfChange {
		cc := &pb.ConfChange{}
		if err := proto.Unmarshal(e.GetData(), cc); err != nil {
			w.fail("%v", err)
		}
		id := cc.GetNodeId()
		voter, in := w.conf[id]
		switch typ := cc.GetType(); {
		case w.retired[id] || voter && typ != pb.ConfChangeRemoveNode || !in && typ == pb.ConfChangeRemoveNode:
			w.seen["illegal change of the members"]++
		case typ == pb.ConfChangeRemoveNode:
			delete(w.conf, id)
			delete(w.urls, id)
			w.retired[id] = true
			w.seen["member removed"]++
		case typ == pb.ConfChangeAddLearnerNode && !in:
			w.conf[id], w.urls[id] = false, fmt.Sprint("http://", id)
			w.seen["learner added"]++
		case typ == pb.ConfChangeAddNode:
			if in {
				w.seen["learner promoted"]++
			}
			w.conf[id], w.urls[id] = true, fmt.Sprint("http://", id)
		}
		return
	}
	if len(e.GetData()) == 0 {
		return
	}
	c, err := decode(e.GetData())
	if err != nil {
		w.fail("%v", err)
	}
	if at := w.byID[c.id]; at != 0 {
		w.fail("the request at %d happened at %d too", i, at)
	}
	w.byID[c.id] = i
	if v := string(c.value); c.op != opDelete {
		if w.values[v] != 0 {
			w.fail("the value %.20q is at %d and at %d", v, w.values[v], i)
		}
		w.values[v] = i
		if w.refused[v] {
			w.fail("the write at %d was refused", i)
		}
	}
	now, there := w.at(c.key, i)
	res := result{ok: true}
	switch c.op {
	case opPut:
		now, there = string(c.value), true
	case opDelete:
		now, there = "", false
	case opCAS:
		if res.ok = now == string(c.old); res.ok {
			now, there = string(c.value), true
		}
		res.value = []byte(now)
	}
	w.casDone[c.id] = res
	w.keys[c.key] = append(w.keys[c.key], version{i, now, there})
}

// at returns the value of key after the entry index.
func (w *world) at(key string, index uint64) (string, bool) {
	vs := w.keys[key]
	i := sort.Search(len(vs), func(i int) bool { return vs[i].index > index })
	if i == 0 {
		return "", false
	}
	return vs[i-1].value, vs[i-1].there
}

// compare compares a view with the plain map.
func (w *world) compare(s *simMember, v *lsm.View, index uint64, release bool) {
	got := map[string]string{}
	last := ""
	err := v.Scan("", func(k string, b []byte) bool {
		if k <= last {
			w.fail("scan: %q after %q", k, last)
		}
		last = k
		got[k] = string(b)
		return true
	})
	if err != nil && (s == nil || errors.Is(err, disk.ErrPower)) {
		err, got = nil, nil // the files of a member that stopped
	} else if err != nil {
		w.fail("scan: %v", err)
	}
	if got != nil {
		n := 0
		for k := range w.keys {
			if want, ok := w.at(k, index); ok {
				n++
				if g, there := got[k]; !there || g != want {
					w.fail("key %s at %d is %.30q (%v), want %.30q", k, index, g, there, want)
				}
			}
		}
		if n != len(got) {
			w.fail("%d keys at %d, want %d", len(got), index, n)
		}
	}
	if release {
		v.Release()
	}
}

func (w *world) key() string { return fmt.Sprintf("key%02d", w.rnd.IntN(w.keysN)) }

func (w *world) value() string {
	w.unique++
	return fmt.Sprintf("v%d-%s", w.unique, strings.Repeat("x", w.rnd.IntN(w.valueLen+1)))
}

func (w *world) request(s *simMember) {
	o := &simOp{at: s.m, floor: w.floor, kind: []byte{opRead, opRead, opPut, opPut, opPut, opPut, opDelete, opCAS}[w.rnd.IntN(8)], key: w.key()}
	o.r = &request{op: o.kind}
	if o.kind != opRead {
		c := command{op: o.kind, key: o.key}
		if o.kind != opDelete {
			o.value = w.value()
			c.value = []byte(o.value)
		}
		if o.kind == opCAS && w.chance(0.7) {
			now, _ := w.at(o.key, uint64(len(w.list)))
			c.old = []byte(now)
		}
		o.r.data = c.encode()
	}
	w.do(s, o)
}

func (w *world) do(s *simMember, o *simOp) {
	o.r.done = func(res result) {
		if o.res != nil {
			w.fail("two answers for one request")
		}
		o.res, o.applied = &res, s.m.applied
	}
	w.ops = append(w.ops, o)
	s.m.do(o.r)
	w.pump(s)
}

// answers checks the requests that got an answer.
func (w *world) answers() {
	var open []*simOp
	ready := []*simOp{}
	for _, o := range w.ops {
		if o.res == nil {
			open = append(open, o)
		} else {
			ready = append(ready, o)
		}
	}
	w.ops = open
	floor := w.floor
	for _, o := range ready {
		switch err := o.res.err; {
		case errors.Is(err, ErrDropped):
			w.seen["write refused"]++
			w.refused[o.value] = true
			if at := w.values[o.value]; at != 0 && o.value != "" {
				w.fail("the write at %d was refused", at)
			}
		case errors.Is(err, ErrTimeout):
			if o.kind != opRead {
				w.seen["write with unknown outcome"]++
			}
		case errors.Is(err, ErrInvalid) && o.kind == opChange:
		case err != nil:
			w.fail("request: %v", err)
		case o.kind == opRead:
			w.seen["read"]++
			if o.applied < o.floor {
				w.fail("a read got the state at %d, but %d was visible before it started", o.applied, o.floor)
			}
			got, ok, err := o.res.view.Get(o.key)
			if errors.Is(err, disk.ErrPower) {
				continue // the release of the view before this one, see event
			}
			if err != nil {
				w.fail("get: %v", err)
			}
			if want, there := w.at(o.key, o.applied); there != ok || string(got) != want {
				w.fail("read %s at %d: %.30q (%v), want %.30q (%v)", o.key, o.applied, got, ok, want, there)
			}
			if w.chance(0.1) {
				w.views = append(w.views, oldView{o.res.view, o.applied})
			} else {
				o.res.view.Release()
			}
			floor = max(floor, o.applied)
		case o.kind == opChange:
		default:
			w.seen["write acknowledged"]++
			i := w.byID[o.r.id]
			if i == 0 {
				w.fail("a write was acknowledged and nobody applied it")
			}
			if i <= o.floor {
				w.fail("a write is at %d, but %d was visible before it started", i, o.floor)
			}
			want := w.casDone[o.r.id]
			if o.kind == opCAS && (o.res.ok != want.ok || string(o.res.value) != string(want.value)) {
				w.fail("compare-and-swap at %d: %v %.30q, want %v %.30q", i, o.res.ok, o.res.value, want.ok, want.value)
			}
			floor = max(floor, i)
		}
	}
	w.floor = floor
}

func (w *world) deliver(i int) {
	msg := w.net[i]
	w.net = slices.Delete(w.net, i, i+1)
	from, to := msg.GetFrom(), msg.GetTo()
	s := w.get(to)
	if *simTrace && w.steps > simSteps+simFinish/2 {
		w.log("%v; refused: %v", msg, s != nil && s.m.removed[from])
	}
	if s == nil || w.cut[[2]uint64{from, to}] || w.chance(w.drop) {
		if s := w.get(from); s != nil && w.chance(0.5) {
			s.m.raw.ReportUnreachable(to)
			w.pump(s)
		}
		return
	}
	if s.m.removed[from] {
		return
	}
	// The network of keel does not repeat messages. All but a proposal could
	// come two times.
	if msg.GetType() != pb.MsgProp && w.chance(0.01) {
		w.net = append(w.net, proto.Clone(msg).(*pb.Message))
	}
	s.m.step(msg)
	w.pump(s)
}

// transfer brings all files to another member, or fails.
func (w *world) transfer(i int) {
	f := w.files[i]
	w.files = slices.Delete(w.files, i, i+1)
	from, to := f.msg.GetFrom(), f.msg.GetTo()
	s := w.get(to)
	err := errors.New("cut")
	if s != nil && !w.cut[[2]uint64{from, to}] && !s.m.removed[from] && !w.chance(0.2) {
		var man *manifest
		if man, err = decodeManifest(f.msg.GetSnapshot().GetData()); err != nil {
			w.fail("%v", err)
		}
		files := f.view.Files()
		if w.chance(0.1) {
			files = io.LimitReader(files, int64(w.rnd.IntN(2000))) // the connection breaks
		}
		var c *lsm.Copy
		c, err = s.m.tree.Receive(man.Tables, files)
		if w.checkPower(s) {
			err = errors.New("the other side is gone")
		} else if err == nil {
			w.log("files of %d for %d at %d", from, to, man.Index)
			receiving := s.m.receiving
			s.m.stepFiles(f.msg, c)
			switch {
			case s.m.receiving > receiving:
				w.seen["files sent"]++
				if receiving > 0 {
					w.seen["files after files"]++
				}
				if len(s.jobs)+len(s.ran) > 0 {
					w.seen["job of no use after files"]++
				}
			default:
				w.seen["files refused"]++
			}
			w.pump(s)
		}
	}
	f.view.Release()
	if w.memberOf(f.proc) != nil {
		f.proc.filesSent(to, err)
		w.pump(f.from)
	}
}

func (w *world) background(s *simMember) {
	f := s.back[0]
	s.back = s.back[1:]
	f()
	w.pump(s)
}

func (w *world) sync(s *simMember) {
	for len(s.back) > 0 { // a save can need the next segment
		f := s.back[0]
		s.back = s.back[1:]
		f()
	}
	n := 1 + w.rnd.IntN(len(s.saves))
	if saves := synced(s.saves[:n]); len(saves) > 0 {
		s.saving = true
		s.err = s.log.Save(saves...)
		s.saving = false
	}
	s.ended = append(s.ended, s.saves[:n]...)
	s.saves = s.saves[n:]
	w.checkPower(s)
}

func (w *world) saved(s *simMember) {
	ended := s.ended
	s.ended = nil
	s.m.saved(ended, s.noRoom, s.err)
	w.pump(s)
}

func (w *world) runJob(s *simMember) {
	i := w.rnd.IntN(len(s.jobs))
	j := s.jobs[i]
	s.jobs = slices.Delete(s.jobs, i, i+1)
	full := w.chance(0.05)
	if full {
		s.disk.Capacity = 1
	}
	err := j.Run()
	s.ran = append(s.ran, ranJob{j, err})
	s.disk.Capacity = 0
	if w.checkPower(s) {
		return
	}
	switch {
	case full && err != nil:
		if !errors.Is(err, syscall.ENOSPC) {
			w.fail("job: %v", err)
		}
		w.seen["flush on a full disk"]++
	case err != nil:
		w.fail("job: %v", err)
	case j.Flush():
		w.seen["flush"]++
	default:
		w.seen["merge"]++
		if slices.ContainsFunc(s.m.man.Tables, func(t lsm.Table) bool { return t.Level >= 2 }) {
			w.seen["merge to level 2 or deeper"]++
		}
	}
}

func (w *world) jobDone(s *simMember) {
	i := w.rnd.IntN(len(s.ran))
	j := s.ran[i]
	s.ran = slices.Delete(s.ran, i, i+1)
	s.m.jobDone(j.Job, j.err)
	if len(s.m.ended) > 0 {
		w.seen["job waits for the list of another job"]++
	}
	w.pump(s)
}

// changeMembers does one step of what an operator does.
func (w *world) changeMembers() {
	up := w.up()
	if len(up) == 0 {
		return
	}
	s := up[w.rnd.IntN(len(up))]
	send := func(typ pb.ConfChangeType, id uint64, url string) {
		w.log("change %v %d", typ, id)
		w.do(s, &simOp{at: s.m, floor: w.floor, kind: opChange,
			r: &request{op: opChange, change: &pb.ConfChange{Type: typ.Enum(), NodeId: new(id)}, url: url}})
	}
	voters, learners := []uint64{}, []uint64{}
	for _, id := range slices.Sorted(maps.Keys(w.conf)) {
		if w.conf[id] {
			voters = append(voters, id)
		} else {
			learners = append(learners, id)
		}
	}
	// Stop processes of removed members first.
	for _, x := range w.members {
		if _, in := w.conf[x.id]; !in && !x.gone && len(w.list) > 3 {
			if x.m != nil {
				w.stop(x, false)
			}
			x.gone = true
			return
		}
	}
	switch {
	case len(learners) > 0:
		// Its process starts when it is a member.
		id := learners[0]
		started := slices.ContainsFunc(w.members, func(s *simMember) bool { return s.id == id && !s.gone })
		if !started {
			x := &simMember{id: id, disk: disk.NewSim()}
			w.members = slices.DeleteFunc(w.members, func(s *simMember) bool { return s.id == id })
			w.members = append(w.members, x)
			w.boot(x, maps.Clone(w.urls), true)
			return
		}
		if s.m.caughtUp(id) {
			send(pb.ConfChangeAddNode, id, "")
		}
	case len(voters) > 3:
		send(pb.ConfChangeRemoveNode, voters[w.rnd.IntN(len(voters))], "")
	default:
		id := uint64(len(w.retired) + len(w.conf) + 1)
		if len(w.retired) > 0 && w.chance(0.2) {
			id = slices.Sorted(maps.Keys(w.retired))[0] // not legal
		}
		send(pb.ConfChangeAddLearnerNode, id, fmt.Sprint("http://", id))
	}
}

// finish ends all faults and waits until the cluster is quiet.
func (w *world) finish() {
	clear(w.cut)
	w.drop, w.crash, w.tick = 0, 0, 0.02
	for _, s := range w.up() {
		w.checkPower(s)
	}
	for _, s := range w.members {
		s.disk.PowerOffAt = 0
	}
	quiet := func() bool {
		for _, s := range w.members {
			if _, in := w.conf[s.id]; in && (s.m == nil || s.m.applied != uint64(len(w.list)) || s.m.lead == 0 || s.m.tree.Busy() || len(s.jobs)+len(s.ran)+len(s.saves)+len(s.ended)+len(s.back) > 0) {
				return false
			}
		}
		return len(w.ops) == 0
	}
	for end := w.steps + simFinish; !quiet(); w.steps++ {
		if w.steps > end {
			var state []string
			for _, s := range w.members {
				if s.m != nil {
					state = append(state, fmt.Sprintf("%d: applied %d leader %d term %d in log %d behind %v", s.id, s.m.applied, s.m.lead, s.m.hard.GetTerm(), s.m.inLog, s.m.tree.Behind())+fmt.Sprint(s.m.raw.Status().Progress))
				}
			}
			w.fail("not quiet at the end: %d entries, %d open requests, members %v: %v", len(w.list), len(w.ops), w.conf, state)
		}
		for _, s := range w.members {
			s.stall, s.noRoom = 0, false
			s.disk.PowerOffAt = 0
			if _, in := w.conf[s.id]; in && s.m == nil {
				s.gone = false
				w.boot(s, maps.Clone(w.urls), true)
			}
		}
		w.event(false)
	}
	if uint64(len(w.list)) < w.floor {
		w.fail("%d entries at the end, but a client saw %d", len(w.list), w.floor)
	}
	for _, v := range w.views {
		w.compare(nil, v.view, v.index, true)
	}
	for _, s := range w.up() {
		if _, in := w.conf[s.id]; !in {
			continue
		}
		w.compare(s, s.m.tree.View(s.m.applied), s.m.applied, true)
		for _, f := range s.back { // the old views are gone now
			f()
		}
		var files, want []string
		names, _ := s.disk.List()
		for _, name := range names {
			if strings.HasSuffix(name, ".tbl") {
				files = append(files, name)
			}
		}
		for _, x := range s.m.tree.View(s.m.applied).Tables() {
			want = append(want, fmt.Sprintf("%016d.tbl", x.Num))
		}
		slices.Sort(want)
		if !slices.Equal(files, want) {
			w.fail("member %d has the files %v, want %v", s.id, files, want)
		}
		got := map[uint64]bool{}
		for _, x := range s.m.status().Members {
			got[x.ID] = !x.Learner
		}
		if !maps.Equal(got, w.conf) {
			w.fail("member %d has the members %v, want %v", s.id, got, w.conf)
		}
	}
}
