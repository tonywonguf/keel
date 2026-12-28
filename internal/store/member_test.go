package store

import (
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
	"github.com/tonywonguf/keel/internal/wal"
)

// step gives a message to a member and returns what it wants to do after that.
func (m *member) testStep(t *testing.T, msg *pb.Message) outputs {
	t.Helper()
	if msg != nil {
		m.step(msg)
	}
	out, err := m.flush()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func types(msgs []*pb.Message) (out []pb.MessageType) {
	for _, msg := range msgs {
		out = append(out, msg.GetType())
	}
	return out
}

// The simulation found this fault one time in about 5,000 runs. Raft lets a
// candidate ask for votes while its own new term is on the way to the disk. If
// the others elect it and its power goes, it does not know the term any more,
// and can win it a second time with other entries.
func TestCandidateIsSilentUntilItsTermIsDurable(t *testing.T) {
	cfg := Config{ID: 1, Peers: map[uint64]string{1: "a", 2: "b", 3: "c"}, TickInterval: 1, ElectionTick: 10, HeartbeatTick: 1}
	m, err := newMember(cfg, disk.NewSim(), wal.State{HardState: &pb.HardState{}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	out := m.testStep(t, nil)
	m.saved(out.saves, false, nil) // the first entries
	for out = m.testStep(t, nil); !slices.Contains(types(out.msgs), pb.MsgPreVote); out = m.testStep(t, nil) {
		m.tick()
	}
	out = m.testStep(t, &pb.Message{Type: pb.MsgPreVoteResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: proto.Uint64(m.hard.GetTerm() + 1)})
	if len(out.saves) != 1 || !out.saves[0].sync || out.saves[0].State.GetTerm() != 2 {
		t.Fatalf("saves %+v, want term 2 with a sync", out.saves)
	}
	if len(out.msgs) > 0 {
		t.Fatalf("messages %v before the term is on the disk", types(out.msgs))
	}
	m.saved(out.saves, false, nil)
	if out = m.testStep(t, nil); !slices.Equal(types(out.msgs), []pb.MessageType{pb.MsgVote, pb.MsgVote}) {
		t.Fatalf("messages %v, want the votes to be asked for", types(out.msgs))
	}
}

// group is a cluster without time: run does everything that waits, at once.
type group struct {
	t     *testing.T
	ms    map[uint64]*member
	down  map[uint64]bool
	files []transfer      // from and to members that are up
	slow  map[uint64]bool // these members only collect jobs
	jobs  map[uint64][]*lsm.Job
}

func newGroup(t *testing.T, n int, tree lsm.Options) *group {
	g := &group{t: t, ms: map[uint64]*member{}, down: map[uint64]bool{}, jobs: map[uint64][]*lsm.Job{}}
	peers := map[uint64]string{}
	for id := uint64(1); id <= uint64(n); id++ {
		peers[id] = fmt.Sprint("m", id)
	}
	for id := range peers {
		cfg := Config{ID: id, Peers: peers, TickInterval: 1, ElectionTick: 10, HeartbeatTick: 1, Tree: tree, MaxLag: 5}
		m, err := newMember(cfg, disk.NewSim(), wal.State{HardState: &pb.HardState{}}, id<<32)
		if err != nil {
			t.Fatal(err)
		}
		g.ms[id] = m
	}
	return g
}

func (g *group) run() {
	g.t.Helper()
	for busy := true; busy; {
		busy = false
		for id := uint64(1); id <= uint64(len(g.ms)); id++ {
			if g.down[id] {
				continue
			}
			m := g.ms[id]
			out := m.testStep(g.t, nil)
			busy = busy || len(out.saves)+len(out.msgs) > 0 || len(out.jobs) > 0
			for _, msg := range out.msgs {
				if to := g.ms[msg.GetTo()]; to != nil && !g.down[msg.GetTo()] {
					to.step(msg)
				}
			}
			if len(out.saves) > 0 {
				m.saved(out.saves, m.noSpace, nil)
			}
			for _, j := range out.jobs {
				if g.slow[id] {
					g.jobs[id] = append(g.jobs[id], j)
				} else {
					m.jobDone(j, j.Run())
				}
			}
			g.files = append(g.files, out.files...)
		}
	}
}

func (g *group) tick(n int) {
	for range n {
		for id, m := range g.ms {
			if !g.down[id] {
				m.tick()
			}
		}
		g.run()
	}
}

func (g *group) leader() *member {
	g.t.Helper()
	for range 100 {
		for id, m := range g.ms {
			if m.leads && !g.down[id] {
				return m
			}
		}
		g.tick(1)
	}
	g.t.Fatal("no leader")
	return nil
}

func (g *group) write(m *member, key string) *result {
	res := &result{}
	m.do(&request{op: opPut, data: command{op: opPut, key: key, value: make([]byte, 100)}.encode(), done: func(r result) { *res = r }})
	g.run()
	return res
}

// The members ask for votes one after the other when the leader seems to be
// dead, and never without a reason.
func TestHintOfADeadLeader(t *testing.T) {
	g := newGroup(t, 5, lsm.Options{})
	g.run()
	g.tick(5) // half of the election timeout
	for id, m := range g.ms {
		if m.elected != 0 || m.hard.GetTerm() != 1 {
			t.Fatalf("member %d had an election without a reason", id)
		}
	}
	old := g.leader()
	term := old.hard.GetTerm()
	g.down[old.id] = true
	var others []*member
	for id := uint64(1); id <= 5; id++ {
		if id != old.id {
			others = append(others, g.ms[id])
		}
	}
	others[0].leaderDied(others[1].id) // no leader, so nothing happens
	if out := others[0].testStep(t, nil); len(out.msgs) > 0 || others[0].lead != old.id {
		t.Fatalf("messages %v after a hint about a follower", types(out.msgs))
	}
	for rank, m := range others {
		m.leaderDied(old.id)
		for wait := 0; wait <= rank; wait++ {
			if wait > 0 {
				m.tick()
			}
			asks := slices.Contains(types(m.testStep(t, nil).msgs), pb.MsgPreVote)
			if asks != (wait == rank) {
				t.Errorf("the member with rank %d asks for votes after %d ticks: %v", rank, wait, asks)
			}
		}
	}
	// The same with an answer to the messages.
	g = newGroup(t, 3, lsm.Options{})
	old = g.leader()
	term = old.hard.GetTerm()
	g.down[old.id] = true
	for id, m := range g.ms {
		if id != old.id {
			m.leaderDied(old.id)
		}
	}
	g.run()
	next := g.leader()
	if next.hard.GetTerm() != term+1 || next.id != 1 && next.id != 2 || next.now != old.now {
		t.Errorf("member %d leads in term %d at tick %d, want the first one in term %d at tick %d", next.id, next.hard.GetTerm(), next.now, term+1, old.now)
	}
	for id, m := range g.ms {
		if want := map[bool]uint64{true: 1, false: 2}[g.down[id]]; uint64(m.elected) != want {
			t.Errorf("member %d counts %d leaders, want %d", id, m.elected, want)
		}
	}
	// A leader does not take a hint about itself.
	next.leaderDied(next.id)
	if g.run(); !next.leads {
		t.Error("the leader gave up")
	}
}

// Two members can ask at the same moment, and a member with an older log can be
// the last one that asked. The next try must not wait for the election timeout.
func TestHintWithoutAMajorityIsTriedAgain(t *testing.T) {
	for _, test := range []string{"split vote", "the first one asks too early", "nobody answers"} {
		g := newGroup(t, 3, lsm.Options{})
		old := g.leader()
		g.write(old, "a")
		var others []*member
		for id := uint64(1); id <= 3; id++ {
			if id != old.id {
				others = append(others, g.ms[id])
			}
		}
		first, second := others[0], others[1]
		if test == "the first one asks too early" {
			g.down[second.id] = true // it misses a write
			g.write(old, "b")
			g.down[second.id] = false
		}
		g.down[old.id] = true
		first.leaderDied(old.id)
		if test == "nobody answers" {
			g.down[second.id] = true
			asked := 0
			for range 9 {
				if slices.Contains(types(first.testStep(t, nil).msgs), pb.MsgPreVote) {
					asked++
				}
				first.tick()
			}
			if asked != 5 {
				t.Errorf("%s: the member asked %d times in 9 ticks, want 5", test, asked)
			}
			continue
		}
		if test != "split vote" {
			g.run() // the second one still knows the leader and refuses
		}
		second.leaderDied(old.id)
		if out := second.testStep(t, nil); len(out.msgs) > 0 {
			t.Fatalf("%s: messages %v before its turn", test, types(out.msgs))
		}
		second.tick()
		if test == "split vote" { // the messages of both are on the way at the same time
			for range 6 {
				outs := []outputs{first.testStep(t, nil), second.testStep(t, nil)}
				for i, out := range outs {
					others[i].saved(out.saves, false, nil)
					for _, msg := range out.msgs {
						if msg.GetTo() == others[1-i].id {
							others[1-i].step(msg)
						}
					}
				}
			}
		}
		g.run()
		for _, m := range others {
			if m.leads {
				t.Fatalf("%s: member %d leads already, so this tests nothing", test, m.id)
			}
		}
		since := first.now
		if next := g.leader(); next.now-since > 3 {
			t.Errorf("%s: a leader after %d ticks, want 3 or less", test, next.now-since)
		}
	}
}

// A write that was with a dead leader is not lost for its client. The entries of
// the next term show that it never happened, so the member proposes it again.
func TestWriteIsProposedAgainInTheNextTerm(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	old := g.leader()
	var others []*member
	for id, m := range g.ms {
		m.cfg.RequestTimeout = 100 // ticks
		if id != old.id {
			others = append(others, m)
		}
	}
	// The leader is cut off, but it lives. It and a follower take a write.
	g.down[old.id] = true
	first := g.write(others[0], "a")
	second := &result{}
	old.do(&request{op: opPut, data: command{op: opPut, key: "b"}.encode(), done: func(r result) { *second = r }})
	out := old.testStep(t, nil)
	old.saved(out.saves, false, nil)
	old.testStep(t, nil)
	var change error
	others[0].do(&request{
		op: opChange, change: &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(old.id)},
		done: func(r result) { change = r.err },
	})
	g.run()
	if first.ok || second.ok || change != nil {
		t.Fatal("a write ended without a majority")
	}
	for _, m := range others {
		m.leaderDied(old.id)
	}
	g.run()
	g.tick(3)
	if !first.ok || first.err != nil {
		t.Errorf("the write of the follower: %+v", first)
	}
	if !errors.Is(change, ErrDropped) || len(others[0].conf.GetVoters()) != 3 {
		t.Errorf("the change of the members: %v, now %v", change, others[0].conf)
	}
	g.down[old.id] = false
	g.tick(3)
	if old.leads || !second.ok || second.err != nil {
		t.Errorf("the write of the old leader: %+v", second)
	}
	for id, m := range g.ms {
		if b, ok, err := m.tree.Get("b"); !ok || err != nil {
			t.Errorf("member %d has %q, %v, %v", id, b, ok, err)
		}
		if len(m.byID) > 0 {
			t.Errorf("member %d still waits for %d writes", id, len(m.byID))
		}
	}
}

// The message with a write can come late. In a later term the sender can have
// proposed the write again already, so nobody may take the old message.
func TestLateProposalIsNotTaken(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	lead := g.leader()
	from := g.ms[lead.id%3+1]
	res := &result{}
	from.do(&request{op: opPut, data: command{op: opPut, key: "a"}.encode(), done: func(r result) { *res = r }})
	var late []*pb.Message
	for _, msg := range from.testStep(t, nil).msgs {
		if msg.GetType() == pb.MsgProp {
			late = append(late, msg)
		}
	}
	if len(late) != 1 || late[0].GetLogTerm() != lead.hard.GetTerm() {
		t.Fatalf("messages %v", late)
	}
	last := func() uint64 { i, _ := lead.storage.LastIndex(); return i }
	before := last()
	for _, wrong := range []uint64{0, lead.hard.GetTerm() - 1, lead.hard.GetTerm() + 1} {
		msg := proto.Clone(late[0]).(*pb.Message)
		msg.LogTerm = new(wrong)
		lead.step(msg)
		if g.run(); last() != before {
			t.Errorf("the leader took a write of term %d in term %d", wrong, lead.hard.GetTerm())
		}
	}
	other := g.ms[from.id%3+1]
	other.step(proto.Clone(late[0]).(*pb.Message))
	if g.run(); last() != before {
		t.Error("a follower passed the write on")
	}
	lead.step(late[0])
	if g.run(); last() != before+1 || !res.ok {
		t.Errorf("the write in its own term: %+v, last entry %d, before %d", res, last(), before)
	}
}

// Files from the leader do not say which writes are in them.
func TestFilesFromTheLeaderEndWrites(t *testing.T) {
	g := newGroup(t, 1, lsm.Options{})
	m := g.leader()
	var got []error
	for _, term := range []uint64{1, 2} {
		r := &request{op: opPut, id: term, term: term, done: func(r result) { got = append(got, r.err) }}
		m.sent, m.byID[term] = append(m.sent, r), r
	}
	waits := &request{op: opPut, done: func(result) { t.Error("raft never had this write") }}
	m.waiting = append(m.waiting, waits)
	man := *m.man
	m.finish(&save{man: &man, copy: &lsm.Copy{}})
	if len(got) != 2 || !errors.Is(got[0], ErrTimeout) || !errors.Is(got[1], ErrTimeout) {
		t.Errorf("answers %v, want two times that the outcome is unknown", got)
	}
	if len(m.sent)+len(m.byID) > 0 || len(m.waiting) != 1 {
		t.Errorf("%d sent, %d by id, %d waiting", len(m.sent), len(m.byID), len(m.waiting))
	}
}

// A leader without room in its log takes no writes. They wait, and the writes
// of other members are dropped.
func TestFullLeaderTakesNoWrites(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	lead := g.leader()
	follower := g.ms[lead.id%3+1]
	if res := g.write(lead, "a"); !res.ok {
		t.Fatal(res.err)
	}
	lead.saved(nil, true, nil)
	last, _ := lead.storage.LastIndex()
	for _, m := range g.ms {
		m.cfg.RequestTimeout = 5 // ticks
	}
	own, other := g.write(lead, "b"), g.write(follower, "c")
	g.tick(4)
	if now, _ := lead.storage.LastIndex(); now != last || own.ok || own.err != nil || other.ok || other.err != nil {
		t.Fatalf("last entry %d, then %d; answers %+v and %+v", last, now, own, other)
	}
	lead.saved(nil, false, nil)
	if g.run(); !own.ok || !other.ok {
		t.Errorf("the writes that waited: %+v and %+v", own, other)
	}
	// Nobody waits any more for a write after its time limit.
	lead.saved(nil, true, nil)
	late := g.write(follower, "e")
	last, _ = lead.storage.LastIndex()
	g.tick(lead.cfg.requestTicks())
	lead.saved(nil, false, nil)
	g.run()
	if now, _ := lead.storage.LastIndex(); now != last || !errors.Is(late.err, ErrTimeout) || len(lead.others) > 0 {
		t.Errorf("last entry %d, then %d; answer %+v; %d proposals", last, now, late, len(lead.others))
	}
	// One round takes one message of another member. Else a round could take much
	// more than the limit of the rate allows.
	for range 3 {
		msg := &pb.Message{Type: pb.MsgProp.Enum(), From: new(follower.id), LogTerm: new(lead.raw.BasicStatus().GetTerm()),
			Entries: []*pb.Entry{{Type: pb.EntryNormal.Enum(), Data: command{op: opPut, key: "f", value: []byte("v")}.encode()}}}
		lead.others = append(lead.others, proposal{msg, lead.now + 5})
	}
	if lead.propose(); len(lead.others) != 2 {
		t.Errorf("%d of 3 messages wait after one round, want 2", len(lead.others))
	}
	g.run()
	// A follower without room is not the one that decides.
	follower.saved(nil, true, nil)
	if res := g.write(follower, "d"); !res.ok {
		t.Errorf("write through a follower without room: %+v", res)
	}
}

// The limit keeps one message below maxMessage and lets heartbeats go in
// between.
func TestProposalHasALimit(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	lead := g.leader()
	f := g.ms[lead.id%3+1] // it sends its writes to the leader
	const size, writes = maxBatch / 4, 10
	for range writes {
		f.do(&request{op: opPut, data: command{op: opPut, key: "k", value: make([]byte, size)}.encode(), done: func(result) {}})
	}
	total := 0
	for _, msg := range f.testStep(t, nil).msgs {
		if msg.GetType() != pb.MsgProp {
			continue
		}
		// Four values and their keys are more than maxBatch.
		if n := len(msg.GetEntries()); n > 4 {
			t.Errorf("a proposal with %d writes of %d bytes", n, size)
		}
		total += len(msg.GetEntries())
	}
	if total != writes {
		t.Errorf("proposed %d writes, want %d", total, writes)
	}
}

// After a transfer raft goes on behind the files, and after a failed one it
// starts again from what the member had.
func TestFilesSentTellsRaft(t *testing.T) {
	g := newGroup(t, 3, tiny)
	lead := g.leader()
	away := lead.id%3 + 1
	g.down[away] = true
	for i := range 200 {
		if res := g.write(lead, fmt.Sprint("k", i)); !res.ok {
			t.Fatal(res.err)
		}
	}
	g.tick(30) // so long that the leader does not count on this member any more
	for i := range 200 {
		g.write(lead, fmt.Sprint("k", i))
	}
	delete(g.down, away)
	next := func() (state tracker.StateType, next uint64) {
		lead.raw.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
			if id == away {
				state, next = pr.State, pr.Next
			}
		})
		return state, next
	}
	last := func() uint64 { i, _ := g.ms[away].storage.LastIndex(); return i }
	for _, failed := range []bool{true, false} {
		for g.files = nil; len(g.files) == 0; g.tick(1) {
		}
		if state, _ := next(); state != tracker.StateSnapshot {
			t.Fatalf("state %v, want the wait for files", state)
		}
		index := g.files[0].msg.GetSnapshot().GetMetadata().GetIndex()
		var err error
		if failed {
			err = errors.New("no")
		}
		lead.filesSent(away, err)
		want := index + 1
		if failed {
			want = last() + 1
		}
		if state, got := next(); state != tracker.StateProbe || got != want {
			t.Errorf("failed %v: state %v, next entry %d, want %d", failed, state, got, want)
		}
	}
}

// A failed sync ends the member, and the first error stays the reason.
func TestFirstErrorEndsMember(t *testing.T) {
	m := newGroup(t, 3, lsm.Options{}).ms[1]
	first := errors.New("the disk is gone")
	for _, err := range []error{nil, first, errors.New("later")} {
		m.saved(nil, false, err)
		want := first
		if err == nil {
			want = nil
		}
		if _, got := m.flush(); got != want {
			t.Errorf("after %v: %v, want %v", err, got, want)
		}
	}
}

// The time without progress starts with the first save that waits, not with
// the last save before a quiet time.
func TestOnlyASlowLogIsStuck(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	lead := g.leader()
	g.tick(5 * lead.cfg.ElectionTick)
	lead.do(&request{op: opPut, data: command{op: opPut, key: "k"}.encode(), done: func(result) {}})
	out := lead.testStep(t, nil)
	if len(out.saves) == 0 || lead.stuck() || len(out.msgs) == 0 {
		t.Fatalf("%d saves, stuck %v, messages %v", len(out.saves), lead.stuck(), types(out.msgs))
	}
	for range lead.cfg.ElectionTick {
		lead.tick()
	}
	if lead.stuck() {
		t.Error("stuck before the election timeout is over")
	}
	lead.tick()
	if msgs := lead.testStep(t, nil).msgs; !lead.stuck() || len(msgs) > 0 {
		t.Errorf("stuck %v, and it still sends %v", lead.stuck(), types(msgs))
	}
	lead.saved(out.saves, false, nil)
	if lead.stuck() {
		t.Error("stuck after the log is done")
	}
}

// A follower that is behind with its flushes does not confirm entries, so the
// leader sends only a limited number. It still answers heartbeats.
func TestFollowerBehindHoldsItsAcks(t *testing.T) {
	g := newGroup(t, 3, tiny)
	lead := g.leader()
	slow := g.ms[lead.id%3+1]
	g.slow = map[uint64]bool{slow.id: true}
	progress := func() (match uint64, active bool) {
		lead.raw.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
			if id == slow.id {
				match, active = pr.Match, pr.RecentActive
			}
		})
		return match, active
	}
	write := func(n int) {
		for i := range n {
			if res := g.write(lead, fmt.Sprint("k", i)); !res.ok {
				t.Fatal(res.err)
			}
		}
	}
	for !slow.tree.Behind() {
		write(1)
	}
	before, _ := progress()
	write(20)
	g.tick(3 * lead.cfg.ElectionTick) // the leader forgets old answers
	last, _ := lead.storage.LastIndex()
	if match, active := progress(); match > before+1 || !active {
		t.Fatalf("confirmed %d, then %d of %d; answers heartbeats: %v", before, match, last, active)
	}
	for len(g.jobs[slow.id]) > 0 {
		jobs := g.jobs[slow.id]
		g.jobs[slow.id] = nil
		for _, j := range jobs {
			slow.jobDone(j, j.Run())
		}
		g.run()
	}
	g.tick(3)
	if match, _ := progress(); match != last {
		t.Errorf("confirmed %d of %d after the flushes", match, last)
	}
}

func TestWhichChangesAreLegal(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	lead := g.leader()
	other, out := lead.id%3+1, (lead.id+1)%3+1
	const add, learn, remove = pb.ConfChangeAddNode, pb.ConfChangeAddLearnerNode, pb.ConfChangeRemoveNode
	for i, step := range []struct {
		typ   pb.ConfChangeType
		id    uint64
		legal bool
	}{
		{add, other, false},
		{learn, other, false},
		{remove, 9, false},
		{learn, 4, true},
		{learn, 4, false},
		{add, 4, true},
		{remove, 4, true},
		{add, 4, false}, // an id is used one time
		{learn, 4, false},
		{learn, 5, true},
		{remove, 5, true}, // a learner can go too
		{remove, out, true},
		{remove, other, true},
		{remove, lead.id, false}, // the last one with a vote
		{learn, 6, true},
		{remove, lead.id, false},
	} {
		var res result
		lead.do(&request{op: opChange, url: "u", done: func(r result) { res = r },
			change: &pb.ConfChange{Type: step.typ.Enum(), NodeId: new(step.id)}})
		if g.run(); res.ok != step.legal || !step.legal && !errors.Is(res.err, ErrInvalid) {
			t.Fatalf("step %d, %v of member %d: %+v, want legal %v", i, step.typ, step.id, res, step.legal)
		}
		if step.typ == remove && step.legal {
			g.down[step.id] = true
		}
	}
}

// A leader hands over to the member with the longest log, and a learner gets its
// vote only when its log has almost everything.
func TestWhoIsBehind(t *testing.T) {
	g := newGroup(t, 4, lsm.Options{})
	lead := g.leader()
	g.tick(2) // all members answer
	var others []uint64
	for id := range uint64(4) {
		if id+1 != lead.id {
			others = append(others, id+1)
		}
	}
	if got := lead.successors(); !slices.Equal(got, others) {
		t.Fatalf("successors %v, want %v", got, others)
	}
	behind := others[0]
	g.down[behind] = true
	for i := range lead.cfg.MaxLag {
		g.write(lead, fmt.Sprint("k", i))
	}
	if !lead.caughtUp(behind) {
		t.Errorf("a member that misses %d entries is too far behind", lead.cfg.MaxLag)
	}
	g.write(lead, "one more")
	if lead.caughtUp(behind) {
		t.Errorf("a member that misses %d entries has caught up", lead.cfg.MaxLag+1)
	}
	if !lead.caughtUp(others[1]) || g.ms[others[1]].caughtUp(lead.id) {
		t.Error("only the leader knows who has caught up")
	}
	if got, want := lead.successors(), []uint64{others[1], others[2], behind}; !slices.Equal(got, want) {
		t.Errorf("successors %v, want %v", got, want)
	}
}

func TestStatusIsInOrder(t *testing.T) {
	g := newGroup(t, 3, lsm.Options{})
	lead := g.leader()
	for id, typ := range map[uint64]pb.ConfChangeType{4: pb.ConfChangeAddLearnerNode, 5: pb.ConfChangeAddNode} {
		lead.do(&request{op: opChange, change: &pb.ConfChange{Type: typ.Enum(), NodeId: new(id)}, url: "x", done: func(r result) {
			if r.err != nil {
				t.Error(r.err)
			}
		}})
		g.run()
	}
	var got []uint64
	for _, m := range lead.status().Members {
		got = append(got, m.ID)
	}
	if !slices.Equal(got, []uint64{1, 2, 3, 4, 5}) {
		t.Errorf("members %v", got)
	}
}

func TestRaftLogger(t *testing.T) {
	var b strings.Builder
	l := raftLogger{&raft.DefaultLogger{Logger: log.New(&b, "", 0)}}
	l.Infof("entry at index %d missing from unstable log; ignoring", 7)
	l.Infof("%d became leader", 1)
	if b.String() != "INFO: 1 became leader\n" {
		t.Errorf("log: %q", b.String())
	}
}
