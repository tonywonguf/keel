package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"slices"
	"strings"
	"syscall"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/lsm"
	"github.com/tonywonguf/keel/internal/wal"
)

// member is one member of the cluster as a plain struct. It has no goroutine,
// clock or socket, and it does not write to the disk. Its owner calls one
// method for each thing that happens:
//
//	do        a client request came
//	step      a message from another member came (stepFiles: with table files)
//	tick      a part of the election timeout is over
//	saved     the log synced some saves
//	jobDone   a flush or a merge ended
//
// and then flush, which returns what the owner must do now. Node connects it
// to goroutines, the network and the disk. The simulation in the tests connects
// several members to one event queue.
//
// The only disk access here is a read of the old value for a compare-and-swap
// on a key that is not in memory.
type member struct {
	id      uint64
	cfg     Config
	raw     *raft.RawNode
	storage *storage
	tree    *lsm.Tree
	now     int // ticks since the start
	out     outputs
	err     error // the first one is final

	// Raft state.
	hard     *pb.HardState // newest term, vote and commit index
	lead     uint64
	leads    bool          // this member is the leader
	elected  int           // how often it saw a new leader
	campaign int           // tick: ask for votes then, if there is no leader yet
	inLog    int           // saves that are not synced yet
	progress int           // tick when the log last ended a sync, or got work after a pause
	held     []*pb.Message // acks that wait until the tree can take more
	term     uint64        // the one on the disk
	early    []*pb.Message // from a newer term

	// The replicated state besides the keys, after the entry applied.
	applied, appliedTerm uint64
	conf                 *pb.ConfState
	peers                map[uint64]string
	removed              map[uint64]bool
	changed              bool // peers or removed are new for the owner

	// The files.
	man       *manifest  // what counts now
	frozen    *manifest  // what the next flush will cover
	flushSoon bool       // the files do not know the newest member
	cuts      []uint64   // indexes of the last flushes; raft's log in memory starts after cuts[0]
	ended     []*lsm.Job // have their files, and wait for their turn in the log
	logged    *lsm.Job   // the log saves its list of tables now
	jobAfter  int        // tick: no new job before
	copy      *lsm.Copy  // files that came with the message that raft gets now
	receiving int        // states from the leader that the log saves now
	noSpace   bool       // the log has no room for its next segment
	debt      float64    // see lsm.Tree.Debt, at the last tick
	debts     map[uint64]told
	budget    int // bytes of entries that a leader takes until the next tick

	// Requests. All lists are in the order of the time limits.
	ids     uint64     // last request id
	waiting []*request // writes that raft did not take yet
	others  []proposal // writes of other members that raft did not take yet
	sent    []*request // writes in raft
	byID    map[uint64]*request
	reads   []*request // reads that wait for the next round
	round   *round
	checked []*request // reads that wait until their index is applied
}

// outputs is what the owner must do. The parts are independent of each other.
// The things in one list are in order.
type outputs struct {
	saves []*save       // give them to the log, then call saved
	msgs  []*pb.Message // send them now
	files []transfer    // send them in the background, then call filesSent
	jobs  []*lsm.Job    // run each in the background, then call jobDone
}

// transfer is a message with all table files of a state.
type transfer struct {
	msg  *pb.Message
	view *lsm.View // release it at the end
}

// save is one change of the log, and what may happen only after it is synced.
type save struct {
	wal.Save
	sync bool
	then []*pb.Message // votes, acks, and what raft tells itself
	man  *manifest     // the state that counts now
	job  *lsm.Job      // the flush or merge that made it,
	copy *lsm.Copy     // or the files that came from the leader
}

// synced returns the parts of saves that need a sync now. The others have only a
// new commit index, which each later save has too.
func synced(saves []*save) (out []wal.Save) {
	for _, s := range saves {
		if s.sync {
			out = append(out, s.Save)
		}
	}
	return out
}

// round is one check with a majority that the leader still leads. It answers
// all reads that waited when it started, and no later one.
type round struct {
	id    uint64
	since int
	reads []*request
}

const (
	opRead   byte = 'R'
	opChange byte = 'M' // of the members
)

type request struct {
	op      byte
	data    []byte         // the encoded command of a write
	change  *pb.ConfChange // of the members
	url     string         // of a new member
	id      uint64
	term    uint64 // a write was sent to the leader of this term
	index   uint64 // a read gets the state after this entry
	expires int    // tick
	over    bool
	done    func(result)
}

// told is the debt that another member sent with an answer to a heartbeat.
type told struct {
	debt float64
	at   int // tick
}

// proposal has writes that another member sent to this leader.
type proposal struct {
	*pb.Message
	expires int
}

type result struct {
	err   error
	ok    bool      // CAS: it swapped
	value []byte    // CAS: the value now
	view  *lsm.View // read: the state; the caller must release it
}

func (r *request) answer(res result) {
	r.over, r.data = true, nil
	r.done(res)
}

// storage gives raft the entries, which are all in memory. For a member that is
// too far behind, raft gets the index of the present files, and member.send
// adds the files.
type storage struct {
	*raft.MemoryStorage
	m *member
}

func (s *storage) Snapshot() (*pb.Snapshot, error) { return s.m.man.snapshot(), nil }

const (
	roundTicks     = 3  // a leadership check without an answer is made again
	retryTicks     = 20 // between two tries of a flush on a full disk
	maxCuts        = 4  // memory tables of old entries that stay for a slow member
	maxBatch       = 1 << 20
	maxInflight    = 4 << 20 // to one member without an ack
	maxUncommitted = 64 << 20
	freeDebt       = 8  // memory tables behind with the merges, see lsm.Tree.Debt
	fullPace       = 10 // ticks for the writes of one memory table at the start of the limit
)

// newMember starts a member from what its log has. ids is a random number, so
// that an answer to an earlier process of this member fits no request.
func newMember(cfg Config, fs disk.FS, st wal.State, ids uint64) (*member, error) {
	m := &member{id: cfg.ID, cfg: cfg, ids: ids, hard: st.HardState, term: st.HardState.GetTerm(), byID: map[uint64]*request{}, debts: map[uint64]told{}}
	m.man = &manifest{Peers: cfg.Peers}
	if st.Mark.Index > 0 {
		var err error
		if m.man, err = decodeManifest([]byte(st.Mark.Data)); err != nil {
			return nil, fmt.Errorf("%w: %w", wal.ErrDamaged, err)
		}
	}
	var err error
	if m.tree, err = lsm.Open(fs, m.man.Tables, cfg.Tree); err != nil {
		return nil, err
	}
	m.load(m.man)
	m.storage = &storage{raft.NewMemoryStorage(), m}
	if m.man.Index > 0 {
		m.fail(m.storage.ApplySnapshot(m.man.snapshot()))
	}
	m.fail(m.storage.SetHardState(st.HardState))
	m.fail(m.storage.Append(st.Entries))
	logger := cfg.Logger
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	m.raw, err = raft.NewRawNode(&raft.Config{
		ID:                        cfg.ID,
		ElectionTick:              cfg.ElectionTick,
		HeartbeatTick:             cfg.HeartbeatTick,
		Storage:                   m.storage,
		AsyncStorageWrites:        true,
		Applied:                   m.man.Index,
		MaxSizePerMsg:             maxBatch,
		MaxInflightMsgs:           256,
		MaxInflightBytes:          maxInflight,
		MaxUncommittedEntriesSize: maxUncommitted,
		CheckQuorum:               true,
		PreVote:                   true,
		StepDownOnRemoval:         true,
		Logger:                    raftLogger{&raft.DefaultLogger{Logger: logger}},
	})
	if err != nil {
		return nil, err
	}
	if st.Empty() && !cfg.Join {
		var peers []raft.Peer
		for _, id := range slices.Sorted(maps.Keys(cfg.Peers)) {
			b, _ := json.Marshal(change{URL: cfg.Peers[id]})
			peers = append(peers, raft.Peer{ID: id, Context: b})
		}
		m.fail(m.raw.Bootstrap(peers))
	}
	return m, m.err
}

// raftLogger drops one message that says nothing: the log syncs several saves at
// once, and then raft hears two times that an entry is durable.
type raftLogger struct{ *raft.DefaultLogger }

func (l raftLogger) Infof(format string, v ...any) {
	if !strings.Contains(format, "missing from unstable log") {
		l.DefaultLogger.Infof(format, v...)
	}
}

// load takes everything besides the keys from a manifest.
func (m *member) load(man *manifest) {
	m.man = man
	m.cuts = []uint64{man.Index}
	m.applied, m.appliedTerm = man.Index, man.Term
	m.conf = &pb.ConfState{Voters: man.Voters, Learners: man.Learners}
	m.changed, m.flushSoon = true, false
	m.peers, m.removed = map[uint64]string{}, map[uint64]bool{}
	maps.Copy(m.peers, man.Peers)
	for _, id := range man.Removed {
		m.removed[id] = true
	}
}

func (m *member) fail(err error) {
	if m.err == nil {
		m.err = err
	}
}

// tick is called at a fixed interval.
func (m *member) tick() {
	m.now++
	m.pace()
	m.raw.Tick()
	if m.now == m.campaign && m.lead == raft.None {
		m.askForVotes()
	}
	m.waiting = m.expire(m.waiting, ErrDropped) // raft never had them
	m.sent = m.expire(m.sent, ErrTimeout)
	m.others = slices.DeleteFunc(m.others, func(p proposal) bool { return p.expires <= m.now })
	m.checked = m.expire(m.checked, ErrTimeout)
	if m.round != nil && m.now-m.round.since >= roundTicks {
		m.endRound()
	}
	m.reads = m.expire(m.reads, ErrTimeout)
}

func (m *member) expire(list []*request, err error) []*request {
	return slices.DeleteFunc(list, func(r *request) bool {
		if !r.over && r.expires <= m.now {
			r.answer(result{err: err})
		}
		if r.over {
			delete(m.byID, r.id)
		}
		return r.over
	})
}

// do starts a client request. r.done gets the answer, always.
func (m *member) do(r *request) {
	r.expires = m.now + m.cfg.requestTicks()
	if r.op == opRead {
		m.reads = append(m.reads, r)
		return
	}
	m.ids++
	r.id = m.ids
	if r.op != opChange {
		setID(r.data, r.id)
	}
	m.waiting = append(m.waiting, r)
}

// step takes a message from another member. An error means that raft has no use
// for it.
func (m *member) step(msg *pb.Message) {
	if msg.GetType() == pb.MsgProp {
		m.others = append(m.others, proposal{msg, m.now + m.cfg.requestTicks()})
		return
	}
	if msg.GetType() == pb.MsgHeartbeatResp {
		m.debts[msg.GetFrom()] = told{float64(msg.GetIndex()) / 1000, m.now}
	}
	if msg.GetType() == pb.MsgReadIndex && m.newAlone() {
		return // the other member asks again
	}
	_ = m.raw.Step(msg)
}

// full is true for a leader that must not take writes now. They wait.
func (m *member) full() bool {
	return m.leads && (m.noSpace || m.tree.Behind() || m.budget <= 0)
}

// pace sets how many bytes of entries this member takes as a leader until the
// next tick. When the merges are behind, the disks cannot do what the clients
// want. Then the writes must become slower, and it is better to do this early
// and in small steps than to stop all of them for a long merge. Each memory
// table more of debt halves the pace, so it settles where the merges keep up.
func (m *member) pace() {
	m.debt = m.tree.Debt()
	if m.leads {
		if debt := max(m.debt, m.othersDebt()); debt > freeDebt {
			m.budget = min(m.budget, 0) + 1 + int(float64(m.tree.MemtableSize())/fullPace*math.Exp2(freeDebt-debt))
			return
		}
	}
	m.budget = math.MaxInt
}

// othersDebt is a debt that no more than a minority of the voters is above. So
// one slow member does not make the writes slower. A member that does not answer
// counts as the slowest one.
func (m *member) othersDebt() float64 {
	var debts []float64
	for _, id := range m.conf.GetVoters() {
		debt := math.Inf(1)
		if told := m.debts[id]; id == m.id {
			debt = m.debt
		} else if told.at > 0 && m.now-told.at <= m.cfg.ElectionTick {
			debt = told.debt
		}
		debts = append(debts, debt)
	}
	slices.Sort(debts)
	if debt := debts[len(debts)/2]; !math.IsInf(debt, 1) {
		return debt
	}
	return 0 // no majority answers, so no write can end anyway
}

// stepFiles takes a message that came with the files of a state.
func (m *member) stepFiles(msg *pb.Message, c *lsm.Copy) {
	m.copy = c
	m.step(msg)
	m.advance()
	if m.copy != nil {
		m.copy.Drop() // raft had no use for it
		m.copy = nil
	}
}

// leaderDied is called when the process of the leader seems to be dead. That is
// a hint and no proof. It lets this member forget the leader and give its vote
// to another one before the election timeout. Nothing else changes: a new leader
// needs a majority of members that miss the old one too, and a complete log.
func (m *member) leaderDied(id uint64) {
	if id != m.lead || m.leads {
		return
	}
	m.fail(m.raw.ForgetLeader())
	// The others got the same hint. One after the other asks for votes, so that
	// they do not split them.
	voters := slices.Sorted(slices.Values(m.conf.GetVoters()))
	voters = slices.DeleteFunc(voters, func(v uint64) bool { return v == id })
	m.campaign = m.now + max(0, slices.Index(voters, m.id))
	if m.campaign == m.now {
		m.askForVotes()
	}
}

// askForVotes asks again after all others had their turn, until there is a
// leader. Votes can be split, and a member that had no hint yet refuses.
func (m *member) askForVotes() {
	m.fail(m.raw.Campaign())
	m.campaign = m.now + len(m.conf.GetVoters()) - 1
}

// filesSent is called at the end of a transfer. Raft waits for it.
func (m *member) filesSent(to uint64, err error) {
	status := raft.SnapshotFinish
	if err != nil {
		status = raft.SnapshotFailure
	}
	m.raw.ReportSnapshot(to, status)
}

// flush lets raft work and returns what the owner must do.
func (m *member) flush() (outputs, error) {
	m.advance()
	m.startJobs()
	out := m.out
	m.out = outputs{}
	return out, m.err
}

func (m *member) advance() {
	for m.err == nil {
		m.propose()
		m.startRound()
		if !m.raw.HasReady() {
			return
		}
		m.ready(m.raw.Ready())
	}
}

func (m *member) ready(rd raft.Ready) {
	if s := rd.SoftState; s != nil {
		if s.Lead != m.lead && s.Lead != raft.None {
			m.elected++
			if m.round != nil {
				m.endRound() // the old leader does not answer any more
			}
		}
		m.lead, m.leads = s.Lead, s.RaftState == raft.StateLeader
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		m.hard = proto.Clone(rd.HardState).(*pb.HardState)
	}
	for _, rs := range rd.ReadStates {
		m.confirm(binary.LittleEndian.Uint64(rs.RequestCtx), rs.Index)
	}
	for _, msg := range rd.Messages {
		switch msg.GetTo() {
		case raft.LocalAppendThread:
			m.save(rd, msg.GetResponses())
		case raft.LocalApplyThread:
			m.apply(msg.GetEntries())
			m.deliver(msg.GetResponses())
		default:
			m.send(msg)
		}
	}
}

// save gives the log what raft wants to have there: entries, a new term or
// vote, or a state from the leader. A new commit index alone needs no sync: it
// goes with the next save.
func (m *member) save(rd raft.Ready, then []*pb.Message) {
	s := &save{Save: wal.Save{State: m.hard, Entries: rd.Entries}, sync: rd.MustSync, then: then}
	for _, e := range rd.Entries {
		m.budget -= len(e.GetData())
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		man, err := decodeManifest(rd.Snapshot.GetData())
		if err != nil || m.copy == nil {
			m.fail(errors.Join(errors.New("store: a state from the leader without its files"), err))
			return
		}
		man.Tables = m.copy.Tables // the leader has other file names
		s.Mark, s.man, s.copy, s.sync = man.mark(true), man, m.copy, true
		m.copy = nil
		m.receiving++
	}
	if !s.sync && m.inLog == 0 {
		m.finish(s) // nothing to wait for
		return
	}
	m.log(s)
}

func (m *member) log(s *save) {
	if m.inLog == 0 {
		m.progress = m.now
	}
	m.inLog++
	m.out.saves = append(m.out.saves, s)
}

// saved is called when saves are synced, in their order. noSpace says that the
// log has no room for its next segment.
func (m *member) saved(saves []*save, noSpace bool, err error) {
	m.fail(err)
	m.progress, m.noSpace = m.now, noSpace
	for _, s := range saves {
		if m.err == nil {
			m.inLog--
			m.finish(s)
		}
	}
}

// finish does what had to wait for the sync.
func (m *member) finish(s *save) {
	if s.sync {
		m.term = s.State.GetTerm()
	}
	switch {
	case s.copy != nil:
		m.fail(m.storage.ApplySnapshot(s.man.snapshot()))
		m.tree.Replace(s.copy)
		m.load(s.man)
		for _, r := range m.sent { // nobody knows if it is in the files
			if !r.over {
				r.answer(result{err: ErrTimeout})
			}
		}
		m.sent = nil
		clear(m.byID)
		for _, j := range m.ended {
			m.tree.Drop(j)
		}
		m.frozen, m.ended = nil, nil
		m.receiving--
		m.answerReads()
	case s.job != nil:
		m.tree.Install(s.job)
		m.man, m.logged = s.man, nil
		if s.man.Index > m.cuts[len(m.cuts)-1] {
			m.frozen = nil
			m.cuts = append(m.cuts, s.man.Index)
			m.compact()
		}
		m.logJob()
	}
	if len(s.Entries) > 0 {
		m.fail(m.storage.Append(s.Entries))
	}
	early := m.early
	m.early = nil
	m.deliver(early)
	m.deliver(s.then)
	if !m.tree.Behind() {
		held := m.held
		m.held = nil
		m.deliver(held)
	}
}

// compact drops entries from memory that the files have. The entries since the
// flush before stay, and the leader keeps more, up to a limit, if a member that
// answers still needs them. Without this, a member that gets all files under
// load would need the files again at the end of the transfer.
func (m *member) compact() {
	need := m.cuts[len(m.cuts)-2]
	if m.leads {
		m.raw.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
			if id != m.id && pr.RecentActive {
				need = min(need, max(pr.Match, pr.PendingSnapshot))
			}
		})
	}
	for len(m.cuts) > 2 && (m.cuts[1] <= need || len(m.cuts) > maxCuts) {
		m.cuts = m.cuts[1:]
	}
	if first, _ := m.storage.FirstIndex(); m.cuts[0] >= first {
		m.fail(m.storage.Compact(m.cuts[0]))
	}
}

// deliver sends messages that waited for something, and gives raft those that
// are for itself. While this member has no room in memory, the leader gets no
// acks from it. So it sends no more than maxInflight.
func (m *member) deliver(msgs []*pb.Message) {
	for _, msg := range msgs {
		switch {
		case msg.GetTo() == m.id:
			// A member that was removed has no more use for its own acks.
			if err := m.raw.Step(msg); !errors.Is(err, raft.ErrStepPeerNotFound) {
				m.fail(err)
			}
		case msg.GetType() == pb.MsgAppResp && m.tree.Behind():
			m.held = append(m.held, msg)
		default:
			m.send(msg)
		}
	}
}

func (m *member) send(msg *pb.Message) {
	files := msg.GetType() == pb.MsgSnap
	preVote := msg.GetType() == pb.MsgPreVote || msg.GetType() == pb.MsgPreVoteResp // has a term that did not start
	if msg.GetType() == pb.MsgProp {
		msg.LogTerm = new(m.hard.GetTerm()) // raft does not use it here
	}
	if msg.GetType() == pb.MsgHeartbeatResp {
		msg.Index = new(uint64(m.debt * 1000)) // nor this
	}
	switch {
	case msg.GetTerm() > m.term && !preVote:
		// A member says nothing in a term that its disk does not have. Raft
		// lets a candidate ask for votes at once. It could win with the votes
		// of others, lose its power, and win the same term a second time, with
		// other entries at the same places.
		m.early = append(m.early, msg)
	case m.stuck() && files:
		m.filesSent(msg.GetTo(), errors.New("stuck"))
	case m.stuck():
	case files && !m.man.has(msg.GetTo()):
		// Raft refuses a state without the member that gets it. There will be
		// newer files soon.
		m.filesSent(msg.GetTo(), errors.New("too old"))
	case files:
		// There can be a new list of files since raft made the message.
		view, man := m.tree.View(m.applied), *m.man
		man.Tables = view.Tables()
		msg.Snapshot = man.snapshot()
		m.out.files = append(m.out.files, transfer{msg, view})
	default:
		m.out.msgs = append(m.out.msgs, msg)
	}
}

// stuck is true when the log makes no progress for longer than the election
// timeout. Then this member says nothing, so that the others replace it if it
// leads. Without this rule a leader with a dead disk would keep its place with
// heartbeats, and no write would ever end.
func (m *member) stuck() bool { return m.inLog > 0 && m.now-m.progress > m.cfg.ElectionTick }

// propose gives raft some of the writes that wait: one message of another
// member, and many of the own ones at once. Without a leader the own ones stay
// here until their time ends. Then it is certain that they never happen.
func (m *member) propose() {
	for len(m.others) > 0 && !m.full() {
		msg, st := m.others[0].Message, m.raw.BasicStatus()
		m.others = m.others[1:]
		// Only the leader of the term in which it was sent can take it, see again.
		if st.RaftState == raft.StateLeader && st.GetTerm() == msg.GetLogTerm() && m.raw.Step(msg) == nil {
			break
		}
	}
	if len(m.waiting) == 0 || m.lead == raft.None || m.full() {
		return
	}
	limit := maxBatch
	if m.leads {
		limit = min(limit, m.budget)
	}
	var ents []*pb.Entry
	n, size, term := 0, 0, m.raw.BasicStatus().GetTerm()
	for ; n < len(m.waiting) && size < limit; n++ {
		r := m.waiting[n]
		e := &pb.Entry{Type: pb.EntryNormal.Enum(), Data: r.data}
		if r.op == opChange {
			b, _ := json.Marshal(change{ID: r.id, URL: r.url})
			r.change.Context = b
			b, err := proto.Marshal(r.change)
			m.fail(err)
			e = &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: b}
		}
		size += len(e.Data)
		ents = append(ents, e)
	}
	if err := m.raw.Step(&pb.Message{Type: pb.MsgProp.Enum(), From: new(m.id), Entries: ents}); err != nil {
		return // raft did not take them, for example during a hand-over
	}
	for _, r := range m.waiting[:n] {
		m.byID[r.id], r.term = r, term
	}
	m.sent = append(m.sent, m.waiting[:n]...)
	m.waiting = m.waiting[n:]
}

// again proposes writes a second time when the first entry of a new term is
// applied. A write that was sent in an older term can only be in an entry of
// that term, all of these come before, and it was not in one. So it can never
// happen, and the client does not have to know that a leader died. A change of
// the members is refused: the caller must look at the present ones first.
func (m *member) again(term uint64) {
	var old []*request
	m.sent = slices.DeleteFunc(m.sent, func(r *request) bool {
		switch {
		case r.over || r.term >= term:
			return r.over
		case r.op == opChange:
			r.answer(result{err: ErrDropped})
			delete(m.byID, r.id)
		default:
			old = append(old, r)
		}
		return true
	})
	m.waiting = append(old, m.waiting...)
}

// newAlone is true for the leader of a group of one until it has applied an
// entry of its own term. The commit index on a disk can be older than the last
// acknowledged write. Raft knows this and lets the reads of a new leader wait,
// but not in a group of one.
func (m *member) newAlone() bool {
	return m.leads && len(m.conf.GetVoters()) == 1 && m.appliedTerm != m.hard.GetTerm()
}

// startRound asks the leader for a check, if reads wait and no check runs. A
// member without a leader waits: raft would drop the question and not say so.
func (m *member) startRound() {
	if m.round != nil || len(m.reads) == 0 || m.lead == raft.None || m.newAlone() {
		return
	}
	m.ids++
	m.round = &round{id: m.ids, since: m.now, reads: m.reads}
	m.reads = nil
	m.raw.ReadIndex(binary.LittleEndian.AppendUint64(nil, m.round.id))
}

// endRound gives up a round without an answer. Its reads join the next one. A
// late answer has the wrong number then.
func (m *member) endRound() {
	m.reads = append(m.round.reads, m.reads...)
	m.round = nil
}

// confirm is the answer to a round: the leader still led after the reads of the
// round came, and everything up to index was committed then.
func (m *member) confirm(id, index uint64) {
	if m.round == nil || m.round.id != id {
		return
	}
	for _, r := range m.round.reads {
		r.index = index
	}
	m.checked = append(m.checked, m.round.reads...)
	m.round = nil
	m.answerReads()
}

func (m *member) answerReads() {
	for len(m.checked) > 0 && (m.checked[0].over || m.checked[0].index <= m.applied) {
		if r := m.checked[0]; !r.over {
			r.answer(result{view: m.tree.View(m.applied)})
		}
		m.checked = m.checked[1:]
	}
}

// apply does committed entries. Raft gives an entry only when it is durable on
// this member too.
func (m *member) apply(ents []*pb.Entry) {
	for _, e := range ents {
		if m.err != nil {
			return
		}
		if e.GetTerm() > m.appliedTerm {
			m.again(e.GetTerm())
		}
		switch e.GetType() {
		case pb.EntryNormal:
			if len(e.GetData()) > 0 { // a new leader appends an empty entry
				m.write(e)
			}
		case pb.EntryConfChange:
			m.changeMembers(e)
		default:
			m.fail(fmt.Errorf("store: entry %d has the type %v", e.GetIndex(), e.GetType()))
		}
		m.applied, m.appliedTerm = e.GetIndex(), e.GetTerm()
		if m.tree.Full() {
			m.freeze()
		}
	}
	m.answerReads()
}

func (m *member) write(e *pb.Entry) {
	c, err := decode(e.GetData())
	if err != nil {
		m.fail(fmt.Errorf("entry %d: %w", e.GetIndex(), err))
		return
	}
	res := result{ok: true}
	switch c.op {
	case opPut:
		m.tree.Put(c.key, c.value, e.GetIndex())
	case opDelete:
		m.tree.Delete(c.key, e.GetIndex())
	case opCAS:
		// A key that is not there counts as an empty value.
		now, _, err := m.tree.Get(c.key)
		if err != nil {
			m.fail(err)
			return
		}
		res.value = now
		if res.ok = string(now) == string(c.old); res.ok {
			m.tree.Put(c.key, c.value, e.GetIndex())
			res.value = c.value
		}
	}
	m.notify(c.id, res)
}

func (m *member) notify(id uint64, res result) {
	if r := m.byID[id]; r != nil && !r.over {
		r.answer(res)
	}
	delete(m.byID, id)
}

// changeMembers does a change of the members, if it is a legal one. All members
// decide the same.
//
// An id is used one time. A new process with the id of a removed member would
// have an empty log, but members that were away still count its vote as that of
// the old one, and could elect a leader that misses confirmed writes.
func (m *member) changeMembers(e *pb.Entry) {
	cc, cx := &pb.ConfChange{}, change{}
	if err := errors.Join(proto.Unmarshal(e.GetData(), cc), json.Unmarshal(cc.GetContext(), &cx)); err != nil {
		m.fail(fmt.Errorf("entry %d: %w", e.GetIndex(), err))
		return
	}
	id := cc.GetNodeId()
	voter, learner := slices.Contains(m.conf.GetVoters(), id), slices.Contains(m.conf.GetLearners(), id)
	legal := false
	switch cc.GetType() {
	case pb.ConfChangeAddNode:
		legal = !voter && !m.removed[id]
	case pb.ConfChangeAddLearnerNode:
		legal = !voter && !learner && !m.removed[id]
	case pb.ConfChangeRemoveNode:
		legal = voter && len(m.conf.GetVoters()) > 1 || learner
	}
	if !legal {
		m.notify(cx.ID, result{err: fmt.Errorf("%w: %v for member %d is not possible", ErrInvalid, cc.GetType(), id)})
		return
	}
	m.conf = m.raw.ApplyConfChange(cc)
	m.changed = true
	switch {
	case cc.GetType() == pb.ConfChangeRemoveNode:
		delete(m.peers, id)
		m.removed[id] = true
	case !learner:
		m.peers[id] = cx.URL
		m.flushSoon = true // the files do not know this member
	}
	m.notify(cx.ID, result{ok: true})
}

// freeze starts a new memory table, and writes down what the old one covers.
func (m *member) freeze() {
	m.tree.Freeze()
	m.frozen = &manifest{
		Index: m.applied, Term: m.appliedTerm,
		Voters: m.conf.GetVoters(), Learners: m.conf.GetLearners(),
		Peers: maps.Clone(m.peers), Removed: slices.Sorted(maps.Keys(m.removed)),
	}
}

// startJobs starts a flush and a merge, if they are due and none runs.
func (m *member) startJobs() {
	if m.flushSoon && m.receiving == 0 && m.tree.CanFreeze() {
		m.flushSoon = false
		m.freeze()
	}
	for m.receiving == 0 && m.now >= m.jobAfter && m.err == nil {
		j := m.tree.NextJob()
		if j == nil {
			return
		}
		m.out.jobs = append(m.out.jobs, j)
	}
}

// jobDone is called when a job has written its files. They count when the log
// has the new list.
func (m *member) jobDone(j *lsm.Job, err error) {
	if !m.tree.Wants(j) || m.receiving > 0 {
		m.tree.Drop(j) // a state from the leader comes or came in between
		return
	}
	if err != nil {
		m.tree.Drop(j)
		m.jobAfter = m.now + retryTicks
		if !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, syscall.EDQUOT) {
			m.fail(err)
		}
		return
	}
	m.ended = append(m.ended, j)
	m.logJob()
}

// logJob gives the log the list of tables after the next job that ended. One
// after the other, because each list starts from the one before.
func (m *member) logJob() {
	if m.logged != nil || len(m.ended) == 0 || m.receiving > 0 {
		return
	}
	j := m.ended[0]
	m.ended, m.logged = m.ended[1:], j
	man := *m.man // a merge changes only the files
	if j.Flush() {
		man = *m.frozen
	}
	man.Tables = m.tree.After(j)
	m.log(&save{Save: wal.Save{State: m.hard, Mark: man.mark(false)}, sync: true, job: j, man: &man})
}

// successors returns the other voters that answered lately, the one with the
// longest log first.
func (m *member) successors() []uint64 {
	match := map[uint64]uint64{}
	m.raw.WithProgress(func(id uint64, t raft.ProgressType, pr tracker.Progress) {
		if id != m.id && t == raft.ProgressTypePeer && pr.RecentActive {
			match[id] = pr.Match
		}
	})
	return slices.SortedFunc(maps.Keys(match), func(a, b uint64) int {
		if match[a] != match[b] {
			return int(int64(match[b] - match[a]))
		}
		return int(int64(a - b))
	})
}

// caughtUp is true if this member leads and the log of member id has almost
// everything.
func (m *member) caughtUp(id uint64) bool {
	match, last := uint64(0), uint64(math.MaxUint64)
	if m.leads {
		last, _ = m.storage.LastIndex()
		m.raw.WithProgress(func(x uint64, _ raft.ProgressType, pr tracker.Progress) {
			if x == id {
				match = pr.Match
			}
		})
	}
	return match > 0 && match+m.cfg.MaxLag >= last
}

// nextID returns an id that no member had before.
func (m *member) nextID() (id uint64) {
	for x := range m.removed {
		id = max(id, x)
	}
	return max(id, slices.Max(slices.Concat([]uint64{0}, m.conf.GetVoters(), m.conf.GetLearners()))) + 1
}

// Member is one entry of Status.Members.
type Member struct {
	ID      uint64 `json:"id"`
	PeerURL string `json:"peer_url"`
	Learner bool   `json:"learner,omitempty"`
}

// Status is the body of GET /status.
type Status struct {
	ID          uint64   `json:"id"`
	Leader      uint64   `json:"leader"`
	Term        uint64   `json:"term"`
	Commit      uint64   `json:"commit"`
	Applied     uint64   `json:"applied"`
	Members     []Member `json:"members"`
	Removed     bool     `json:"removed,omitempty"`
	Partitioned []uint64 `json:"partitioned,omitempty"`
}

func (m *member) status() Status {
	st := Status{ID: m.id, Leader: m.lead, Term: m.hard.GetTerm(), Commit: max(m.hard.GetCommit(), m.applied), Applied: m.applied, Removed: m.removed[m.id]}
	for _, id := range m.conf.GetVoters() {
		st.Members = append(st.Members, Member{ID: id, PeerURL: m.peers[id]})
	}
	for _, id := range m.conf.GetLearners() {
		st.Members = append(st.Members, Member{ID: id, PeerURL: m.peers[id], Learner: true})
	}
	slices.SortFunc(st.Members, func(a, b Member) int { return int(int64(a.ID - b.ID)) })
	return st
}
