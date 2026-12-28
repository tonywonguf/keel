package store

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// planted lists faults that a real store could have. The simulation must find
// each one. If it does not, then a pass of the simulation says nothing about
// that kind of fault.
var planted = []struct {
	name string
	file string
	edit []string // old, new, old, new, ...
}{
	{"the log is not synced", "../wal/wal.go", []string{
		"if err := l.file.Sync(); err != nil {", "if err := error(nil); err != nil {"}},
	{"acks go out before the sync", "member.go", []string{
		"	m.log(s)\n}\n\nfunc (m *member) log(", "	m.deliver(s.then)\n	s.then = nil\n	m.log(s)\n}\n\nfunc (m *member) log("}},
	{"a vote is not durable", "member.go", []string{
		"sync: rd.MustSync, then", "sync: len(rd.Entries) > 0, then"}},
	{"an id is used a second time", "member.go", []string{
		"legal = !voter && !learner && !m.removed[id]", "legal = !voter && !learner"}},
	{"a state from the leader keeps the old entries", "command.go", []string{
		"Received: received,", "Received: false,"}},
	{"reads do not ask if the leader still leads", "member.go", []string{
		"m.raw.ReadIndex(binary.LittleEndian.AppendUint64(nil, m.round.id))", "m.confirm(m.round.id, m.applied)"}},
	{"the leader of a group of one reads too early", "member.go", []string{
		"return m.leads && len(m.conf.GetVoters()) == 1", "return false && len(m.conf.GetVoters()) == 1"}},
	{"a read joins a check that runs already", "member.go", []string{
		"	m.checked = append(m.checked, m.round.reads...)\n", "	m.checked = append(append(m.checked, m.round.reads...), m.reads...)\n	m.reads = nil\n"}},
	{"a read does not wait until its index is applied", "member.go", []string{
		"m.checked[0].index <= m.applied", "true"}},
	{"a write in raft is reported as refused", "member.go", []string{
		"m.sent = m.expire(m.sent, ErrTimeout)", "m.sent = m.expire(m.sent, ErrDropped)"}},
	{"a late write is taken in another term", "member.go", []string{
		"st.GetTerm() == msg.GetLogTerm()", "true"}},
	{"a write that is in files from the leader is sent again", "member.go", []string{
		"		m.sent = nil\n		clear(m.byID)\n", "",
		"		for _, r := range m.sent { // nobody", "		for _, r := range m.sent[:0] { // nobody"}},
	{"the mark has the applied index, not the flushed one", "member.go", []string{
		"		man = *m.frozen\n", "		man = *m.frozen\n		man.Index, man.Term = m.applied, m.appliedTerm\n"}},
	{"a merge ends after a state from the leader", "member.go", []string{
		"	if !m.tree.Wants(j) || m.receiving > 0 {", "	if false {"}},
	{"old tables go before the log has the new list", "member.go", []string{
		"	m.log(&save{Save: wal.Save{State: m.hard, Mark", "	m.tree.Install(j)\n	m.log(&save{Save: wal.Save{State: m.hard, Mark",
		"		m.tree.Install(s.job)\n", ""}},
	{"two jobs start from the same list", "member.go", []string{
		"	if m.logged != nil || len", "	if len"}},
	{"a new member causes no flush", "member.go", []string{
		"		m.flushSoon = true // the files do not know this member\n", ""}},
	{"delete markers go too early", "../lsm/tree.go", []string{
		"func (j *Job) hasOlder(key string) bool {\n", "func (j *Job) hasOlder(key string) bool {\n	if key != \"\" {\n		return false\n	}\n"}},
	{"old tables of level 0 hide new ones", "../lsm/tree.go", []string{
		"return cmp.Compare(b.Num, a.Num)", "return cmp.Compare(a.Num, b.Num)"}},
	{"a merge takes the new tables of level 0 before the old ones", "../lsm/tree.go", []string{
		"levels[0][len(levels[0])-level0Full:]", "levels[0][:level0Full]"}},
	{"a copy turns the age of the tables around", "../lsm/tree.go", []string{
		"x.Num = last - uint64(i)", "x.Num = last - uint64(len(tables)-1-i)"}},
	{"tables are not synced", "../lsm/table.go", []string{
		"w.f.Sync(), w.f.Close()", "w.f.Close()"}},
	{"names of tables are not synced", "../lsm/tree.go", []string{
		"		err = j.t.fs.SyncDir()\n", ""}},
}

func TestSimulationFindsPlantedFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the tests once for each fault")
	}
	seed := regexp.MustCompile(`seed (\d+), event \d+: .*`)
	for _, p := range planted {
		t.Run(strings.ReplaceAll(p.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path, err := filepath.Abs(p.file)
			if err != nil {
				t.Fatal(err)
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			s := string(src)
			for i := 0; i < len(p.edit); i += 2 {
				if strings.Count(s, p.edit[i]) != 1 {
					t.Fatalf("%s does not have this text one time: %q", p.file, p.edit[i])
				}
				s = strings.Replace(s, p.edit[i], p.edit[i+1], 1)
			}
			changed := filepath.Join(dir, "changed.go")
			overlay, _ := json.Marshal(map[string]any{"Replace": map[string]string{path: changed}})
			for name, b := range map[string][]byte{changed: []byte(s), filepath.Join(dir, "overlay.json"): overlay} {
				if err := os.WriteFile(name, b, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			bin := filepath.Join(dir, "sim.test")
			if out, err := exec.Command("go", "test", "-c", "-vet=off", "-overlay", filepath.Join(dir, "overlay.json"), "-o", bin, ".").CombinedOutput(); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			out, err := exec.Command(bin, "-test.run", "TestSimulation$", "-sim.seeds", "5000", "-test.timeout", "9m").CombinedOutput()
			if err == nil {
				t.Fatal("the simulation did not see it in 5000 runs")
			}
			t.Logf("%.200s", seed.FindString(string(out)))
			if !seed.Match(out) {
				t.Errorf("no seed: %.1000s", out)
			}
		})
	}
}
