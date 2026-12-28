package kv

import (
	"fmt"
)

// command is the payload of a normal raft entry.
type command struct {
	Op    string `json:"op"` // opPut or opCAS
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	Old   string `json:"old,omitempty"`
	New   string `json:"new,omitempty"`
	ReqID uint64 `json:"req"`
}

const (
	opPut = "put"
	opCAS = "cas"
)

// applyResult is what applying a command returns to the waiting request.
type applyResult struct {
	OK    bool   // CAS: swapped. Put: always true.
	Value string // value after the command
	Index uint64
}

// stateMachine is the replicated map. It is not safe for concurrent use; the
// node guards it with its mutex.
type stateMachine struct {
	data map[string]string
}

func newStateMachine() *stateMachine {
	return &stateMachine{data: map[string]string{}}
}

// apply runs one command. A missing key compares equal to "" in CAS.
func (sm *stateMachine) apply(c command) (applyResult, error) {
	switch c.Op {
	case opPut:
		sm.data[c.Key] = c.Value
		return applyResult{OK: true, Value: c.Value}, nil
	case opCAS:
		cur := sm.data[c.Key]
		if cur != c.Old {
			return applyResult{OK: false, Value: cur}, nil
		}
		sm.data[c.Key] = c.New
		return applyResult{OK: true, Value: c.New}, nil
	default:
		return applyResult{}, fmt.Errorf("kv: unknown op %q", c.Op)
	}
}

func (sm *stateMachine) get(key string) (string, bool) {
	v, ok := sm.data[key]
	return v, ok
}

// confContext is the Context of a membership change entry.
type confContext struct {
	PeerURL string `json:"peer_url,omitempty"`
	ReqID   uint64 `json:"req,omitempty"`
}
