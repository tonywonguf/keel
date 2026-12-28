package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/tonywonguf/keel/internal/lsm"
	"github.com/tonywonguf/keel/internal/wal"
)

const (
	opPut    byte = 'P'
	opDelete byte = 'D'
	opCAS    byte = 'C'
)

// command is the content of a normal raft entry:
//
//	op (1 byte), request id (8), length of the key, key,
//	for CAS: length of the old value, old value; then the new value
type command struct {
	op         byte
	id         uint64
	key        string
	value, old []byte
}

func (c command) encode() []byte {
	b := make([]byte, 9, 9+len(c.key)+len(c.old)+len(c.value)+10)
	b[0] = c.op
	setID(b, c.id)
	b = append(binary.AppendUvarint(b, uint64(len(c.key))), c.key...)
	if c.op == opCAS {
		b = append(binary.AppendUvarint(b, uint64(len(c.old))), c.old...)
	}
	return append(b, c.value...)
}

// setID changes the request id of an encoded command.
func setID(b []byte, id uint64) { binary.LittleEndian.PutUint64(b[1:], id) }

var errCommand = errors.New("store: wrong command in the log")

// decode does not copy the values.
func decode(b []byte) (command, error) {
	if len(b) < 9 || b[0] != opPut && b[0] != opDelete && b[0] != opCAS {
		return command{}, errCommand
	}
	c := command{op: b[0], id: binary.LittleEndian.Uint64(b[1:])}
	key, b, ok := cut(b[9:])
	if ok && c.op == opCAS {
		c.old, b, ok = cut(b)
	}
	if !ok {
		return command{}, errCommand
	}
	c.key, c.value = string(key), b
	return c, nil
}

// cut returns the first string of b, which has its length in front, and the
// rest.
func cut(b []byte) (s, rest []byte, ok bool) {
	n, k := binary.Uvarint(b)
	if k <= 0 || n > uint64(len(b)-k) {
		return nil, nil, false
	}
	return b[k : k+int(n)], b[k+int(n):], true
}

// change is the context of a membership change.
type change struct {
	ID  uint64 `json:"req,omitempty"` // request id
	URL string `json:"url,omitempty"` // of the new member
}

// manifest is everything that a member knows besides the keys, and the names
// of the files that have the keys. It is the data of a mark in the log.
type manifest struct {
	// Index is the last write that the files have. It is the index at which the
	// memory table was frozen, not the last one that was applied: what came
	// after it is only in the log.
	Index    uint64            `json:"index"`
	Term     uint64            `json:"term"`
	Voters   []uint64          `json:"voters"`
	Learners []uint64          `json:"learners,omitempty"`
	Peers    map[uint64]string `json:"peers"` // URLs
	// Removed has the ids of old members. They are never used again.
	Removed []uint64    `json:"removed,omitempty"`
	Tables  []lsm.Table `json:"tables"`
}

func (m *manifest) encode() []byte {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err) // only numbers and strings
	}
	return b
}

func decodeManifest(b []byte) (*manifest, error) {
	m := &manifest{}
	return m, json.Unmarshal(b, m)
}

// has is true if id was a member at that time.
func (m *manifest) has(id uint64) bool {
	return slices.Contains(m.Voters, id) || slices.Contains(m.Learners, id)
}

func (m *manifest) mark(received bool) *wal.Mark {
	return &wal.Mark{Index: m.Index, Term: m.Term, Received: received, Data: string(m.encode())}
}

func (m *manifest) snapshot() *pb.Snapshot {
	return &pb.Snapshot{Data: m.encode(), Metadata: &pb.SnapshotMetadata{
		Index: new(m.Index), Term: new(m.Term),
		ConfState: &pb.ConfState{Voters: m.Voters, Learners: m.Learners},
	}}
}
