package store

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/tonywonguf/keel/internal/lsm"
)

func TestCommandEncoding(t *testing.T) {
	long := strings.Repeat("k", 300) // a length of two bytes
	for _, c := range []command{
		{op: opPut, id: 7, key: "a", value: []byte("v")},
		{op: opPut, id: 1 << 60, key: long, value: []byte(long)},
		{op: opPut, key: "", value: nil},
		{op: opDelete, id: 7, key: "a"},
		{op: opCAS, id: 7, key: "a", old: []byte("old"), value: []byte("new")},
		{op: opCAS, id: 7, key: long, old: nil, value: nil},
	} {
		b := c.encode()
		got, err := decode(b)
		if err != nil || got.op != c.op || got.id != c.id || got.key != c.key || !bytes.Equal(got.old, c.old) || !bytes.Equal(got.value, c.value) {
			t.Errorf("%.40q: %+v, %v, want %+v", b, got, err, c)
		}
		setID(b, 99)
		if got, _ := decode(b); got.id != 99 || got.key != c.key {
			t.Errorf("after setID: %+v", got)
		}
	}
}

func TestWrongCommands(t *testing.T) {
	cas := command{op: opCAS, id: 7, key: "key", old: []byte("old")}.encode()
	for n := range cas {
		if c, err := decode(cas[:n]); err == nil {
			t.Errorf("%d of %d bytes: %+v", n, len(cas), c)
		}
	}
	if _, err := decode(append([]byte{'?'}, cas[1:]...)); err == nil {
		t.Error("an unknown operation")
	}
	// A length that is one too long, or does not fit into an int.
	for _, n := range [][]byte{{4}, {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1}} {
		b := append([]byte{opPut, 0, 0, 0, 0, 0, 0, 0, 0}, n...)
		if c, err := decode(append(b, "key"...)); err == nil {
			t.Errorf("length % x: %+v", n, c)
		}
	}
}

func TestManifestEncoding(t *testing.T) {
	m := &manifest{Index: 9, Term: 3, Voters: []uint64{1, 2}, Learners: []uint64{4}, Removed: []uint64{3},
		Peers: map[uint64]string{1: "a", 2: "b", 4: "d"}, Tables: []lsm.Table{{Num: 5, Level: 1, Size: 77}}}
	got, err := decodeManifest([]byte(m.mark(true).Data))
	if err != nil || !reflect.DeepEqual(got, m) {
		t.Errorf("%+v, %v, want %+v", got, err, m)
	}
	if _, err := decodeManifest([]byte("{")); err == nil {
		t.Error("half a manifest")
	}
	for id, want := range map[uint64]bool{1: true, 2: true, 3: false, 4: true, 5: false} {
		if m.has(id) != want {
			t.Errorf("has(%d) = %v", id, !want)
		}
	}
	s := m.snapshot().GetMetadata()
	if s.GetIndex() != 9 || s.GetTerm() != 3 || len(s.GetConfState().GetVoters()) != 2 || len(s.GetConfState().GetLearners()) != 1 {
		t.Errorf("snapshot %v", s)
	}
}
