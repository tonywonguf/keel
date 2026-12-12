package history

import (
	"bytes"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func op(c int, call, ret int64, in Input, out Output) porcupine.Operation {
	in.ClientID = c
	return porcupine.Operation{ClientId: c, Input: in, Call: call, Output: out, Return: ret}
}

func TestModel(t *testing.T) {
	good := []porcupine.Operation{
		op(0, 0, 10, Input{Op: "put", Key: "x", Value: "1"}, Output{}),
		op(1, 20, 30, Input{Op: "cas", Key: "x", Old: "1", Value: "2"}, Output{OK: true, Value: "2"}),
		op(0, 40, 50, Input{Op: "get", Key: "x"}, Output{Value: "2"}),
		op(1, 60, 70, Input{Op: "cas", Key: "x", Old: "1", Value: "3"}, Output{OK: false, Value: "2"}),
		op(2, 0, 5, Input{Op: "get", Key: "y"}, Output{Value: ""}),
	}
	if !porcupine.CheckOperations(Model, good) {
		t.Fatal("good history rejected")
	}
	stale := []porcupine.Operation{
		op(0, 0, 10, Input{Op: "put", Key: "x", Value: "1"}, Output{}),
		op(0, 20, 30, Input{Op: "put", Key: "x", Value: "2"}, Output{}),
		op(1, 40, 50, Input{Op: "get", Key: "x"}, Output{Value: "1"}),
	}
	if porcupine.CheckOperations(Model, stale) {
		t.Fatal("stale read accepted")
	}
	badCAS := []porcupine.Operation{
		op(0, 0, 10, Input{Op: "put", Key: "x", Value: "1"}, Output{}),
		op(1, 20, 30, Input{Op: "cas", Key: "x", Old: "9", Value: "2"}, Output{OK: true, Value: "2"}),
	}
	if porcupine.CheckOperations(Model, badCAS) {
		t.Fatal("impossible cas accepted")
	}
	unknown := []porcupine.Operation{
		op(0, 0, 100, Input{Op: "put", Key: "x", Value: "1"}, Output{Unknown: true}),
		op(1, 20, 30, Input{Op: "get", Key: "x"}, Output{Value: ""}),
		op(1, 40, 50, Input{Op: "get", Key: "x"}, Output{Value: "1"}),
	}
	if !porcupine.CheckOperations(Model, unknown) {
		t.Fatal("unknown write history rejected")
	}
}

func TestStep(t *testing.T) {
	cases := []struct {
		name  string
		s     string
		in    Input
		out   Output
		ok    bool
		after string
	}{
		{"get match", "a", Input{Op: "get"}, Output{Value: "a"}, true, "a"},
		{"get mismatch", "a", Input{Op: "get"}, Output{Value: "b"}, false, "a"},
		{"put", "a", Input{Op: "put", Value: "b"}, Output{}, true, "b"},
		{"cas ok legal", "a", Input{Op: "cas", Old: "a", Value: "b"}, Output{OK: true, Value: "b"}, true, "b"},
		{"cas ok illegal", "x", Input{Op: "cas", Old: "a", Value: "b"}, Output{OK: true, Value: "b"}, false, "b"},
		{"cas fail legal", "x", Input{Op: "cas", Old: "a", Value: "b"}, Output{Value: "x"}, true, "x"},
		{"cas fail but equal", "a", Input{Op: "cas", Old: "a", Value: "b"}, Output{Value: "a"}, false, "a"},
		{"cas fail wrong value", "x", Input{Op: "cas", Old: "a", Value: "b"}, Output{Value: "y"}, false, "x"},
		{"cas unknown match", "a", Input{Op: "cas", Old: "a", Value: "b"}, Output{Unknown: true}, true, "b"},
		{"cas unknown no match", "x", Input{Op: "cas", Old: "a", Value: "b"}, Output{Unknown: true}, true, "x"},
		{"bad op", "a", Input{Op: "del"}, Output{}, false, "a"},
	}
	for _, c := range cases {
		ok, after := Step(c.s, c.in, c.out)
		if ok != c.ok || after != c.after {
			t.Errorf("%s: got (%v, %q), want (%v, %q)", c.name, ok, after, c.ok, c.after)
		}
	}
}

func TestDescribe(t *testing.T) {
	for _, c := range []struct {
		in   Input
		out  Output
		want string
	}{
		{Input{Op: "get", Key: "k"}, Output{Value: "v"}, `get(k) -> "v"`},
		{Input{Op: "put", Key: "k", Value: "v"}, Output{Unknown: true}, `put(k, "v") unknown=true`},
		{Input{Op: "cas", Key: "k", Old: "a", Value: "b"}, Output{OK: true, Value: "b"}, `cas(k, "a", "b") -> true "b" unknown=false`},
	} {
		if got := Model.DescribeOperation(c.in, c.out); got != c.want {
			t.Errorf("got %q, want %q", got, c.want)
		}
	}
}

func TestPartitionByKey(t *testing.T) {
	h := []porcupine.Operation{
		op(0, 0, 1, Input{Op: "put", Key: "b"}, Output{}),
		op(0, 2, 3, Input{Op: "put", Key: "a"}, Output{}),
		op(0, 4, 5, Input{Op: "get", Key: "b"}, Output{}),
	}
	parts := Model.Partition(h)
	if len(parts) != 2 || len(parts[0]) != 1 || len(parts[1]) != 2 {
		t.Fatalf("partition = %v", parts)
	}
	if parts[0][0].Input.(Input).Key != "a" {
		t.Fatalf("partitions not sorted by key: %v", parts)
	}
}

func TestRecorderAndCheck(t *testing.T) {
	r := NewRecorder()
	c1 := r.Now()
	r.Ok(Input{Op: "put", Key: "x", Value: "1"}, Output{}, c1, c1+10)
	r.Unknown(Input{Op: "put", Key: "x", Value: "2", ClientID: 1}, c1+20)
	r.Ok(Input{Op: "get", Key: "x"}, Output{Value: "2"}, c1+30, c1+40)
	ops := r.Ops()
	if len(ops) != 3 {
		t.Fatalf("ops = %d", len(ops))
	}
	cnt := Count(ops)
	if cnt.Total != 3 || cnt.OK["put"] != 1 || cnt.OK["get"] != 1 || cnt.Unknown["put"] != 1 {
		t.Fatalf("count = %+v", cnt)
	}
	po := Porcupine(ops)
	if po[1].Return <= c1+40 {
		t.Fatalf("unknown op return %d not after all events", po[1].Return)
	}
	if po[1].ClientId != 1 || po[0].Return != c1+10 {
		t.Fatalf("conversion wrong: %+v", po)
	}
	if res, _ := Check(ops, time.Second); res != porcupine.Ok {
		t.Fatalf("check = %v", res)
	}
	// A read of a value that was never written is not linearizable.
	r.Ok(Input{Op: "get", Key: "x"}, Output{Value: "9"}, c1+50, c1+60)
	if res, _ := Check(r.Ops(), time.Second); res != porcupine.Illegal {
		t.Fatalf("check of bad history = %v", res)
	}
}

func TestJSONRoundTrip(t *testing.T) {
	ops := []Op{
		{In: Input{Op: "put", Key: "x", Value: "1"}, Call: 1, Return: 2},
		{In: Input{Op: "cas", Key: "x", Old: "1", Value: "2", ClientID: 3}, Out: Output{Unknown: true}, Call: 3},
	}
	var buf bytes.Buffer
	if err := WriteJSON(&buf, ops); err != nil {
		t.Fatal(err)
	}
	got, err := ReadJSON(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1] != ops[1] || got[0] != ops[0] {
		t.Fatalf("round trip = %+v", got)
	}
	if _, err := ReadJSON(bytes.NewBufferString("{bad")); err == nil {
		t.Fatal("bad json accepted")
	}
}
