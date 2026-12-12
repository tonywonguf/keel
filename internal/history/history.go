// Package history records client operations on keel-kv and checks them for
// linearizability with porcupine. The model is a register per key with get,
// put and compare-and-swap. A missing key reads as "".
package history

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// Input is one client request.
type Input struct {
	Op       string `json:"op"` // "get", "put", "cas"
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"` // put value or cas new value
	Old      string `json:"old,omitempty"`   // cas old value
	ClientID int    `json:"client"`
}

// Output is the answer to one request.
type Output struct {
	Value   string `json:"value,omitempty"` // get: value ("" if missing); cas: value after
	OK      bool   `json:"ok,omitempty"`    // cas: swapped
	Unknown bool   `json:"unknown,omitempty"`
}

// Model is the porcupine model of the store.
var Model = porcupine.Model{
	Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range h {
			k := op.Input.(Input).Key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		return Step(state.(string), input.(Input), output.(Output))
	},
	DescribeOperation: func(input, output any) string {
		in, out := input.(Input), output.(Output)
		switch in.Op {
		case "get":
			return fmt.Sprintf("get(%s) -> %q", in.Key, out.Value)
		case "put":
			return fmt.Sprintf("put(%s, %q) unknown=%v", in.Key, in.Value, out.Unknown)
		default:
			return fmt.Sprintf("cas(%s, %q, %q) -> %v %q unknown=%v", in.Key, in.Old, in.Value, out.OK, out.Value, out.Unknown)
		}
	},
}

// Step applies one operation to the register value s. It returns whether the
// output is legal in state s and the next state.
func Step(s string, in Input, out Output) (bool, string) {
	switch in.Op {
	case "get":
		return out.Value == s, s
	case "put":
		return true, in.Value
	case "cas":
		if out.Unknown {
			if s == in.Old {
				return true, in.Value
			}
			return true, s
		}
		if out.OK {
			return s == in.Old, in.Value
		}
		return s != in.Old && out.Value == s, s
	}
	return false, s
}

// Op is one recorded operation. Times are nanoseconds since the recorder
// started. Return is 0 for an operation with an unknown outcome.
type Op struct {
	In     Input  `json:"in"`
	Out    Output `json:"out"`
	Call   int64  `json:"call"`
	Return int64  `json:"ret"`
}

// Recorder collects operations from many goroutines.
type Recorder struct {
	start time.Time
	mu    sync.Mutex
	ops   []Op
}

// NewRecorder starts a recorder; its clock starts now.
func NewRecorder() *Recorder { return NewRecorderAt(time.Now()) }

// NewRecorderAt starts a recorder whose clock counts from start, so several
// recorders and other event logs can share one clock.
func NewRecorderAt(start time.Time) *Recorder { return &Recorder{start: start} }

// Now is the recorder clock in nanoseconds.
func (r *Recorder) Now() int64 { return int64(time.Since(r.start)) }

// Ok records an operation with a known result.
func (r *Recorder) Ok(in Input, out Output, call, ret int64) {
	r.add(Op{In: in, Out: out, Call: call, Return: ret})
}

// Unknown records a write whose outcome is unknown: it may take effect at any
// time after its call.
func (r *Recorder) Unknown(in Input, call int64) {
	r.add(Op{In: in, Out: Output{Unknown: true}, Call: call})
}

func (r *Recorder) add(op Op) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

// Ops returns a copy of the recorded operations.
func (r *Recorder) Ops() []Op {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Op(nil), r.ops...)
}

// Counts are the numbers of operations by kind.
type Counts struct {
	Total   int            `json:"total"`
	OK      map[string]int `json:"ok"`
	Unknown map[string]int `json:"unknown"`
}

// Count counts ops by operation and outcome.
func Count(ops []Op) Counts {
	c := Counts{Total: len(ops), OK: map[string]int{}, Unknown: map[string]int{}}
	for _, op := range ops {
		if op.Out.Unknown {
			c.Unknown[op.In.Op]++
		} else {
			c.OK[op.In.Op]++
		}
	}
	return c
}

// Porcupine converts ops to porcupine operations. An unknown operation gets
// a return time after every other event, so it may linearize anywhere after
// its call.
func Porcupine(ops []Op) []porcupine.Operation {
	var end int64
	for _, op := range ops {
		end = max(end, op.Call, op.Return)
	}
	end++
	out := make([]porcupine.Operation, len(ops))
	for i, op := range ops {
		ret := op.Return
		if op.Out.Unknown {
			ret = end
		}
		out[i] = porcupine.Operation{ClientId: op.In.ClientID, Input: op.In, Output: op.Out, Call: op.Call, Return: ret}
	}
	return out
}

// Check runs porcupine on ops with a time limit (0 means no limit).
func Check(ops []Op, timeout time.Duration) (porcupine.CheckResult, porcupine.LinearizationInfo) {
	return porcupine.CheckOperationsVerbose(Model, Porcupine(ops), timeout)
}

// WriteJSON writes ops as JSON lines.
func WriteJSON(w io.Writer, ops []Op) error {
	enc := json.NewEncoder(w)
	for _, op := range ops {
		if err := enc.Encode(op); err != nil {
			return err
		}
	}
	return nil
}

// ReadJSON reads ops written by WriteJSON.
func ReadJSON(r io.Reader) ([]Op, error) {
	dec := json.NewDecoder(r)
	var ops []Op
	for {
		var op Op
		err := dec.Decode(&op)
		if err == io.EOF {
			return ops, nil
		}
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
}
