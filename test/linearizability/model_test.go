package linearizability

import (
	"fmt"
	"slices"
	"testing"

	"github.com/anishathalye/porcupine"
)

// The model is a map from keys to values. Linearizability is local (a
// history is linearizable if and only if its restriction to every object
// is), so porcupine checks each key on its own, which keeps the search
// small.

type opKind uint8

const (
	opGet opKind = iota
	opPut
	opDelete
	opCAS
)

type kvInput struct {
	Kind         opKind
	Key          string
	Value        string // Put and CAS: the value written
	Expected     string // CAS: the value expected, unless ExpectAbsent
	ExpectAbsent bool   // CAS: swap only if the key does not exist
}

type kvOutput struct {
	// Unknown marks a write whose client never learned the outcome: it
	// may have taken effect at any moment after its call, or never. Such
	// an operation is given a return time after every other operation, so
	// "never" is the same as "at the very end".
	Unknown bool
	Found   bool   // Get: the key exists; CAS: the key existed before
	Value   string // Get: the value; CAS: the value before
	Swapped bool   // CAS: the value was replaced
	Deleted bool   // Delete: the key existed
}

// kvState is one key's value. An absent key has an empty Value.
type kvState struct {
	Present bool
	Value   string
}

func step(s, in, out any) (bool, any) {
	st, i, o := s.(kvState), in.(kvInput), out.(kvOutput)
	switch i.Kind {
	case opGet:
		return o.Found == st.Present && o.Value == st.Value, st
	case opPut:
		return true, kvState{Present: true, Value: i.Value}
	case opDelete:
		if !o.Unknown && o.Deleted != st.Present {
			return false, st
		}
		return true, kvState{}
	case opCAS:
		match := !st.Present
		if !i.ExpectAbsent {
			match = st.Present && st.Value == i.Expected
		}
		if !o.Unknown && (o.Swapped != match || o.Found != st.Present || o.Value != st.Value) {
			return false, st
		}
		if match {
			return true, kvState{Present: true, Value: i.Value}
		}
		return true, st
	}
	return false, st
}

func partitionByKey(history []porcupine.Operation) [][]porcupine.Operation {
	byKey := map[string][]porcupine.Operation{}
	for _, op := range history {
		k := op.Input.(kvInput).Key
		byKey[k] = append(byKey[k], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([][]porcupine.Operation, 0, len(keys))
	for _, k := range keys {
		out = append(out, byKey[k])
	}
	return out
}

func describeValue(present bool, v string) string {
	if !present {
		return "∅"
	}
	return v
}

func describeOp(in, out any) string {
	i, o := in.(kvInput), out.(kvOutput)
	var s string
	switch i.Kind {
	case opGet:
		return fmt.Sprintf("get(%s) → %s", i.Key, describeValue(o.Found, o.Value))
	case opPut:
		s = fmt.Sprintf("put(%s, %s)", i.Key, i.Value)
	case opDelete:
		s = fmt.Sprintf("delete(%s)", i.Key)
		if !o.Unknown {
			s += fmt.Sprintf(" → %v", o.Deleted)
		}
	case opCAS:
		s = fmt.Sprintf("cas(%s, %s → %s)", i.Key, describeValue(!i.ExpectAbsent, i.Expected), i.Value)
		if !o.Unknown {
			s += fmt.Sprintf(" → %v, was %s", o.Swapped, describeValue(o.Found, o.Value))
		}
	}
	if o.Unknown {
		s += " → ?"
	}
	return s
}

var kvModel = porcupine.Model{
	Partition:         partitionByKey,
	Init:              func() any { return kvState{} },
	Step:              step,
	Equal:             func(a, b any) bool { return a.(kvState) == b.(kvState) },
	DescribeOperation: describeOp,
	DescribeState: func(s any) string {
		st := s.(kvState)
		return describeValue(st.Present, st.Value)
	},
}

// The tests below check the model itself on small hand-written histories,
// so that a passing run means something.

const never = 1 << 40 // return time of an unknown write in these tests

func op(client int, call, ret int64, in kvInput, out kvOutput) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret}
}

func get(k string) kvInput         { return kvInput{Kind: opGet, Key: k} }
func put(k, v string) kvInput      { return kvInput{Kind: opPut, Key: k, Value: v} }
func del(k string) kvInput         { return kvInput{Kind: opDelete, Key: k} }
func cas(k, exp, v string) kvInput { return kvInput{Kind: opCAS, Key: k, Expected: exp, Value: v} }
func casAbsent(k, v string) kvInput {
	return kvInput{Kind: opCAS, Key: k, ExpectAbsent: true, Value: v}
}
func found(v string) kvOutput        { return kvOutput{Found: true, Value: v} }
func absent() kvOutput               { return kvOutput{} }
func done() kvOutput                 { return kvOutput{} }
func unknown() kvOutput              { return kvOutput{Unknown: true} }
func swapped(was string) kvOutput    { return kvOutput{Swapped: true, Found: true, Value: was} }
func notSwapped(was string) kvOutput { return kvOutput{Found: was != "", Value: was} }

func TestModel(t *testing.T) {
	tests := []struct {
		name    string
		history []porcupine.Operation
		ok      bool
	}{
		{"sequential", []porcupine.Operation{
			op(0, 0, 1, get("a"), absent()),
			op(0, 2, 3, casAbsent("a", "1"), kvOutput{Swapped: true}),
			op(0, 4, 5, put("a", "2"), done()),
			op(0, 6, 7, cas("a", "1", "3"), notSwapped("2")),
			op(0, 8, 9, cas("a", "2", "3"), swapped("2")),
			op(0, 10, 11, get("a"), found("3")),
			op(0, 12, 13, del("a"), kvOutput{Deleted: true}),
			op(0, 14, 15, del("a"), kvOutput{Deleted: false}),
			op(0, 16, 17, get("a"), absent()),
		}, true},
		{"stale read", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(0, 20, 30, put("a", "2"), done()),
			op(1, 40, 50, get("a"), found("1")),
		}, false},
		{"lost write", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(1, 20, 30, get("a"), absent()),
		}, false},
		{"concurrent read sees old value", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(0, 20, 30, put("a", "2"), done()),
			op(1, 25, 35, get("a"), found("1")),
		}, true},
		{"concurrent read sees new value", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(0, 20, 30, put("a", "2"), done()),
			op(1, 15, 25, get("a"), found("2")),
		}, true},
		{"reads go back in time", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(0, 20, 60, put("a", "2"), done()),
			op(1, 25, 30, get("a"), found("2")),
			op(2, 35, 40, get("a"), found("1")),
		}, false},
		{"two swaps from the same value", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(1, 20, 30, cas("a", "1", "x"), swapped("1")),
			op(2, 20, 30, cas("a", "1", "y"), swapped("1")),
		}, false},
		{"failed swap must report the current value", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(1, 20, 30, cas("a", "0", "x"), notSwapped("0")),
		}, false},
		{"unknown write seen later", []porcupine.Operation{
			op(0, 0, never, put("a", "1"), unknown()),
			op(1, 20, 30, get("a"), absent()),
			op(1, 40, 50, get("a"), found("1")),
		}, true},
		{"unknown write never seen", []porcupine.Operation{
			op(0, 0, never, put("a", "1"), unknown()),
			op(1, 20, 30, get("a"), absent()),
		}, true},
		{"unknown write seen, then gone", []porcupine.Operation{
			op(0, 0, never, put("a", "1"), unknown()),
			op(1, 20, 30, get("a"), found("1")),
			op(1, 40, 50, get("a"), absent()),
		}, false},
		{"unknown swap applies only if it matches", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(1, 20, never, cas("a", "0", "x"), unknown()),
			op(2, 30, 40, get("a"), found("x")),
		}, false},
		{"unknown delete", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(1, 20, never, del("a"), unknown()),
			op(2, 30, 40, get("a"), found("1")),
			op(2, 50, 60, get("a"), absent()),
		}, true},
		{"keys are independent", []porcupine.Operation{
			op(0, 0, 10, put("a", "1"), done()),
			op(1, 20, 30, put("b", "2"), done()),
			op(2, 40, 50, get("a"), found("1")),
			op(2, 60, 70, get("b"), found("2")),
		}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := porcupine.CheckOperations(kvModel, tc.history); got != tc.ok {
				t.Fatalf("linearizable = %v, want %v", got, tc.ok)
			}
		})
	}
}
