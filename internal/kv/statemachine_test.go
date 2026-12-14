package kv

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

type applier struct {
	t     *testing.T
	sm    *StateMachine
	index uint64
}

func (a *applier) apply(cmd *kvv1.Command) Result {
	a.t.Helper()
	data, err := EncodeCommand(cmd)
	if err != nil {
		a.t.Fatal(err)
	}
	a.index++
	return a.sm.Apply(a.index, data)
}

func sess(client, seq uint64) *kvv1.Session { return &kvv1.Session{ClientId: client, Seq: seq} }

func put(s *kvv1.Session, k, v string) *kvv1.Command {
	return &kvv1.Command{Op: &kvv1.Command_Put{Put: &kvv1.PutRequest{Session: s, Key: k, Value: []byte(v)}}}
}

func del(s *kvv1.Session, k string) *kvv1.Command {
	return &kvv1.Command{Op: &kvv1.Command_Delete{Delete: &kvv1.DeleteRequest{Session: s, Key: k}}}
}

func cas(s *kvv1.Session, k string, expected *string, v string) *kvv1.Command {
	c := &kvv1.CompareAndSwapRequest{Session: s, Key: k, Value: []byte(v)}
	if expected == nil {
		c.ExpectAbsent = true
	} else {
		c.Expected = []byte(*expected)
	}
	return &kvv1.Command{Op: &kvv1.Command_CompareAndSwap{CompareAndSwap: c}}
}

func ptr(s string) *string { return &s }

func (a *applier) get(k string) (string, bool) {
	v, ok := a.sm.Get(k)
	return string(v), ok
}

func TestOperations(t *testing.T) {
	a := &applier{t: t, sm: NewStateMachine(0)}
	a.apply(put(nil, "a", "1"))
	if v, ok := a.get("a"); !ok || v != "1" {
		t.Fatalf("get a = %q, %v", v, ok)
	}
	a.apply(put(nil, "empty", ""))
	if v, ok := a.get("empty"); !ok || v != "" {
		t.Fatal("an empty value must still exist")
	}
	if r := a.apply(del(nil, "a")); !r.Deleted {
		t.Fatal("deleting an existing key")
	}
	if r := a.apply(del(nil, "a")); r.Deleted {
		t.Fatal("deleting a missing key")
	}
	if _, ok := a.get("a"); ok {
		t.Fatal("deleted key still there")
	}

	// CAS on an absent key.
	if r := a.apply(cas(nil, "c", ptr("x"), "1")); r.Swapped || r.Found {
		t.Fatalf("CAS expecting a value on a missing key: %+v", r)
	}
	if r := a.apply(cas(nil, "c", nil, "1")); !r.Swapped || r.Found {
		t.Fatalf("CAS expecting absence on a missing key: %+v", r)
	}
	if r := a.apply(cas(nil, "c", nil, "2")); r.Swapped || !r.Found || string(r.Current) != "1" {
		t.Fatalf("CAS expecting absence on an existing key: %+v", r)
	}
	if r := a.apply(cas(nil, "c", ptr("0"), "2")); r.Swapped || string(r.Current) != "1" {
		t.Fatalf("CAS with the wrong expected value: %+v", r)
	}
	if r := a.apply(cas(nil, "c", ptr("1"), "2")); !r.Swapped || string(r.Current) != "1" {
		t.Fatalf("CAS with the right expected value: %+v", r)
	}
	if v, _ := a.get("c"); v != "2" {
		t.Fatalf("c = %q after CAS", v)
	}
	if r := a.sm.Apply(99, []byte{0xff, 0xff}); !errors.Is(r.Err, ErrBadCommand) {
		t.Fatalf("garbage entry: %+v", r)
	}
}

func TestExactlyOnce(t *testing.T) {
	a := &applier{t: t, sm: NewStateMachine(0)}
	first := a.apply(cas(sess(7, 1), "k", nil, "v1"))
	if !first.Swapped {
		t.Fatal("first CAS should swap")
	}
	// The same request again (a retry after a lost reply): not executed
	// again, and the original answer comes back.
	again := a.apply(cas(sess(7, 1), "k", nil, "v1"))
	if !again.Swapped || again.Index != first.Index {
		t.Fatalf("retry returned %+v, want the original %+v", again, first)
	}
	// Next request of the same client executes.
	if r := a.apply(put(sess(7, 2), "k", "v2")); r.Err != nil {
		t.Fatal(r.Err)
	}
	// A retry of a put after another client changed the key must not
	// overwrite that change.
	a.apply(put(sess(8, 1), "k", "other"))
	a.apply(put(sess(7, 2), "k", "v2"))
	if v, _ := a.get("k"); v != "other" {
		t.Fatalf("k = %q: a duplicate re-executed", v)
	}
	// A request older than the client's latest is refused.
	if r := a.apply(put(sess(7, 1), "k", "old")); !errors.Is(r.Err, ErrSessionExpired) {
		t.Fatalf("stale request: %+v", r)
	}
	// An unknown client must start at seq 1.
	if r := a.apply(put(sess(9, 5), "k", "x")); !errors.Is(r.Err, ErrSessionExpired) {
		t.Fatalf("unknown session at seq 5: %+v", r)
	}
	if v, _ := a.get("k"); v != "other" {
		t.Fatalf("k = %q after refused requests", v)
	}
}

func TestSessionEviction(t *testing.T) {
	a := &applier{t: t, sm: NewStateMachine(3)}
	for c := uint64(1); c <= 3; c++ {
		a.apply(put(sess(c, 1), "k", "v"))
	}
	a.apply(put(sess(1, 2), "k", "v")) // client 1 is now the most recent
	a.apply(put(sess(4, 1), "k", "v")) // evicts client 2, the least recent
	if a.sm.Sessions() != 3 {
		t.Fatalf("%d sessions, want 3", a.sm.Sessions())
	}
	if r := a.apply(put(sess(2, 2), "k", "v")); !errors.Is(r.Err, ErrSessionExpired) {
		t.Fatalf("evicted client: %+v", r)
	}
	if r := a.apply(put(sess(1, 3), "k", "v")); r.Err != nil {
		t.Fatalf("recent client lost its session: %v", r.Err)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	a := &applier{t: t, sm: NewStateMachine(5)}
	for i := range 20 {
		a.apply(put(sess(uint64(i%7+1), uint64(i/7+1)), fmt.Sprintf("key%02d", i%9), fmt.Sprint(i)))
	}
	a.apply(put(nil, "empty", ""))
	a.apply(cas(sess(3, 9), "key01", ptr("nope"), "x")) // expired session result
	a.apply(cas(sess(1, 4), "key01", ptr("19"), "x"))
	a.apply(del(sess(2, 4), "key02"))
	snap := a.sm.Snapshot()

	b := &applier{t: t, sm: NewStateMachine(5), index: a.index}
	if err := b.sm.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b.sm.Snapshot(), snap) {
		t.Fatal("restored state encodes differently")
	}
	if v, ok := b.get("empty"); !ok || v != "" {
		t.Fatal("empty value lost")
	}
	// Both replicas keep behaving the same, dedup included.
	for _, cmd := range []*kvv1.Command{
		cas(sess(1, 4), "key01", ptr("19"), "x"), // duplicate
		put(sess(6, 9), "z", "1"),                // new client, evicts one
		put(sess(5, 3), "z", "2"),
	} {
		ra, rb := a.apply(cmd), b.apply(cmd)
		if fmt.Sprint(ra) != fmt.Sprint(rb) {
			t.Fatalf("replicas diverged: %+v vs %+v", ra, rb)
		}
	}
	if !bytes.Equal(a.sm.Snapshot(), b.sm.Snapshot()) {
		t.Fatal("replicas diverged after the snapshot")
	}

	for _, bad := range [][]byte{nil, []byte("RSKV"), snap[:len(snap)-1], append(bytes.Clone(snap), 0)} {
		if err := NewStateMachine(0).Restore(bad); err == nil {
			t.Fatalf("Restore accepted a damaged snapshot of %d bytes", len(bad))
		}
	}
}

func TestMembersAddressBook(t *testing.T) {
	sm := NewStateMachine(0)
	boot := map[raft.NodeID]string{1: "h:9001", 2: "h:9002", 3: "h:9003"}
	for _, cc := range []raft.ConfChange{
		{Type: raft.ConfBootstrap, Voters: []raft.NodeID{1, 2, 3}, Context: EncodeAddresses(boot)},
		{Type: raft.ConfAddLearner, NodeID: 4, Context: []byte("h:9004")},
		{Type: raft.ConfAddVoter, NodeID: 4},
		{Type: raft.ConfRemoveNode, NodeID: 2},
	} {
		if err := sm.ApplyConfChange(cc); err != nil {
			t.Fatal(err)
		}
	}
	want := map[raft.NodeID]string{1: "h:9001", 3: "h:9003", 4: "h:9004"}
	if got := sm.Members(); !maps.Equal(got, want) {
		t.Fatalf("members %v, want %v", got, want)
	}

	// The address book is part of the snapshot.
	r := NewStateMachine(0)
	if err := r.Restore(sm.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if got := r.Members(); !maps.Equal(got, want) {
		t.Fatalf("members after restore %v, want %v", got, want)
	}

	// A version 1 snapshot (no address book) still restores.
	v2 := NewStateMachine(0).Snapshot()
	v1 := bytes.Clone(v2[:len(v2)-1]) // drop the empty address book
	v1[len(snapMagic)] = 1
	if err := NewStateMachine(0).Restore(v1); err != nil {
		t.Fatalf("version 1 snapshot: %v", err)
	}
	if _, err := DecodeAddresses([]byte{5}); err == nil {
		t.Fatal("decoded a truncated address book")
	}
}

func TestScan(t *testing.T) {
	a := &applier{t: t, sm: NewStateMachine(0)}
	for _, k := range []string{"b/2", "a", "b/1", "c", "b/3", "b"} {
		a.apply(put(nil, k, "v-"+k))
	}
	keys := func(kvs []KV) []string {
		var out []string
		for _, e := range kvs {
			out = append(out, e.Key)
		}
		return out
	}
	kvs, more := a.sm.Scan("", 0)
	if got := keys(kvs); !slices.Equal(got, []string{"a", "b", "b/1", "b/2", "b/3", "c"}) || more {
		t.Fatalf("Scan all = %v, more %v", got, more)
	}
	if string(kvs[2].Value) != "v-b/1" {
		t.Fatalf("value %q", kvs[2].Value)
	}
	if got, more := a.sm.Scan("b/", 0); !slices.Equal(keys(got), []string{"b/1", "b/2", "b/3"}) || more {
		t.Fatalf("Scan b/ = %v, more %v", keys(got), more)
	}
	if got, more := a.sm.Scan("b", 2); !slices.Equal(keys(got), []string{"b", "b/1"}) || !more {
		t.Fatalf("Scan b limit 2 = %v, more %v", keys(got), more)
	}
	if got, more := a.sm.Scan("b/", 3); len(got) != 3 || more {
		t.Fatalf("Scan b/ limit 3 = %v, more %v", keys(got), more)
	}
	if got, _ := a.sm.Scan("zzz", 0); len(got) != 0 {
		t.Fatalf("Scan zzz = %v", keys(got))
	}
}
