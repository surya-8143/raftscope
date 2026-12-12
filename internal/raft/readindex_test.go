package raft

import (
	"errors"
	"slices"
	"testing"
)

func stepRd(t *testing.T, r *Raft, m Message) Ready {
	t.Helper()
	m.To = r.id
	if err := r.Step(m); err != nil {
		t.Fatal(err)
	}
	return drain(r)
}

// newReadLeader returns the leader of a cluster of the given peers that
// has committed the no-op of its term (acknowledged by node 2).
func newReadLeader(t *testing.T, peers []NodeID) *Raft {
	t.Helper()
	r := newTestRaft(t, 1, peers, []uint64{1, 1}, 1)
	elect(t, r)
	for _, id := range peers[1 : len(peers)/2+1] {
		stepRd(t, r, Message{From: id, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
	}
	if !r.committedInTerm() {
		t.Fatal("the no-op did not commit")
	}
	return r
}

func readIndex(t *testing.T, r *Raft, ctxs ...uint64) Ready {
	t.Helper()
	for _, c := range ctxs {
		if err := r.ReadIndex(c); err != nil {
			t.Fatal(err)
		}
	}
	return drain(r)
}

// heartbeatSeq checks rd holds exactly one MsgApp to each follower, all
// stamped with the same ReadSeq, and returns it.
func heartbeatSeq(t *testing.T, r *Raft, rd Ready) uint64 {
	t.Helper()
	var seq uint64
	var to []NodeID
	for _, m := range rd.Messages {
		if m.Type != MsgApp {
			t.Fatalf("unexpected %v", m)
		}
		if seq != 0 && m.ReadSeq != seq {
			t.Fatalf("heartbeats carry different read seqs: %v", rd.Messages)
		}
		seq = m.ReadSeq
		to = append(to, m.To)
	}
	slices.Sort(to)
	if want := slices.DeleteFunc(slices.Clone(r.voters), func(id NodeID) bool { return id == r.id }); !slices.Equal(to, want) {
		t.Fatalf("heartbeats went to %v, want one to each of %v", to, want)
	}
	return seq
}

func TestReadIndexSingleNode(t *testing.T) {
	r := newTestRaft(t, 1, []NodeID{1}, nil, 0)
	for r.state != StateLeader {
		r.Tick()
	}
	drain(r)
	rd := readIndex(t, r, 7)
	if len(rd.ReadStates) != 1 || rd.ReadStates[0] != (ReadState{Index: r.log.committed, RequestCtx: 7}) {
		t.Fatalf("ReadStates %v", rd.ReadStates)
	}
	if len(rd.Messages) != 0 {
		t.Fatalf("a single node sent %v", rd.Messages)
	}
}

func TestReadIndexRequiresLeader(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 1)
	if err := r.ReadIndex(1); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex on a follower: %v", err)
	}
}

func TestReadIndexConfirmsLeadership(t *testing.T) {
	r := newReadLeader(t, peers3)
	commit := r.log.committed
	rd := readIndex(t, r, 1, 2) // two reads, one heartbeat round
	if len(rd.ReadStates) != 0 {
		t.Fatalf("released %v before a majority answered", rd.ReadStates)
	}
	seq := heartbeatSeq(t, r, rd)

	// The commit index moves on before the confirmation arrives; the reads
	// keep the index they were issued at.
	idx, _, err := r.Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	drain(r)
	stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: idx})
	if r.log.committed != idx {
		t.Fatalf("commit %d, want %d", r.log.committed, idx)
	}

	rd = stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: idx, ReadSeq: seq})
	want := []ReadState{{Index: commit, RequestCtx: 1}, {Index: commit, RequestCtx: 2}}
	if !slices.Equal(rd.ReadStates, want) {
		t.Fatalf("ReadStates %v, want %v", rd.ReadStates, want)
	}
	if rd = drain(r); len(rd.ReadStates) != 0 {
		t.Fatal("a read was answered twice")
	}
}

func TestReadIndexWaitsForCommitInTerm(t *testing.T) {
	r := newTestRaft(t, 1, peers3, []uint64{1, 1}, 1)
	elect(t, r)
	if r.committedInTerm() {
		t.Fatal("setup: the no-op is already committed")
	}
	rd := readIndex(t, r, 5)
	if len(rd.ReadStates) != 0 || len(rd.Messages) != 0 {
		t.Fatalf("a leader without a commit in its term served or confirmed a read: %+v", rd)
	}
	// The no-op commits; only now does the read start its heartbeat round.
	rd = stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
	var seq uint64
	for _, m := range rd.Messages {
		if m.Type == MsgApp && m.To == 3 {
			seq = m.ReadSeq
		}
	}
	if seq == 0 || len(rd.ReadStates) != 0 {
		t.Fatalf("after the commit: %+v", rd)
	}
	rd = stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex(), ReadSeq: seq})
	if len(rd.ReadStates) != 1 || rd.ReadStates[0] != (ReadState{Index: r.log.lastIndex(), RequestCtx: 5}) {
		t.Fatalf("ReadStates %v", rd.ReadStates)
	}
}

func TestReadIndexIgnoresOlderRounds(t *testing.T) {
	r := newReadLeader(t, peers3)
	seq1 := heartbeatSeq(t, r, readIndex(t, r, 1))
	if rd := stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex(), ReadSeq: seq1}); len(rd.ReadStates) != 1 {
		t.Fatalf("first read: %v", rd.ReadStates)
	}
	seq2 := heartbeatSeq(t, r, readIndex(t, r, 2))
	if seq2 <= seq1 {
		t.Fatalf("read seq did not grow: %d then %d", seq1, seq2)
	}
	// Node 3 answers only the old round: that proves nothing about read 2.
	if rd := stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex(), ReadSeq: seq1}); len(rd.ReadStates) != 0 {
		t.Fatalf("released on an answer to an older round: %v", rd.ReadStates)
	}
	// A rejection in the leader's term still acknowledges its leadership.
	rd := stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Reject: true, Index: r.log.lastIndex(), ReadSeq: seq2})
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].RequestCtx != 2 {
		t.Fatalf("second read: %v", rd.ReadStates)
	}
}

func TestReadIndexNeedsMajority(t *testing.T) {
	r := newReadLeader(t, peers5)
	seq := heartbeatSeq(t, r, readIndex(t, r, 9))
	if rd := stepRd(t, r, Message{From: 4, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex(), ReadSeq: seq}); len(rd.ReadStates) != 0 {
		t.Fatal("two of five is not a majority")
	}
	if rd := stepRd(t, r, Message{From: 5, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex(), ReadSeq: seq}); len(rd.ReadStates) != 1 {
		t.Fatal("three of five is a majority")
	}
}

func TestReadIndexDroppedOnStepDown(t *testing.T) {
	r := newReadLeader(t, peers3)
	seq := heartbeatSeq(t, r, readIndex(t, r, 1))
	stepRd(t, r, Message{From: 2, Type: MsgApp, Term: r.term + 1, Index: r.log.lastIndex(), LogTerm: r.term})
	if r.state != StateFollower {
		t.Fatal("setup: did not step down")
	}
	if len(r.readQueue) != 0 {
		t.Fatalf("pending reads kept after stepping down: %v", r.readQueue)
	}
	// An answer from the old term is ignored, and nothing is released.
	if rd := stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term - 1, Index: 1, ReadSeq: seq}); len(rd.ReadStates) != 0 {
		t.Fatalf("released %v after stepping down", rd.ReadStates)
	}
	if err := r.ReadIndex(2); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex after stepping down: %v", err)
	}
}
