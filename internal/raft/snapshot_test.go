package raft

import (
	"errors"
	"math/rand/v2"
	"testing"
)

// newLeaderWithSnapshot returns a leader of a 3-node cluster whose log was
// compacted up to index 5, with a 10-byte snapshot and 4-byte chunks.
func newLeaderWithSnapshot(t *testing.T) *Raft {
	t.Helper()
	r, err := New(Config{
		ID: 1, Peers: peers3, SnapshotChunkSize: 4,
		HardState: HardState{Term: 1, Commit: 6},
		Entries:   ents(1, 1, 1, 1, 1, 1),
		Rand:      rand.New(rand.NewPCG(1, 1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	drain(r) // applies 1..6
	if err := r.Compact(5, []byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	elect(t, r)
	return r
}

func TestCompact(t *testing.T) {
	r := newTestRaft(t, 1, peers3, []uint64{1, 1, 2, 2}, 2)
	if err := r.Compact(2, nil); err == nil {
		t.Fatal("compacting unapplied entries must fail")
	}
	r.log.commitTo(3)
	drain(r)
	if err := r.Compact(3, []byte("s")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Entries(1, 4); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Entries over the snapshot: %v", err)
	}
	if tm, err := r.Term(3); err != nil || tm != 2 {
		t.Fatalf("term at the snapshot index = %d, %v", tm, err)
	}
	if got := logTerms(r); len(got) != 1 || got[0] != 2 {
		t.Fatalf("log after compaction %v, want [2]", got)
	}
	if err := r.Compact(3, nil); !errors.Is(err, ErrCompacted) {
		t.Fatalf("compacting again: %v", err)
	}
	if s := r.LastSnapshot(); s == nil || s.Meta.Index != 3 || s.Meta.Term != 2 || string(s.Data) != "s" {
		t.Fatalf("snapshot %+v", s)
	}
}

func TestLeaderSendsChunkedSnapshot(t *testing.T) {
	r := newLeaderWithSnapshot(t)
	// n2 reports that its log is empty: it needs index 1, which is gone.
	msgs := step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Reject: true, Index: 6, ConflictIndex: 1})
	if r.prs[2].state != ProgressSnapshot {
		t.Fatalf("progress state %v, want snapshot", r.prs[2].state)
	}
	var got []byte
	for i := 0; ; i++ {
		if len(msgs) != 1 || msgs[0].Type != MsgSnap {
			t.Fatalf("chunk %d: expected one MsgSnap, got %v", i, msgs)
		}
		m := msgs[0]
		if m.SnapMeta.Index != 5 || m.Offset != uint64(len(got)) || len(m.Chunk) > 4 {
			t.Fatalf("chunk %d: %v", i, m)
		}
		got = append(got, m.Chunk...)
		if m.Done {
			break
		}
		// Nothing more goes out until the chunk is acknowledged (or the
		// heartbeat resends it).
		if !r.prs[2].isPaused() {
			t.Fatalf("chunk %d: progress not paused while the chunk is in flight", i)
		}
		if extra := step(t, r, Message{From: 2, Type: MsgSnapResp, Term: r.term, Index: 4, Offset: 99}); len(extra) != 0 {
			t.Fatalf("a response for another snapshot sent %v", extra)
		}
		msgs = step(t, r, Message{From: 2, Type: MsgSnapResp, Term: r.term, Index: 5, Offset: uint64(len(got))})
	}
	if string(got) != "0123456789" {
		t.Fatalf("reassembled %q", got)
	}
	// Installation is acknowledged like an append up to the snapshot.
	msgs = step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: 5})
	if r.prs[2].state == ProgressSnapshot || r.prs[2].match != 5 {
		t.Fatalf("progress after install: %+v", r.prs[2])
	}
	if len(msgs) != 1 || msgs[0].Type != MsgApp || msgs[0].Index != 5 {
		t.Fatalf("expected appends to resume after index 5, got %v", msgs)
	}
}

func TestLostSnapshotChunkIsResentOnHeartbeat(t *testing.T) {
	r := newLeaderWithSnapshot(t)
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Reject: true, Index: 6, ConflictIndex: 1})
	// The first chunk is lost; the next heartbeat resends it.
	var resent []Message
	for range r.heartbeatTimeout {
		r.Tick()
		for _, m := range drain(r).Messages {
			if m.To == 2 {
				resent = append(resent, m)
			}
		}
	}
	if len(resent) != 1 || resent[0].Type != MsgSnap || resent[0].Offset != 0 {
		t.Fatalf("expected the first chunk again, got %v", resent)
	}
}

func TestDuplicateChunkAckSendsNothing(t *testing.T) {
	r := newLeaderWithSnapshot(t)
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Reject: true, Index: 6, ConflictIndex: 1})
	ack := Message{From: 2, Type: MsgSnapResp, Term: r.term, Index: 5, Offset: 4}
	if m := step(t, r, ack); len(m) != 1 || m[0].Offset != 4 {
		t.Fatalf("first ack: %v", m)
	}
	if m := step(t, r, ack); len(m) != 0 {
		t.Fatalf("a duplicate ack sent %v", m)
	}
	// A follower that lost its partial snapshot reports less: start over.
	if m := step(t, r, Message{From: 2, Type: MsgSnapResp, Term: r.term, Index: 5, Offset: 0}); len(m) != 1 || m[0].Offset != 0 {
		t.Fatalf("rewind: %v", m)
	}
}

func snapChunk(meta SnapshotMeta, off uint64, data string, done bool) Message {
	return Message{From: 2, Type: MsgSnap, Term: 2, SnapMeta: &meta, Offset: off, Chunk: []byte(data), Done: done}
}

func TestFollowerInstallsChunkedSnapshot(t *testing.T) {
	r := newTestRaft(t, 1, peers3, []uint64{1, 1}, 1)
	meta := SnapshotMeta{Index: 7, Term: 2, Voters: peers3}

	if m := step(t, r, snapChunk(meta, 0, "abc", false)); len(m) != 1 || m[0].Type != MsgSnapResp || m[0].Offset != 3 {
		t.Fatalf("ack of chunk 1: %v", m)
	}
	// A duplicate of the first chunk does not corrupt the buffer.
	if m := step(t, r, snapChunk(meta, 0, "abc", false)); m[0].Offset != 3 {
		t.Fatalf("ack of duplicate: %v", m)
	}
	// A chunk from the future is refused with what we hold.
	if m := step(t, r, snapChunk(meta, 9, "zzz", false)); m[0].Offset != 3 {
		t.Fatalf("ack of out-of-order chunk: %v", m)
	}
	m := step(t, r, snapChunk(meta, 3, "def", true))
	if len(m) != 1 || m[0].Type != MsgAppResp || m[0].Reject || m[0].Index != 7 {
		t.Fatalf("install response: %v", m)
	}
	// The snapshot went out in that same Ready; check the core's state.
	if r.log.snapIndex != 7 || r.log.lastIndex() != 7 || r.log.committed != 7 || r.log.applied != 7 {
		t.Fatalf("log after install: snap %d last %d commit %d applied %d",
			r.log.snapIndex, r.log.lastIndex(), r.log.committed, r.log.applied)
	}
	if s := r.LastSnapshot(); s == nil || string(s.Data) != "abcdef" {
		t.Fatalf("installed snapshot %+v", s)
	}
}

func TestInstalledSnapshotIsInReady(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 1)
	meta := SnapshotMeta{Index: 4, Term: 2, Voters: peers3}
	if err := r.Step(Message{From: 2, To: 1, Type: MsgSnap, Term: 2, SnapMeta: &meta, Chunk: []byte("x"), Done: true}); err != nil {
		t.Fatal(err)
	}
	rd := drain(r)
	if rd.Snapshot == nil || rd.Snapshot.Meta.Index != 4 || string(rd.Snapshot.Data) != "x" {
		t.Fatalf("Ready.Snapshot = %+v", rd.Snapshot)
	}
	if !rd.MustSync() || rd.HardState.Commit != 4 || len(rd.CommittedEntries) != 0 {
		t.Fatalf("Ready = %+v", rd)
	}
	if r.HasReady() {
		t.Fatal("snapshot handed out twice")
	}
}

func TestFollowerKeepsLogWhenSnapshotMatches(t *testing.T) {
	// Figure 13, step 6: the follower already has the snapshot's last
	// entry (index 3, term 1), so it keeps entries 4 and 5.
	r := newTestRaft(t, 1, peers3, []uint64{1, 1, 1, 2, 2}, 2)
	meta := SnapshotMeta{Index: 3, Term: 1, Voters: peers3}
	m := step(t, r, Message{From: 2, Type: MsgSnap, Term: 2, SnapMeta: &meta, Chunk: []byte("s"), Done: true})
	if len(m) != 1 || m[0].Type != MsgAppResp || m[0].Index != 3 {
		t.Fatalf("response %v", m)
	}
	if got := logTerms(r); len(got) != 5 || r.log.committed != 3 {
		t.Fatalf("log %v commit %d, want 5 entries kept and commit 3", got, r.log.committed)
	}
}

func TestStaleSnapshotIsIgnored(t *testing.T) {
	r := newTestRaft(t, 1, peers3, []uint64{1, 1, 1}, 1)
	r.log.commitTo(3)
	drain(r)
	meta := SnapshotMeta{Index: 2, Term: 1}
	m := step(t, r, Message{From: 2, Type: MsgSnap, Term: 1, SnapMeta: &meta, Done: true})
	if len(m) != 1 || m[0].Type != MsgAppResp || m[0].Index != 3 {
		t.Fatalf("response %v, want an append ack at our commit index 3", m)
	}
	if r.log.snapIndex != 0 || r.log.lastIndex() != 3 {
		t.Fatal("a snapshot below the commit index changed the log")
	}
}

func TestRestartFromSnapshotAndEntries(t *testing.T) {
	snap := &Snapshot{Meta: SnapshotMeta{Index: 10, Term: 3, Voters: peers3}, Data: []byte("state")}
	r, err := New(Config{
		ID: 1, Peers: peers3,
		HardState: HardState{Term: 4, Commit: 11},
		Snapshot:  snap,
		Entries:   []Entry{{Index: 11, Term: 4}, {Index: 12, Term: 4}},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := r.Status()
	if s.FirstIndex != 11 || s.LastIndex != 12 || s.Commit != 11 || s.Applied != 10 {
		t.Fatalf("status %+v", s)
	}
	rd := drain(r)
	if len(rd.CommittedEntries) != 1 || rd.CommittedEntries[0].Index != 11 {
		t.Fatalf("after restart only entry 11 should be applied, got %v", rd.CommittedEntries)
	}
	if _, err := New(Config{ID: 1, Peers: peers3, HardState: HardState{Term: 4}, Snapshot: snap,
		Entries: []Entry{{Index: 12, Term: 4}}}); err == nil {
		t.Fatal("entries that do not follow the snapshot must be rejected")
	}
}
