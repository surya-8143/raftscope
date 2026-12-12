package raft

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

func msgsOfType(msgs []Message, t MessageType) []Message {
	var out []Message
	for _, m := range msgs {
		if m.Type == t {
			out = append(out, m)
		}
	}
	return out
}

// tickUntil ticks r until cond holds, collecting the messages sent.
func tickUntil(t *testing.T, r *Raft, cond func() bool) []Message {
	t.Helper()
	var msgs []Message
	for i := 0; !cond(); i++ {
		if i > 10*r.electionTimeout {
			t.Fatal("condition never held")
		}
		r.Tick()
		msgs = append(msgs, drain(r).Messages...)
	}
	return msgs
}

// --- PreVote ---

func TestPreVoteKeepsTerm(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 2)
	r.SetPreVote(true)
	msgs := tickUntil(t, r, func() bool { return r.state == StatePreCandidate })
	if r.term != 2 || r.vote != None {
		t.Fatalf("pre-candidate changed term/vote: term %d vote %v", r.term, r.vote)
	}
	pv := msgsOfType(msgs, MsgPreVote)
	if len(pv) != 2 || pv[0].Term != 3 {
		t.Fatalf("pre-votes %v, want two for term 3", pv)
	}
	// A rejected pre-vote round leaves the term alone; the next timeout
	// tries again.
	for _, id := range []NodeID{2, 3} {
		stepRd(t, r, Message{From: id, Type: MsgPreVoteResp, Term: 2, Reject: true})
	}
	if r.state != StateFollower || r.term != 2 {
		t.Fatalf("after rejected pre-votes: %v in term %d", r.state, r.term)
	}
}

func TestPreVoteSuccessStartsElection(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 2)
	r.SetPreVote(true)
	tickUntil(t, r, func() bool { return r.state == StatePreCandidate })
	rd := stepRd(t, r, Message{From: 2, Type: MsgPreVoteResp, Term: 3})
	if r.state != StateCandidate || r.term != 3 || r.vote != 1 {
		t.Fatalf("after a pre-vote majority: %v term %d vote %v", r.state, r.term, r.vote)
	}
	if v := msgsOfType(rd.Messages, MsgVote); len(v) != 2 || v[0].Term != 3 || v[0].Force {
		t.Fatalf("votes %v", v)
	}
}

func TestPreVoteGrantRequiresSilentLeader(t *testing.T) {
	r := newTestRaft(t, 2, peers3, nil, 2)
	// We hear from leader 1...
	stepRd(t, r, Message{From: 1, Type: MsgApp, Term: 2})
	pre := Message{From: 3, Type: MsgPreVote, Term: 3}
	if m := step(t, r, pre); len(m) != 1 || !m[0].Reject {
		t.Fatalf("pre-vote granted although the leader is alive: %v", m)
	}
	// ...then nothing for an election timeout.
	for range r.electionTimeout {
		r.Tick()
	}
	drain(r)
	m := step(t, r, pre)
	if len(m) != 1 || m[0].Reject || m[0].Term != 3 {
		t.Fatalf("pre-vote after the leader went quiet: %v", m)
	}
	if r.term != 2 || r.vote != None {
		t.Fatalf("granting a pre-vote changed term %d / vote %v", r.term, r.vote)
	}
}

// --- CheckQuorum ---

func TestCheckQuorumStepsDown(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	r.SetCheckQuorum(true)
	elect(t, r)
	// One follower answers every heartbeat: with the leader that is a
	// majority of three, so it stays.
	for range 3 * r.electionTimeout {
		r.Tick()
		for _, m := range drain(r).Messages {
			if m.To == 2 && m.Type == MsgApp {
				stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: m.Index})
			}
		}
	}
	if r.state != StateLeader {
		t.Fatal("leader with a responsive majority stepped down")
	}
	// Silence for two election timeouts: it must step down.
	var stepped bool
	for range 2 * r.electionTimeout {
		r.Tick()
		for _, e := range drain(r).Events {
			stepped = stepped || e.Type == EventCheckQuorumStepDown
		}
	}
	if r.state != StateFollower || !stepped {
		t.Fatalf("isolated leader is %v (event %v)", r.state, stepped)
	}
}

func TestCheckQuorumLease(t *testing.T) {
	r := newTestRaft(t, 2, peers3, nil, 2)
	r.SetCheckQuorum(true)
	stepRd(t, r, Message{From: 1, Type: MsgApp, Term: 2})
	// A vote request for a higher term (say from a server that was
	// partitioned) is ignored while the leader is heard from...
	if m := step(t, r, Message{From: 3, Type: MsgVote, Term: 5}); len(m) != 0 || r.term != 2 {
		t.Fatalf("vote in lease: sent %v, term %d", m, r.term)
	}
	// ...unless it comes from a leadership transfer.
	m := step(t, r, Message{From: 3, Type: MsgVote, Term: 5, Force: true})
	if len(m) != 1 || m[0].Reject || r.term != 5 || r.vote != 3 {
		t.Fatalf("forced vote: sent %v, term %d vote %v", m, r.term, r.vote)
	}
}

// --- Leadership transfer ---

func TestTransferToUpToDateFollower(t *testing.T) {
	r := newReadLeader(t, peers3) // node 2 acknowledged everything
	if err := r.TransferLeadership(2); err != nil {
		t.Fatal(err)
	}
	if tn := msgsOfType(drain(r).Messages, MsgTimeoutNow); len(tn) != 1 || tn[0].To != 2 {
		t.Fatalf("expected MsgTimeoutNow to n2, got %v", tn)
	}
	if _, _, err := r.Propose([]byte("x")); !errors.Is(err, ErrTransferring) {
		t.Fatalf("proposal during transfer: %v", err)
	}
	// The target wins and the old leader follows.
	stepRd(t, r, Message{From: 2, Type: MsgVote, Term: r.term + 1, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm(), Force: true})
	if r.state != StateFollower || r.leadTransferee != None {
		t.Fatalf("old leader is %v, transferee %v", r.state, r.leadTransferee)
	}
}

func TestTransferWaitsForCatchUp(t *testing.T) {
	r := newReadLeader(t, peers3) // node 3 has acknowledged nothing
	if err := r.TransferLeadership(3); err != nil {
		t.Fatal(err)
	}
	// n3 still has the leader's first probe outstanding; nothing more goes
	// out until it answers, and certainly no MsgTimeoutNow.
	rd := drain(r)
	if len(msgsOfType(rd.Messages, MsgTimeoutNow)) != 0 {
		t.Fatalf("MsgTimeoutNow sent to a follower that is behind: %v", rd.Messages)
	}
	rd = stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
	if tn := msgsOfType(rd.Messages, MsgTimeoutNow); len(tn) != 1 || tn[0].To != 3 {
		t.Fatalf("expected MsgTimeoutNow once n3 caught up, got %v", rd.Messages)
	}
}

func TestTransferAbortsAfterTimeout(t *testing.T) {
	r := newReadLeader(t, peers3)
	if err := r.TransferLeadership(3); err != nil {
		t.Fatal(err)
	}
	var aborted bool
	for range r.electionTimeout {
		r.Tick()
		for _, e := range drain(r).Events {
			aborted = aborted || e.Type == EventTransferAbort
		}
	}
	if !aborted || r.leadTransferee != None || r.state != StateLeader {
		t.Fatalf("transfer not abandoned: transferee %v, state %v", r.leadTransferee, r.state)
	}
	if _, _, err := r.Propose([]byte("x")); err != nil {
		t.Fatalf("proposals still refused: %v", err)
	}
	if err := r.TransferLeadership(9); err == nil {
		t.Fatal("transfer to a non-member accepted")
	}
}

func TestTimeoutNowSkipsPreVote(t *testing.T) {
	r := newTestRaft(t, 2, peers3, nil, 2)
	r.SetPreVote(true)
	stepRd(t, r, Message{From: 1, Type: MsgApp, Term: 2})
	rd := stepRd(t, r, Message{From: 1, Type: MsgTimeoutNow, Term: 2})
	if r.state != StateCandidate || r.term != 3 {
		t.Fatalf("after MsgTimeoutNow: %v term %d", r.state, r.term)
	}
	if v := msgsOfType(rd.Messages, MsgVote); len(v) != 2 || !v[0].Force {
		t.Fatalf("votes %v, want forced MsgVotes", v)
	}
}

// --- Membership ---

func TestConfChangeEncoding(t *testing.T) {
	for _, cc := range []ConfChange{
		{Type: ConfAddLearner, NodeID: 4, Context: []byte("127.0.0.1:9004")},
		{Type: ConfRemoveNode, NodeID: 2},
		{Type: ConfBootstrap, Voters: []NodeID{1, 2, 3}, Context: []byte("x")},
	} {
		got, err := UnmarshalConfChange(cc.Marshal())
		if err != nil || got.Type != cc.Type || got.NodeID != cc.NodeID || !slices.Equal(got.Voters, cc.Voters) || string(got.Context) != string(cc.Context) {
			t.Fatalf("round trip of %+v: %+v, %v", cc, got, err)
		}
	}
	for _, bad := range [][]byte{nil, {9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, {0, 1, 0, 0, 0, 0, 0, 0, 0, 5}} {
		if _, err := UnmarshalConfChange(bad); err == nil {
			t.Fatalf("decoded garbage %v", bad)
		}
	}
}

func TestAddLearnerThenPromote(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	elect(t, r)
	add := ConfChange{Type: ConfAddLearner, NodeID: 4}
	if _, _, err := r.ProposeConfChange(add); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("conf change before the leader committed in its term: %v", err)
	}
	stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
	idx, _, err := r.ProposeConfChange(add)
	if err != nil {
		t.Fatal(err)
	}
	rd := drain(r)
	if cs := r.Conf(); !slices.Equal(cs.Voters, peers3) || !slices.Equal(cs.Learners, []NodeID{4}) {
		t.Fatalf("conf %+v right after appending AddLearner", cs)
	}
	var toLearner bool
	for _, m := range rd.Messages {
		toLearner = toLearner || m.To == 4
	}
	if !toLearner {
		t.Fatal("the leader does not replicate to the learner")
	}
	if _, _, err := r.ProposeConfChange(ConfChange{Type: ConfAddVoter, NodeID: 4}); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("second change while the first is uncommitted: %v", err)
	}
	// The learner's acknowledgement does not count toward commit...
	stepRd(t, r, Message{From: 4, Type: MsgAppResp, Term: r.term, Index: idx})
	if r.log.committed >= idx {
		t.Fatal("a learner's acknowledgement committed an entry")
	}
	// ...a voter's does.
	stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: idx})
	if r.log.committed != idx {
		t.Fatalf("commit %d, want %d", r.log.committed, idx)
	}
	if _, _, err := r.ProposeConfChange(ConfChange{Type: ConfAddVoter, NodeID: 4}); err != nil {
		t.Fatal(err)
	}
	if r.quorum() != 3 || !slices.Equal(r.voters, []NodeID{1, 2, 3, 4}) {
		t.Fatalf("after promotion: voters %v quorum %d", r.voters, r.quorum())
	}
	for _, bad := range []ConfChange{{Type: ConfAddVoter, NodeID: 7}, {Type: ConfRemoveNode, NodeID: 7}, {Type: ConfAddLearner, NodeID: 2}} {
		stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
		stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
		if _, _, err := r.ProposeConfChange(bad); !errors.Is(err, ErrInvalidConfChange) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
}

func confEntry(index, term uint64, cc ConfChange) Entry {
	return Entry{Index: index, Term: term, Type: EntryConfChange, Data: cc.Marshal()}
}

func TestFollowerConfFollowsItsLog(t *testing.T) {
	r := newTestRaft(t, 2, peers3, []uint64{1}, 1)
	stepRd(t, r, Message{From: 1, Type: MsgApp, Term: 1, Index: 1, LogTerm: 1,
		Entries: []Entry{confEntry(2, 1, ConfChange{Type: ConfAddLearner, NodeID: 4})}})
	if !slices.Equal(r.learners, []NodeID{4}) {
		t.Fatalf("learners %v after an uncommitted AddLearner", r.learners)
	}
	// A new leader replaces that entry: the change is undone.
	stepRd(t, r, Message{From: 3, Type: MsgApp, Term: 2, Index: 1, LogTerm: 1, Entries: []Entry{{Index: 2, Term: 2}}})
	if len(r.learners) != 0 {
		t.Fatalf("learners %v after the change was overwritten", r.learners)
	}
}

func TestRemovedLeaderStepsDownAfterCommit(t *testing.T) {
	r := newReadLeader(t, peers3)
	idx, _, err := r.ProposeConfChange(ConfChange{Type: ConfRemoveNode, NodeID: 1})
	if err != nil {
		t.Fatal(err)
	}
	drain(r)
	if r.state != StateLeader {
		t.Fatal("stepped down before the removal committed")
	}
	// Its own log does not count any more: one of {2, 3} is not enough.
	stepRd(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: idx})
	if r.log.committed >= idx || r.state != StateLeader {
		t.Fatalf("commit %d state %v after one ack of two remaining voters", r.log.committed, r.state)
	}
	stepRd(t, r, Message{From: 3, Type: MsgAppResp, Term: r.term, Index: idx})
	if r.log.committed != idx || r.state != StateFollower {
		t.Fatalf("after the removal committed: commit %d, state %v", r.log.committed, r.state)
	}
	for range 10 * r.electionTimeout {
		r.Tick()
	}
	if r.state != StateFollower {
		t.Fatal("a removed server campaigned")
	}
}

func TestConfSurvivesSnapshotAndRestart(t *testing.T) {
	boot := confEntry(1, 1, ConfChange{Type: ConfBootstrap, Voters: peers3})
	learner := confEntry(3, 2, ConfChange{Type: ConfAddLearner, NodeID: 4})
	log := []Entry{boot, {Index: 2, Term: 2}, learner, {Index: 4, Term: 2, Data: []byte("x")}}
	// No Peers: the bootstrap entry alone defines the cluster.
	r, err := New(Config{ID: 1, HardState: HardState{Term: 2, Commit: 4}, Entries: log, Rand: rand.New(rand.NewPCG(1, 1))})
	if err != nil {
		t.Fatal(err)
	}
	if cs := r.Conf(); !slices.Equal(cs.Voters, peers3) || !slices.Equal(cs.Learners, []NodeID{4}) {
		t.Fatalf("conf from the log: %+v", cs)
	}
	drain(r)
	if err := r.Compact(2, []byte("s")); err != nil {
		t.Fatal(err)
	}
	if m := r.LastSnapshot().Meta; !slices.Equal(m.Voters, peers3) || len(m.Learners) != 0 {
		t.Fatalf("snapshot at 2 records %+v; the learner came at 3", m)
	}
	if err := r.Compact(4, []byte("s")); err != nil {
		t.Fatal(err)
	}
	snap := r.LastSnapshot()
	if !slices.Equal(snap.Meta.Learners, []NodeID{4}) {
		t.Fatalf("snapshot at 4 records %+v", snap.Meta)
	}
	// A server restarting from that snapshot, or installing it, gets the
	// same configuration.
	r2, err := New(Config{ID: 4, HardState: HardState{Term: 2, Commit: 4}, Snapshot: snap})
	if err != nil {
		t.Fatal(err)
	}
	if cs := r2.Conf(); !slices.Equal(cs.Voters, peers3) || !slices.Equal(cs.Learners, []NodeID{4}) || r2.promotable() {
		t.Fatalf("conf after restart from snapshot: %+v", cs)
	}
	r3 := newTestRaft(t, 4, nil, nil, 1)
	meta := snap.Meta
	stepRd(t, r3, Message{From: 1, Type: MsgSnap, Term: 2, SnapMeta: &meta, Chunk: snap.Data, Done: true})
	if cs := r3.Conf(); !slices.Equal(cs.Voters, peers3) || !slices.Equal(cs.Learners, []NodeID{4}) {
		t.Fatalf("conf after installing the snapshot: %+v", cs)
	}
}
