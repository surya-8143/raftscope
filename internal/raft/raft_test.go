package raft

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

// ents builds a log whose entry i+1 has term terms[i].
func ents(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: uint64(i + 1), Term: t, Data: []byte{byte(i)}}
	}
	return out
}

func newTestRaft(t *testing.T, id NodeID, peers []NodeID, terms []uint64, term uint64) *Raft {
	t.Helper()
	r, err := New(Config{
		ID:        id,
		Peers:     peers,
		HardState: HardState{Term: term},
		Entries:   ents(terms...),
		Rand:      rand.New(rand.NewPCG(1, uint64(id))),
	})
	if err != nil {
		t.Fatal(err)
	}
	drain(r)
	return r
}

// drain handles one Ready and returns it.
func drain(r *Raft) Ready {
	rd := r.Ready()
	r.Advance(rd)
	return rd
}

func step(t *testing.T, r *Raft, m Message) []Message {
	t.Helper()
	m.To = r.id
	if err := r.Step(m); err != nil {
		t.Fatal(err)
	}
	return drain(r).Messages
}

// elect makes r the leader by timing out and granting it every vote.
func elect(t *testing.T, r *Raft) {
	t.Helper()
	for i := 0; i < 2*r.electionTimeout && r.state != StateCandidate; i++ {
		r.Tick()
	}
	if r.state != StateCandidate {
		t.Fatalf("%v did not become candidate", r.id)
	}
	drain(r)
	for _, id := range r.voters {
		if id != r.id && r.state == StateCandidate {
			step(t, r, Message{From: id, Type: MsgVoteResp, Term: r.term})
		}
	}
	if r.state != StateLeader {
		t.Fatalf("%v did not become leader", r.id)
	}
	drain(r)
}

func logTerms(r *Raft) []uint64 {
	out := []uint64{}
	for i := r.log.firstIndex(); i <= r.log.lastIndex(); i++ {
		t, _ := r.log.term(i)
		out = append(out, t)
	}
	return out
}

var peers3 = []NodeID{1, 2, 3}
var peers5 = []NodeID{1, 2, 3, 4, 5}

func TestSingleNodeElectsItselfAndCommits(t *testing.T) {
	r := newTestRaft(t, 1, []NodeID{1}, nil, 0)
	for range 2 * DefaultElectionTick {
		r.Tick()
	}
	if r.state != StateLeader || r.term != 1 {
		t.Fatalf("state %v term %d, want leader in term 1", r.state, r.term)
	}
	rd := drain(r)
	if len(rd.CommittedEntries) != 1 || rd.CommittedEntries[0].Data != nil {
		t.Fatalf("expected the leader's no-op to commit, got %v", rd.CommittedEntries)
	}
	idx, term, err := r.Propose([]byte("x"))
	if err != nil || idx != 2 || term != 1 {
		t.Fatalf("Propose = %d, %d, %v", idx, term, err)
	}
	rd = drain(r)
	if len(rd.Entries) != 1 || len(rd.CommittedEntries) != 1 || rd.HardState.Commit != 2 {
		t.Fatalf("single node should persist and commit in one Ready: %+v", rd)
	}
}

func TestRandomizedElectionTimeoutRange(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	seen := map[int]bool{}
	for range 1000 {
		r.resetRandomizedElectionTimeout()
		to := r.randomizedElectionTimeout
		if to < DefaultElectionTick || to >= 2*DefaultElectionTick {
			t.Fatalf("timeout %d outside [%d, %d)", to, DefaultElectionTick, 2*DefaultElectionTick)
		}
		seen[to] = true
	}
	if len(seen) < DefaultElectionTick/2 {
		t.Fatalf("timeouts are not spread out: %v", seen)
	}
}

func TestVoteUpToDateCheck(t *testing.T) {
	// Our log: terms [1 1 2]; last index 3, last term 2.
	for _, tc := range []struct {
		lastIndex, lastTerm uint64
		grant               bool
	}{
		{3, 2, true},  // identical
		{4, 2, true},  // same term, longer
		{2, 2, false}, // same term, shorter
		{1, 3, true},  // higher last term wins even if shorter
		{9, 1, false}, // lower last term loses even if longer
	} {
		r := newTestRaft(t, 1, peers3, []uint64{1, 1, 2}, 2)
		msgs := step(t, r, Message{From: 2, Type: MsgVote, Term: 3, Index: tc.lastIndex, LogTerm: tc.lastTerm})
		if len(msgs) != 1 || msgs[0].Type != MsgVoteResp {
			t.Fatalf("expected one vote response, got %v", msgs)
		}
		if got := !msgs[0].Reject; got != tc.grant {
			t.Errorf("candidate last (%d,%d): granted=%v, want %v", tc.lastIndex, tc.lastTerm, got, tc.grant)
		}
		if r.term != 3 {
			t.Errorf("term %d, want 3 after seeing a higher term", r.term)
		}
		if tc.grant && r.vote != 2 {
			t.Errorf("vote %v, want n2", r.vote)
		}
	}
}

func TestOneVotePerTerm(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	if m := step(t, r, Message{From: 2, Type: MsgVote, Term: 1}); m[0].Reject {
		t.Fatal("first vote in term 1 should be granted")
	}
	if m := step(t, r, Message{From: 3, Type: MsgVote, Term: 1}); !m[0].Reject {
		t.Fatal("second candidate in the same term must be rejected")
	}
	if m := step(t, r, Message{From: 2, Type: MsgVote, Term: 1}); m[0].Reject {
		t.Fatal("a repeated request from the same candidate should be granted again")
	}
	if m := step(t, r, Message{From: 3, Type: MsgVote, Term: 2}); m[0].Reject {
		t.Fatal("a vote in a new term should be granted")
	}
}

func TestGrantingVoteResetsElectionTimer(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	for range 10 {
		r.Tick()
	}
	step(t, r, Message{From: 2, Type: MsgVote, Term: 1})
	if r.electionElapsed != 0 {
		t.Fatalf("electionElapsed = %d after granting a vote", r.electionElapsed)
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	elect(t, r)
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term + 5, Reject: true})
	if r.state != StateFollower || r.term != 6 || r.vote != None {
		t.Fatalf("state %v term %d vote %v, want follower term 6 without vote", r.state, r.term, r.vote)
	}
}

func TestStaleAppendIsRejectedWithCurrentTerm(t *testing.T) {
	r := newTestRaft(t, 1, peers3, []uint64{1, 3}, 3)
	msgs := step(t, r, Message{From: 2, Type: MsgApp, Term: 2, Index: 1, LogTerm: 1, Entries: []Entry{{Index: 2, Term: 2}}})
	if len(msgs) != 1 || !msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("expected a rejection carrying term 3, got %v", msgs)
	}
	if got := logTerms(r); !slices.Equal(got, []uint64{1, 3}) {
		t.Fatalf("stale append changed the log to %v", got)
	}
}

func TestCandidateStepsDownOnAppendFromLeaderOfSameTerm(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	for r.state != StateCandidate {
		r.Tick()
	}
	drain(r)
	step(t, r, Message{From: 2, Type: MsgApp, Term: r.term})
	if r.state != StateFollower || r.lead != 2 {
		t.Fatalf("state %v lead %v, want follower of n2", r.state, r.lead)
	}
}

func TestFollowerAppend(t *testing.T) {
	for _, tc := range []struct {
		name               string
		prevIndex, prevTer uint64
		entries            []Entry
		wantReject         bool
		wantLog            []uint64
		wantIndex          uint64
		wantConflictIndex  uint64
		wantConflictTerm   uint64
	}{
		{name: "append at end", prevIndex: 4, prevTer: 2, entries: []Entry{{Index: 5, Term: 3}},
			wantLog: []uint64{1, 1, 2, 2, 3}, wantIndex: 5},
		{name: "truncate conflict", prevIndex: 2, prevTer: 1, entries: []Entry{{Index: 3, Term: 3}},
			wantLog: []uint64{1, 1, 3}, wantIndex: 3},
		{name: "stale duplicate keeps suffix", prevIndex: 2, prevTer: 1, entries: []Entry{{Index: 3, Term: 2}},
			wantLog: []uint64{1, 1, 2, 2}, wantIndex: 3},
		{name: "heartbeat", prevIndex: 4, prevTer: 2,
			wantLog: []uint64{1, 1, 2, 2}, wantIndex: 4},
		{name: "log too short", prevIndex: 6, prevTer: 3, wantReject: true,
			wantLog: []uint64{1, 1, 2, 2}, wantIndex: 6, wantConflictIndex: 5},
		{name: "term mismatch", prevIndex: 4, prevTer: 3, wantReject: true,
			wantLog: []uint64{1, 1, 2, 2}, wantIndex: 4, wantConflictIndex: 3, wantConflictTerm: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRaft(t, 1, peers3, []uint64{1, 1, 2, 2}, 3)
			msgs := step(t, r, Message{From: 2, Type: MsgApp, Term: 3, Index: tc.prevIndex, LogTerm: tc.prevTer, Entries: tc.entries})
			if len(msgs) != 1 {
				t.Fatalf("got %d messages", len(msgs))
			}
			m := msgs[0]
			if m.Reject != tc.wantReject || m.Index != tc.wantIndex ||
				m.ConflictIndex != tc.wantConflictIndex || m.ConflictTerm != tc.wantConflictTerm {
				t.Errorf("response %+v, want reject=%v index=%d conflict=(%d,%d)",
					m, tc.wantReject, tc.wantIndex, tc.wantConflictIndex, tc.wantConflictTerm)
			}
			if got := logTerms(r); !slices.Equal(got, tc.wantLog) {
				t.Errorf("log %v, want %v", got, tc.wantLog)
			}
		})
	}
}

func TestFollowerCommitIsBoundedByLastNewEntry(t *testing.T) {
	// The follower holds entries 3..5 from an old term that the leader
	// does not have. A heartbeat that matches at index 2 must not commit
	// them, even though the leader's commit index is 5.
	r := newTestRaft(t, 1, peers3, []uint64{1, 1, 1, 1, 1}, 2)
	step(t, r, Message{From: 2, Type: MsgApp, Term: 2, Index: 2, LogTerm: 1, Commit: 5})
	if r.log.committed != 2 {
		t.Fatalf("commit = %d, want 2", r.log.committed)
	}
}

func TestLeaderCommitsOnlyEntriesFromItsTerm(t *testing.T) {
	// Figure 8: a new leader in term 3 holds entry 2 from term 2. Even once
	// a majority stores entry 2 it is not committed by counting replicas;
	// it commits when the leader's own no-op (index 3) reaches a majority.
	r := newTestRaft(t, 1, peers5, []uint64{1, 2}, 2)
	elect(t, r)
	if r.term != 3 || r.log.lastIndex() != 3 {
		t.Fatalf("leader term %d last %d, want 3 and 3", r.term, r.log.lastIndex())
	}
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: 3, Index: 2})
	step(t, r, Message{From: 3, Type: MsgAppResp, Term: 3, Index: 2})
	if r.log.committed != 0 {
		t.Fatalf("committed %d by counting replicas of an old-term entry", r.log.committed)
	}
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: 3, Index: 3})
	if r.log.committed != 0 {
		t.Fatal("committed with only 2 of 5 holding index 3")
	}
	step(t, r, Message{From: 3, Type: MsgAppResp, Term: 3, Index: 3})
	if r.log.committed != 3 {
		t.Fatalf("commit = %d, want 3", r.log.committed)
	}
}

func TestLeaderFastBacktracking(t *testing.T) {
	// Leader log (Figure 7, top line): terms 1 1 1 4 4 5 5 6 6 6, then
	// its no-op from term 7 at index 11.
	leaderLog := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	for _, tc := range []struct {
		name                        string
		conflictIndex, conflictTerm uint64
		wantNext                    uint64
	}{
		{"follower log too short", 7, 0, 7},
		{"leader has the conflicting term", 4, 4, 6},
		{"leader lacks the conflicting term", 4, 2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRaft(t, 1, peers3, leaderLog, 6)
			elect(t, r)
			msgs := step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Reject: true,
				Index: 10, ConflictIndex: tc.conflictIndex, ConflictTerm: tc.conflictTerm})
			if got := r.prs[2].next; got != tc.wantNext {
				t.Fatalf("next = %d, want %d", got, tc.wantNext)
			}
			if len(msgs) != 1 || msgs[0].Type != MsgApp || msgs[0].Index != tc.wantNext-1 {
				t.Fatalf("expected a probe at prevIndex %d, got %v", tc.wantNext-1, msgs)
			}
		})
	}
}

func TestStaleRejectionIsIgnored(t *testing.T) {
	r := newTestRaft(t, 1, peers3, []uint64{1, 1, 1}, 1)
	elect(t, r)
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: 4})
	if r.prs[2].match != 4 || r.prs[2].state != ProgressReplicate {
		t.Fatalf("progress %+v, want match 4 in replicate", r.prs[2])
	}
	msgs := step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Reject: true, Index: 3, ConflictIndex: 1})
	if len(msgs) != 0 || r.prs[2].match != 4 || r.prs[2].state != ProgressReplicate {
		t.Fatalf("a rejection below match must be ignored: %+v, sent %v", r.prs[2], msgs)
	}
}

func TestInflightWindowLimitsAppends(t *testing.T) {
	r, err := New(Config{ID: 1, Peers: peers3, MaxInflightMsgs: 2, Rand: rand.New(rand.NewPCG(1, 1))})
	if err != nil {
		t.Fatal(err)
	}
	elect(t, r)
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: 1}) // n2 -> replicate
	countTo2 := func(msgs []Message) int {
		n := 0
		for _, m := range msgs {
			if m.To == 2 && m.Type == MsgApp {
				n++
			}
		}
		return n
	}
	sent := 0
	for i := range 5 {
		r.Propose([]byte{byte(i)})
		sent += countTo2(drain(r).Messages)
	}
	if sent != 2 {
		t.Fatalf("sent %d appends to n2 with a window of 2", sent)
	}
	// Acknowledging the first frees a slot and lets the rest go out.
	msgs := step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: 2})
	if countTo2(msgs) != 1 || len(msgs[0].Entries) != 3 {
		t.Fatalf("after an ack expected one append with the 3 pending entries, got %v", msgs)
	}
}

func TestHeartbeatRecoversLostAppend(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	elect(t, r)
	step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Index: 1}) // n2 -> replicate
	r.Propose([]byte("lost"))
	drain(r) // the append to n2 is "lost": we never deliver it
	var hb *Message
	for range r.heartbeatTimeout {
		r.Tick()
		for _, m := range drain(r).Messages {
			if m.To == 2 {
				hb = &m
			}
		}
	}
	if hb == nil || len(hb.Entries) != 0 || hb.Index != 2 {
		t.Fatalf("expected an empty heartbeat at index 2, got %v", hb)
	}
	// n2 only has index 1, so it rejects; the leader must resend entry 2.
	msgs := step(t, r, Message{From: 2, Type: MsgAppResp, Term: r.term, Reject: true, Index: 2, ConflictIndex: 2})
	if len(msgs) != 1 || msgs[0].Index != 1 || len(msgs[0].Entries) != 1 {
		t.Fatalf("expected entry 2 to be resent, got %v", msgs)
	}
}

func TestReadyHandsOutWorkOnce(t *testing.T) {
	r := newTestRaft(t, 1, []NodeID{1}, nil, 0)
	for r.state != StateLeader {
		r.Tick()
	}
	drain(r)
	r.Propose([]byte("a"))
	r.Propose([]byte("b"))
	rd := drain(r)
	if len(rd.Entries) != 2 || len(rd.CommittedEntries) != 2 {
		t.Fatalf("Ready = %d entries, %d committed; want 2 and 2", len(rd.Entries), len(rd.CommittedEntries))
	}
	if r.HasReady() {
		t.Fatalf("HasReady after Advance: %+v", r.Ready())
	}
}

func TestRestartRestoresState(t *testing.T) {
	r, err := New(Config{
		ID: 2, Peers: peers3,
		HardState: HardState{Term: 5, Vote: 3, Commit: 2},
		Entries:   ents(1, 2, 5),
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.term != 5 || r.vote != 3 || r.log.committed != 2 || r.log.lastIndex() != 3 {
		t.Fatalf("restored term %d vote %v commit %d last %d", r.term, r.vote, r.log.committed, r.log.lastIndex())
	}
	if rd := drain(r); len(rd.CommittedEntries) != 2 || len(rd.Entries) != 0 {
		t.Fatalf("restart should re-apply committed entries without re-persisting: %+v", rd)
	}
	// It still refuses a second vote in term 5.
	if m := step(t, r, Message{From: 1, Type: MsgVote, Term: 5, Index: 3, LogTerm: 5}); !m[0].Reject {
		t.Fatal("restarted node voted twice in term 5")
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	for _, cfg := range []Config{
		{ID: 0, Peers: peers3},
		{ID: 1, Peers: []NodeID{0, 1}},
		{ID: 1, Peers: peers3, ElectionTick: 5, HeartbeatTick: 5},
		{ID: 1, Peers: peers3, HardState: HardState{Term: 1}, Entries: ents(2)},
		{ID: 1, Peers: peers3, HardState: HardState{Term: 1, Commit: 3}, Entries: ents(1)},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("New(%+v) succeeded", cfg)
		}
	}
}

// A server outside the configuration (one about to join) starts, but never
// campaigns.
func TestNonMemberNeverCampaigns(t *testing.T) {
	r, err := New(Config{ID: 4, Peers: peers3})
	if err != nil {
		t.Fatal(err)
	}
	for range 10 * DefaultElectionTick {
		r.Tick()
	}
	if r.state != StateFollower || r.term != 0 {
		t.Fatalf("non-member is %v in term %d", r.state, r.term)
	}
}

func TestProposeRequiresLeaderAndData(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	if _, _, err := r.Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("follower Propose err = %v", err)
	}
	elect(t, r)
	if _, _, err := r.Propose(nil); err != ErrEmptyProposal {
		t.Fatalf("empty Propose err = %v", err)
	}
}

func TestLogSliceRespectsMaxSize(t *testing.T) {
	l, _ := newLog(0, 0, []Entry{
		{Index: 1, Term: 1, Data: make([]byte, 10)},
		{Index: 2, Term: 1, Data: make([]byte, 10)},
		{Index: 3, Term: 1, Data: make([]byte, 10)},
	}, 0)
	if got := len(l.slice(1, 4, 15)); got != 2 {
		t.Fatalf("slice with 15 bytes returned %d entries, want 2", got)
	}
	if got := len(l.slice(1, 4, 1)); got != 1 {
		t.Fatalf("slice always returns at least one entry, got %d", got)
	}
	if got := len(l.slice(1, 4, 0)); got != 3 {
		t.Fatalf("unlimited slice returned %d entries", got)
	}
}

// TestVoteIsPersistedWithTheGrant checks that a vote reaches stable storage
// in the same Ready that carries the vote response, so a node that crashes
// after voting cannot vote again in the same term.
func TestVoteIsPersistedWithTheGrant(t *testing.T) {
	r := newTestRaft(t, 1, peers3, nil, 0)
	if err := r.Step(Message{From: 2, To: 1, Type: MsgVote, Term: 1}); err != nil {
		t.Fatal(err)
	}
	rd := drain(r)
	if rd.HardState.Term != 1 || rd.HardState.Vote != 2 {
		t.Fatalf("Ready hard state %+v, want term 1 vote n2", rd.HardState)
	}
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("expected the grant in the same Ready, got %v", rd.Messages)
	}

	// A candidate's vote for itself is persisted with its vote requests.
	c := newTestRaft(t, 1, peers3, nil, 0)
	for c.state != StateCandidate {
		c.Tick()
	}
	rd = drain(c)
	if rd.HardState.Vote != 1 || rd.HardState.Term != 1 || len(rd.Messages) != 2 {
		t.Fatalf("candidate Ready: hard state %+v, %d messages", rd.HardState, len(rd.Messages))
	}
}

func TestProposeBatchSendsOneAppend(t *testing.T) {
	r, err := New(Config{ID: 1, Peers: peers3, MaxInflightMsgs: 4, Rand: rand.New(rand.NewPCG(1, 1))})
	if err != nil {
		t.Fatal(err)
	}
	elect(t, r)
	for _, id := range []NodeID{2, 3} {
		step(t, r, Message{From: id, Type: MsgAppResp, Term: r.term, Index: r.log.lastIndex()})
	}
	drain(r)
	last := r.log.lastIndex()
	first, term, err := r.ProposeBatch([][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if err != nil || first != last+1 || term != r.term {
		t.Fatalf("ProposeBatch = %d, %d, %v; want %d, %d, nil", first, term, err, last+1, r.term)
	}
	apps := map[NodeID]int{}
	for _, m := range drain(r).Messages {
		if m.Type != MsgApp {
			continue
		}
		apps[m.To]++
		if len(m.Entries) != 3 || m.Entries[0].Index != first || string(m.Entries[2].Data) != "c" {
			t.Fatalf("append to %v carries %v, want the 3 entries from %d", m.To, m.Entries, first)
		}
	}
	if apps[2] != 1 || apps[3] != 1 {
		t.Fatalf("appends per follower = %v, want one each", apps)
	}

	// All or nothing: one empty command rejects the whole batch.
	if _, _, err := r.ProposeBatch([][]byte{[]byte("d"), nil}); !errors.Is(err, ErrEmptyProposal) {
		t.Fatalf("batch with an empty command: err = %v", err)
	}
	if r.log.lastIndex() != first+2 {
		t.Fatalf("a rejected batch changed the log: last index %d", r.log.lastIndex())
	}
	f := newTestRaft(t, 2, peers3, nil, 0)
	if _, _, err := f.ProposeBatch([][]byte{[]byte("x")}); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower ProposeBatch: err = %v", err)
	}
}
