package sim

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

// tickLoad ticks k times, proposing a command at the current leader on
// every tick, and returns how many proposals were accepted.
func (c *testCluster) tickLoad(k int) (accepted int) {
	c.t.Helper()
	for range k {
		if l := c.Leader(); l != raft.None {
			c.loadSeq++
			if _, _, ok := c.Propose(l, Cmd(1<<40+c.loadSeq)); ok {
				accepted++
			}
		}
		c.Tick(1)
	}
	c.ok()
	return accepted
}

// change applies a membership change, under load: it proposes cc at the
// current leader until the cluster commits the configuration it leads to.
func (c *testCluster) change(cc raft.ConfChange) {
	c.t.Helper()
	want, err := c.CommittedConf().Apply(cc)
	if err != nil {
		c.t.Fatalf("%v %v: %v", cc.Type, cc.NodeID, err)
	}
	for start := c.Now(); c.Now()-start < 30*ElectionTimeout; {
		if cs := c.CommittedConf(); slices.Equal(cs.Voters, want.Voters) && slices.Equal(cs.Learners, want.Learners) {
			return
		}
		if l := c.Leader(); l != raft.None {
			_, err := c.ProposeConfChange(l, cc)
			switch {
			case err == nil, errors.Is(err, raft.ErrConfChangePending), errors.Is(err, raft.ErrNotLeader):
			case errors.Is(err, raft.ErrInvalidConfChange):
				// Already in the leader's log, not yet committed.
			default:
				c.t.Fatalf("%v %v at %v: %v", cc.Type, cc.NodeID, l, err)
			}
		}
		c.tickLoad(1)
	}
	c.t.Fatalf("%v %v did not commit; configuration is %+v", cc.Type, cc.NodeID, c.CommittedConf())
}

// caughtUp waits until id applied everything committed so far.
func (c *testCluster) caughtUp(id raft.NodeID) {
	c.t.Helper()
	target := c.CommittedIndex()
	for start := c.Now(); c.AppliedIndex(id) < target; {
		if c.Now()-start > 30*ElectionTimeout {
			c.t.Fatalf("%v applied %d, did not catch up to %d", id, c.AppliedIndex(id), target)
		}
		c.tickLoad(1)
	}
}

// TestPreVoteStopsRejoinDisruption: a node cut off from the cluster keeps
// timing out. Without PreVote each timeout raises its term, and when it
// rejoins that term deposes the working leader. With PreVote it never
// raises its term, because it never wins a pre-vote, so nothing happens.
func TestPreVoteStopsRejoinDisruption(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		t.Run(fmt.Sprintf("prevote=%v", preVote), func(t *testing.T) {
			const n = 5
			c := newT(t, Options{N: n, Seed: 50, PreVote: preVote})
			c.one(Cmd(1), n, true)
			leader := c.oneLeader()
			term := c.terms()
			victim := next(leader, 1, n)

			c.Disconnect(victim)
			c.Tick(10 * ElectionTimeout)
			c.one(Cmd(2), n-1, true)
			vs, _ := c.Status(victim)
			c.Connect(victim)
			c.Tick(5 * ElectionTimeout)
			c.ok()
			now := c.oneLeader()
			after := c.terms()

			if preVote {
				if vs.Term != term {
					t.Fatalf("isolated node raised its term from %d to %d despite PreVote", term, vs.Term)
				}
				if now != leader || after != term {
					t.Fatalf("rejoin disrupted the cluster: leader %v term %d, was %v term %d", now, after, leader, term)
				}
			} else {
				if vs.Term <= term {
					t.Fatalf("setup: isolated node stayed at term %d", vs.Term)
				}
				if after <= vs.Term-1 || after == term {
					t.Fatalf("rejoining node at term %d did not disrupt the leader: cluster is at term %d", vs.Term, after)
				}
			}
			c.one(Cmd(3), n, true)
			t.Logf("isolated node reached term %d; cluster went from term %d to %d", vs.Term, term, after)
		})
	}
}

// TestCheckQuorumStepsDown: a leader cut off from the majority keeps
// believing it leads, unless CheckQuorum makes it notice that it has not
// heard from a majority for an election timeout.
func TestCheckQuorumStepsDown(t *testing.T) {
	for _, cq := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkquorum=%v", cq), func(t *testing.T) {
			const n = 5
			c := newT(t, Options{N: n, Seed: 51, CheckQuorum: cq})
			c.one(Cmd(1), n, true)
			leader := c.oneLeader()
			minority := []raft.NodeID{leader, next(leader, 1, n)}
			c.Partition(minority)

			start := c.Now()
			stepped := c.RunUntil(5*ElectionTimeout, func() bool {
				s, _ := c.Status(leader)
				return s.State != raft.StateLeader
			})
			c.ok()
			if cq && !stepped {
				t.Fatal("cut-off leader still leads with CheckQuorum on")
			}
			if !cq && stepped {
				t.Fatal("cut-off leader stepped down with CheckQuorum off")
			}
			if cq {
				// One check per election timeout; the first may still see
				// the followers that answered before the partition.
				if took := c.Now() - start; took > 2*int64(raft.DefaultElectionTick)+1 {
					t.Fatalf("step-down took %d ticks, want at most two election timeouts", took)
				}
				t.Logf("leader stepped down %d ticks after the partition", c.Now()-start)
			}
			c.one(Cmd(2), n-2, true)
			c.Heal()
			c.one(Cmd(3), n, true)
		})
	}
}

// TestTransferLeadership hands leadership to an up-to-date follower under
// load, to a lagging follower (which first catches up), and to a crashed
// one (the transfer is abandoned and the leader carries on).
func TestTransferLeadership(t *testing.T) {
	const n = 5
	c := newT(t, Options{N: n, Seed: 52, PreVote: true, CheckQuorum: true})
	c.one(Cmd(1), n, true)
	leader := c.oneLeader()
	term := c.terms()

	// Up to date, while proposals keep coming.
	target := next(leader, 2, n)
	c.tickLoad(20)
	if err := c.TransferLeadership(leader, target); err != nil {
		t.Fatal(err)
	}
	start := c.Now()
	for c.Leader() != target {
		if c.Now()-start > ElectionTimeout {
			t.Fatalf("transfer to %v did not complete; leader is %v", target, c.Leader())
		}
		c.tickLoad(1)
	}
	t.Logf("transfer to an up-to-date follower took %d ticks", c.Now()-start)
	if s, _ := c.Status(target); s.Term != term+1 {
		t.Fatalf("new leader's term is %d, want %d: the transfer should take one election", s.Term, term+1)
	}
	c.one(Cmd(2), n, true)

	// Lagging: the leader brings it up to date first.
	leader = target
	lagger := next(leader, 1, n)
	c.Disconnect(lagger)
	for i := range 30 {
		c.one(Cmd(uint64(10+i)), n-1, true)
	}
	c.Connect(lagger)
	if err := c.TransferLeadership(leader, lagger); err != nil {
		t.Fatal(err)
	}
	if !c.RunUntil(3*ElectionTimeout, func() bool { return c.Leader() == lagger }) {
		c.ok()
		t.Fatalf("transfer to lagging %v did not complete; leader is %v", lagger, c.Leader())
	}
	c.one(Cmd(3), n, true)

	// Crashed: abandoned after an election timeout.
	leader = lagger
	dead := next(leader, 1, n)
	c.Crash(dead)
	if err := c.TransferLeadership(leader, dead); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := c.Propose(leader, Cmd(4)); ok {
		t.Fatal("leader accepted a proposal while transferring")
	}
	c.Tick(2 * ElectionTimeout)
	c.ok()
	if s, _ := c.Status(leader); s.State != raft.StateLeader || s.LeadTransferee != raft.None {
		t.Fatalf("after a failed transfer %v is %v with transferee %v", leader, s.State, s.LeadTransferee)
	}
	if _, _, ok := c.Propose(leader, Cmd(5)); !ok {
		t.Fatal("leader refused proposals after the transfer was abandoned")
	}
	c.Restart(dead)
	c.one(Cmd(6), n, true)
	c.logStats()
}

// TestMembershipUnderLoad grows a 3-server cluster to 5 (each new server
// joins as a learner, catches up, and is promoted), then removes a
// follower and the leader itself, all while proposals keep coming.
func TestMembershipUnderLoad(t *testing.T) {
	for _, snapEvery := range []int{0, 20} {
		t.Run(fmt.Sprintf("snapshot-every=%d", snapEvery), func(t *testing.T) {
			c := newT(t, Options{N: 3, Spares: 2, Seed: 53, SnapshotEvery: snapEvery, PreVote: true, CheckQuorum: true})
			c.one(Cmd(1), 3, true)
			c.tickLoad(50)

			for _, id := range []raft.NodeID{4, 5} {
				c.change(raft.ConfChange{Type: raft.ConfAddLearner, NodeID: id})
				c.caughtUp(id)
				c.change(raft.ConfChange{Type: raft.ConfAddVoter, NodeID: id})
			}
			if got := c.CommittedConf().Voters; !slices.Equal(got, []raft.NodeID{1, 2, 3, 4, 5}) {
				t.Fatalf("voters are %v after adding 4 and 5", got)
			}

			leader := c.Leader()
			follower := next(leader, 1, 5)
			c.change(raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: follower})
			c.change(raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: leader})
			if got := c.CommittedConf().Voters; len(got) != 3 || slices.Contains(got, leader) || slices.Contains(got, follower) {
				t.Fatalf("voters are %v after removing %v and %v", got, follower, leader)
			}

			accepted := c.tickLoad(5 * ElectionTimeout)
			now := c.Leader()
			if now == raft.None || now == leader || now == follower {
				t.Fatalf("leader is %v after removing %v and %v", now, follower, leader)
			}
			if accepted == 0 {
				t.Fatal("the shrunk cluster accepted no proposals")
			}
			final := c.one(Cmd(2), 3, true)
			members := c.CommittedConf().Voters
			c.Tick(2 * ElectionTimeout)
			for _, id := range members {
				if c.AppliedIndex(id) < final {
					t.Fatalf("member %v applied %d, want %d", id, c.AppliedIndex(id), final)
				}
			}
			for _, id := range []raft.NodeID{leader, follower} {
				if s, _ := c.Status(id); s.State == raft.StateLeader || c.AppliedIndex(id) >= final {
					t.Fatalf("removed %v is %v and applied %d (final %d)", id, s.State, c.AppliedIndex(id), final)
				}
			}
			if snapEvery > 0 && c.SnapshotsInstalled == 0 {
				t.Fatal("no new server caught up through a snapshot")
			}
			t.Logf("final voters %v, leader %v, %d entries committed, %d snapshots installed",
				members, now, c.CommittedIndex(), c.SnapshotsInstalled)
		})
	}
}

// TestRemovedServerDisruption removes a server while it is cut off, so it
// never learns it was removed, and lets it back. It keeps campaigning with
// ever higher terms. With neither PreVote nor CheckQuorum that deposes the
// leader again and again (thesis §4.2.3); either one stops it: PreVote
// because no member grants a pre-vote while it hears from a leader, and
// CheckQuorum because members then ignore its vote requests (the lease).
func TestRemovedServerDisruption(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		preVote, checkQuorum bool
	}{{"neither", false, false}, {"prevote", true, false}, {"checkquorum", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 5
			c := newT(t, Options{N: n, Seed: 54, PreVote: tc.preVote, CheckQuorum: tc.checkQuorum})
			c.one(Cmd(1), n, true)
			leader := c.oneLeader()
			victim := next(leader, 1, n)
			c.Disconnect(victim)
			c.change(raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: victim})
			leader = c.Leader()
			ls, _ := c.Status(leader)
			term := ls.Term

			c.Connect(victim)
			c.Tick(10 * ElectionTimeout)
			c.ok()
			vs, _ := c.Status(victim)
			s, _ := c.Status(leader)
			disrupted := s.State != raft.StateLeader || s.Term != term
			t.Logf("removed server at term %d; %v is %v at term %d (was leader at %d)", vs.Term, leader, s.State, s.Term, term)
			if want := !tc.preVote && !tc.checkQuorum; disrupted != want {
				t.Fatalf("disrupted = %v, want %v", disrupted, want)
			}
			c.one(Cmd(2), n-1, true)
		})
	}
}

// TestConfChangeNeedsCommitInTerm replays the single-server membership bug
// Ongaro reported on raft-dev in 2015. Leader A adds E, but only E gets
// the change. B is elected without A and at once removes A, which it
// commits with C. A comes back and wins with D and E, which never saw B's
// entries, and commits its own change at the same index: two leaders
// committed different entries there. The fix is that a leader changes the
// configuration only after committing an entry of its own term, which B
// cannot do without D or A.
func TestConfChangeNeedsCommitInTerm(t *testing.T) {
	c := newT(t, Options{N: 4, Spares: 1, Seed: 55})
	c.one(Cmd(1), 4, true)
	a, e := c.oneLeader(), raft.NodeID(5)
	c.change(raft.ConfChange{Type: raft.ConfAddLearner, NodeID: e})
	c.caughtUp(e)
	c.one(Cmd(2), 5, true)
	c.Tick(10) // heartbeats spread the commit index
	var others []raft.NodeID
	for id := raft.NodeID(1); id <= 4; id++ {
		if id != a {
			others = append(others, id)
		}
	}

	// A promotes E; only E receives the change.
	c.Partition([]raft.NodeID{a, e})
	if _, err := c.ProposeConfChange(a, raft.ConfChange{Type: raft.ConfAddVoter, NodeID: e}); err != nil {
		t.Fatal(err)
	}
	// The other three elect B. Cut D off before B's first entries reach it.
	var b raft.NodeID
	leaderAmongOthers := func() bool {
		for _, id := range others {
			if s, _ := c.Status(id); s.State == raft.StateLeader {
				b = id
				return true
			}
		}
		return false
	}
	if !c.RunUntil(20*ElectionTimeout, leaderAmongOthers) {
		c.ok()
		t.Fatal("the majority side elected no leader")
	}
	var d, cc raft.NodeID
	for _, id := range others {
		switch {
		case id == b:
		case d == raft.None:
			d = id
		default:
			cc = id
		}
	}
	c.Partition([]raft.NodeID{b, cc}, []raft.NodeID{a, d, e})

	// B may not remove A: it has not committed an entry of its term, and
	// cannot, with only C.
	remove := raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: a}
	for range 2 * ElectionTimeout {
		if s, _ := c.Status(b); s.State == raft.StateLeader {
			if _, err := c.ProposeConfChange(b, remove); !errors.Is(err, raft.ErrConfChangePending) {
				t.Fatalf("leader %v proposed a change before committing in its term: %v", b, err)
			}
		}
		c.Tick(1)
	}

	// A wins with D and E and commits E's promotion; nothing conflicts.
	promoted := func() bool { return slices.Contains(c.CommittedConf().Voters, e) }
	if !c.RunUntil(30*ElectionTimeout, promoted) {
		c.ok()
		t.Fatalf("E's promotion never committed; configuration %+v", c.CommittedConf())
	}
	c.ok()
	c.Heal()
	c.one(Cmd(3), 5, true)
	t.Logf("A=%v B=%v C=%v D=%v E=%v; final configuration %+v", a, b, cc, d, e, c.CommittedConf())
}
