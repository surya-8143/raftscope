package sim

import (
	"math/rand/v2"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

func TestInitialElection(t *testing.T) {
	c := newT(t, Options{N: 3, Seed: 1})
	c.oneLeader()

	// Everyone agrees on the term.
	c.Tick(5)
	term1 := c.terms()
	if term1 < 1 {
		t.Fatalf("term is %d, but should be at least 1", term1)
	}

	// Without failures, the leader keeps its job and the term stays put.
	c.Tick(2 * ElectionTimeout)
	term2 := c.terms()
	if term1 != term2 {
		t.Errorf("term changed from %d to %d with no failures", term1, term2)
	}
	c.oneLeader()
}

func TestReElection(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 2})
	leader1 := c.oneLeader()

	// If the leader disconnects, a new one is elected.
	c.Disconnect(leader1)
	c.oneLeader()

	// The old leader rejoining does not disturb the new one.
	c.Connect(leader1)
	leader2 := c.oneLeader()

	// Without a quorum, no leader is elected.
	c.Disconnect(leader2)
	c.Disconnect(next(leader2, 1, n))
	c.Tick(2 * ElectionTimeout)
	c.noLeader()

	// With a quorum again, a leader is elected.
	c.Connect(next(leader2, 1, n))
	c.oneLeader()

	// Rejoining the last node does not prevent a leader from existing.
	c.Connect(leader2)
	c.oneLeader()
}

func TestManyElections(t *testing.T) {
	const n = 7
	c := newT(t, Options{N: n, Seed: 3})
	c.oneLeader()
	rng := rand.New(rand.NewPCG(3, 3))
	for range 10 {
		// Disconnect three nodes (possibly the same one twice).
		ids := []raft.NodeID{
			raft.NodeID(rng.IntN(n) + 1), raft.NodeID(rng.IntN(n) + 1), raft.NodeID(rng.IntN(n) + 1),
		}
		for _, id := range ids {
			c.Disconnect(id)
		}
		// Either the current leader is still alive, or the remaining
		// four elect a new one.
		c.oneLeader()
		for _, id := range ids {
			c.Connect(id)
		}
	}
	c.oneLeader()
}

// TestRPCCount checks that elections and agreement do not use an excessive
// number of messages.
func TestRPCCount(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 4})
	leader := c.oneLeader()

	requests := func() int {
		return c.MsgCount(raft.MsgVote, raft.MsgPreVote, raft.MsgApp, raft.MsgSnap, raft.MsgTimeoutNow)
	}

	// CheckOneLeader ran for 50 ticks: 10 heartbeat rounds to 2 followers,
	// plus the votes and the new leader's first append.
	if total := requests(); total > 30 || total < 1 {
		t.Fatalf("too many or too few messages (%d) to elect the initial leader", total)
	}

	rng := rand.New(rand.NewPCG(4, 4))
	var total2 int
	success := false
loop:
	for try := range 5 {
		if try > 0 {
			c.Tick(300) // give the cluster time to settle
		}
		leader = c.oneLeader()
		total1 := requests()

		const iters = 10
		start, term, accepted := c.Propose(leader, Cmd(1))
		if !accepted {
			continue // leader moved on quickly
		}
		cmds := []uint64{}
		for i := uint64(1); i < iters+2; i++ {
			x := rng.Uint64()
			cmds = append(cmds, x)
			index1, term1, accepted := c.Propose(leader, Cmd(x))
			if term1 != term || !accepted {
				continue loop
			}
			if start+i != index1 {
				t.Fatalf("Propose() failed: got index %d, want %d", index1, start+i)
			}
		}
		for i := uint64(1); i < iters+1; i++ {
			data := c.wait(start+i, n, term)
			if data == nil {
				continue loop // term changed
			}
			if v, _ := CmdValue(data); v != cmds[i-1] {
				t.Fatalf("wrong value %d committed for index %d; expected %d", v, start+i, cmds[i-1])
			}
		}
		if s, _ := c.Status(leader); s.Term != term {
			continue loop
		}
		total2 = requests()
		if total2-total1 > (iters+1+3)*n {
			t.Fatalf("too many messages (%d) for %d entries", total2-total1, iters)
		}
		success = true
		break
	}
	if !success {
		t.Fatal("term changed too often")
	}

	// An idle cluster sends only heartbeats: one per follower per
	// heartbeat interval, so 2*20 in 100 ticks.
	c.Tick(100)
	if total3 := requests(); total3-total2 > 3*20 {
		t.Fatalf("too many messages (%d) for 100 idle ticks", total3-total2)
	}
	c.ok()
}
