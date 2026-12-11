package sim

import (
	"math/rand/v2"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

func TestBasicAgree(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 10})
	var prev uint64
	for i := uint64(1); i <= 3; i++ {
		if nd, _, _ := c.NCommitted(prev + 1); nd > 0 && prev > 0 {
			t.Fatal("some have committed before Propose()")
		}
		index := c.one(Cmd(i*100), n, false)
		if index <= prev {
			t.Fatalf("got index %d after %d", index, prev)
		}
		prev = index
	}
}

func TestFailAgree(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 11})
	c.one(Cmd(101), n, false)

	// Disconnect one follower: the other two still agree.
	leader := c.oneLeader()
	c.Disconnect(next(leader, 1, n))
	c.one(Cmd(102), n-1, false)
	c.one(Cmd(103), n-1, false)
	c.Tick(ElectionTimeout)
	c.one(Cmd(104), n-1, false)
	c.one(Cmd(105), n-1, false)

	// The follower rejoins and catches up.
	c.Connect(next(leader, 1, n))
	c.one(Cmd(106), n, true)
	c.Tick(ElectionTimeout)
	c.one(Cmd(107), n, true)
}

func TestFailNoAgree(t *testing.T) {
	const n = 5
	c := newT(t, Options{N: n, Seed: 12})
	c.one(Cmd(10), n, false)

	// Three of five followers disconnect: nothing can commit.
	leader := c.oneLeader()
	for k := 1; k <= 3; k++ {
		c.Disconnect(next(leader, k, n))
	}
	index, _, accepted := c.Propose(leader, Cmd(20))
	if !accepted {
		t.Fatal("leader rejected Propose()")
	}
	c.Tick(2 * ElectionTimeout)
	if nd, _, _ := c.NCommitted(index); nd > 0 {
		t.Fatalf("%d committed but no majority", nd)
	}

	// Repair: a leader (old or new) accepts and commits new commands.
	for k := 1; k <= 3; k++ {
		c.Connect(next(leader, k, n))
	}
	leader2 := c.oneLeader()
	if _, _, accepted := c.Propose(leader2, Cmd(30)); !accepted {
		t.Fatal("leader2 rejected Propose()")
	}
	c.one(Cmd(1000), n, true)
}

func TestConcurrentStarts(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 13})
	success := false
loop:
	for try := range 5 {
		if try > 0 {
			c.Tick(300)
		}
		leader := c.oneLeader()
		_, term, accepted := c.Propose(leader, Cmd(1))
		if !accepted {
			continue
		}
		// Five proposals in the same instant.
		const iters = 5
		indexes := []uint64{}
		for i := uint64(0); i < iters; i++ {
			index, term1, accepted := c.Propose(leader, Cmd(100+i))
			if !accepted || term1 != term {
				continue loop
			}
			indexes = append(indexes, index)
		}
		cmds := map[uint64]bool{}
		for _, index := range indexes {
			data := c.wait(index, n, term)
			if data == nil {
				continue loop // term changed: try again
			}
			v, _ := CmdValue(data)
			cmds[v] = true
		}
		for i := uint64(0); i < iters; i++ {
			if !cmds[100+i] {
				t.Fatalf("cmd %d missing", 100+i)
			}
		}
		success = true
		break
	}
	if !success {
		t.Fatal("term changed too often")
	}
}

func TestRejoin(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 14})
	c.one(Cmd(101), n, true)

	// The leader is partitioned off and accepts entries that never commit.
	leader1 := c.oneLeader()
	c.Disconnect(leader1)
	c.Propose(leader1, Cmd(102))
	c.Propose(leader1, Cmd(103))
	c.Propose(leader1, Cmd(104))

	// The new leader commits for index 2.
	c.one(Cmd(103), 2, true)

	// The new leader is partitioned off too and the old one returns.
	leader2 := c.oneLeader()
	c.Disconnect(leader2)
	c.Connect(leader1)
	c.one(Cmd(104), 2, true)

	// Everyone together again.
	c.Connect(leader2)
	c.one(Cmd(105), n, true)
}

// TestBackup checks that a leader backs up quickly over a follower's
// incorrect entries.
func TestBackup(t *testing.T) {
	const n = 5
	c := newT(t, Options{N: n, Seed: 15})
	rng := rand.New(rand.NewPCG(15, 15))
	c.one(Cmd(rng.Uint64()), n, true)

	// Put the leader and one follower in a partition.
	leader1 := c.oneLeader()
	for k := 2; k <= 4; k++ {
		c.Disconnect(next(leader1, k, n))
	}
	// Lots of entries that won't commit.
	for range 50 {
		c.Propose(leader1, Cmd(rng.Uint64()))
	}
	c.Tick(ElectionTimeout / 2)
	c.Disconnect(leader1)
	c.Disconnect(next(leader1, 1, n))

	// Allow the other partition to recover and commit lots of entries.
	for k := 2; k <= 4; k++ {
		c.Connect(next(leader1, k, n))
	}
	for range 50 {
		c.one(Cmd(rng.Uint64()), 3, true)
	}

	// Now another partitioned leader and one follower.
	leader2 := c.oneLeader()
	other := next(leader1, 2, n)
	if leader2 == other {
		other = next(leader2, 1, n)
	}
	c.Disconnect(other)
	// Lots more entries that won't commit.
	for range 50 {
		c.Propose(leader2, Cmd(rng.Uint64()))
	}
	c.Tick(ElectionTimeout / 2)

	// Bring the original leader back to life.
	for _, id := range c.IDs() {
		c.Disconnect(id)
	}
	c.Connect(leader1)
	c.Connect(next(leader1, 1, n))
	c.Connect(other)

	// Lots of successful commands to the new group.
	for range 50 {
		c.one(Cmd(rng.Uint64()), 3, true)
	}

	// Now everyone.
	for _, id := range c.IDs() {
		c.Connect(id)
	}
	c.one(Cmd(rng.Uint64()), n, true)
	c.logStats()
}

// TestFigure8Unreliable runs many proposals over a lossy network that
// reorders messages badly while leaders keep getting disconnected, then
// checks that the cluster still converges.
func TestFigure8Unreliable(t *testing.T) {
	const n = 5
	net := NetConfig{DropRate: 0.1, DupRate: 0.02, MinDelay: 1, MaxDelay: 3}
	c := newT(t, Options{N: n, Seed: 16, Net: &net})
	rng := rand.New(rand.NewPCG(16, 16))
	c.one(Cmd(rng.Uint64()%10000), 1, true)

	nup := n
	for iters := range 1000 {
		if iters == 200 {
			c.SetNet(Unreliable) // long reordering from here on
		}
		leader := raft.None
		for _, id := range c.IDs() {
			if !c.Connected(id) {
				continue
			}
			if _, _, accepted := c.Propose(id, Cmd(rng.Uint64()%10000)); accepted {
				leader = id
			}
		}
		if rng.IntN(1000) < 100 {
			c.Tick(rng.IntN(ElectionTimeout / 2))
		} else {
			c.Tick(rng.IntN(2))
		}
		if leader != raft.None && rng.IntN(1000) < 500 {
			c.Disconnect(leader)
			nup--
		}
		if nup < 3 {
			if s := raft.NodeID(rng.IntN(n) + 1); !c.Connected(s) {
				c.Connect(s)
				nup++
			}
		}
		c.ok()
	}
	for _, id := range c.IDs() {
		c.Connect(id)
	}
	c.one(Cmd(rng.Uint64()%10000), n, true)
	c.logStats()
}
