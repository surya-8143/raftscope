package sim

import (
	"math/rand/v2"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

// forBothStorages runs a test against the in-memory durability model and
// again with every node's state mirrored to real on-disk storage, where
// each restart boots from what the WAL and hard state file recover.
func forBothStorages(t *testing.T, opts Options, body func(t *testing.T, c *testCluster)) {
	t.Run("memory", func(t *testing.T) {
		body(t, newT(t, opts))
	})
	t.Run("disk", func(t *testing.T) {
		o := opts
		o.DiskDir = t.TempDir()
		c := newT(t, o)
		t.Cleanup(c.Close)
		body(t, c)
	})
}

func (c *testCluster) crashAndRestart(id raft.NodeID) {
	c.Crash(id)
	c.Restart(id)
}

func TestPersist1(t *testing.T) {
	const n = 3
	forBothStorages(t, Options{N: n, Seed: 20}, func(t *testing.T, c *testCluster) {
		c.one(Cmd(11), n, true)

		// Crash and restart every node.
		for _, id := range c.IDs() {
			c.crashAndRestart(id)
		}
		c.one(Cmd(12), n, true)

		leader1 := c.oneLeader()
		c.crashAndRestart(leader1)
		c.one(Cmd(13), n, true)

		leader2 := c.oneLeader()
		c.Crash(leader2)
		c.one(Cmd(14), n-1, true)
		c.Restart(leader2)
		c.wait(c.CommittedIndex(), n, 0) // wait for leader2 to catch up

		i3 := next(c.oneLeader(), 1, n)
		c.Crash(i3)
		c.one(Cmd(15), n-1, true)
		c.Restart(i3)
		c.one(Cmd(16), n, true)
		c.ok()
	})
}

func TestPersist2(t *testing.T) {
	const n = 5
	forBothStorages(t, Options{N: n, Seed: 21}, func(t *testing.T, c *testCluster) {
		index := uint64(1)
		for range 5 {
			c.one(Cmd(10+index), n, true)
			index++

			leader1 := c.oneLeader()
			c.Crash(next(leader1, 1, n))
			c.Crash(next(leader1, 2, n))
			c.one(Cmd(10+index), n-2, true)
			index++

			c.Crash(leader1)
			c.Crash(next(leader1, 3, n))
			c.Crash(next(leader1, 4, n))

			c.Restart(next(leader1, 1, n))
			c.Restart(next(leader1, 2, n))
			c.Tick(ElectionTimeout)
			c.Restart(next(leader1, 3, n))
			c.one(Cmd(10+index), n-2, true)
			index++

			c.Restart(next(leader1, 4, n))
			c.Restart(leader1)
		}
		c.one(Cmd(1000), n, true)
	})
}

// TestPersist3 is the scenario where a leader and a follower crash, the
// remaining node is the only one with the latest entry, and the cluster
// must not lose it.
func TestPersist3(t *testing.T) {
	const n = 3
	forBothStorages(t, Options{N: n, Seed: 22}, func(t *testing.T, c *testCluster) {
		c.one(Cmd(101), n, true)

		leader := c.oneLeader()
		c.Disconnect(next(leader, 2, n))
		c.one(Cmd(102), 2, true)

		c.Crash(leader)
		c.Crash(next(leader, 1, n))
		c.Connect(next(leader, 2, n))
		c.Restart(leader)
		c.one(Cmd(103), 2, true)

		c.Restart(next(leader, 1, n))
		c.one(Cmd(104), n, true)
	})
}

// TestFigure8 crashes leaders over and over while entries are proposed,
// producing the Figure 8 situations where old-term entries sit on a
// majority; the cluster must still converge without losing commits.
func TestFigure8(t *testing.T) {
	const n = 5
	forBothStorages(t, Options{N: n, Seed: 23}, func(t *testing.T, c *testCluster) {
		rng := rand.New(rand.NewPCG(23, 23))
		c.one(Cmd(rng.Uint64()%10000), 1, true)

		nup := n
		for range 1000 {
			leader := raft.None
			for _, id := range c.IDs() {
				if c.Up(id) {
					if _, _, accepted := c.Propose(id, Cmd(rng.Uint64()%10000)); accepted {
						leader = id
					}
				}
			}
			if rng.IntN(1000) < 100 {
				c.Tick(rng.IntN(ElectionTimeout / 2))
			} else {
				c.Tick(rng.IntN(2))
			}
			if leader != raft.None {
				c.Crash(leader)
				nup--
			}
			if nup < 3 {
				if s := raft.NodeID(rng.IntN(n) + 1); !c.Up(s) {
					c.Restart(s)
					nup++
				}
			}
			c.ok()
		}
		for _, id := range c.IDs() {
			c.Restart(id)
		}
		c.one(Cmd(rng.Uint64()%10000), n, true)
		c.logStats()
	})
}

// TestCrashMidReady crashes nodes while they persist, so that some Readies
// are only partly durable (a torn term/vote update or a lost WAL suffix).
func TestCrashMidReady(t *testing.T) {
	const n = 5
	forBothStorages(t, Options{N: n, Seed: 24, CrashMidReady: 0.02}, func(t *testing.T, c *testCluster) {
		rng := rand.New(rand.NewPCG(24, 24))
		for range 2000 {
			for _, id := range c.IDs() {
				if !c.Up(id) && rng.IntN(20) == 0 {
					c.Restart(id)
				}
				c.Propose(id, Cmd(rng.Uint64()))
			}
			c.Tick(1)
			c.ok()
		}
		c.SetCrashMidReady(0)
		for _, id := range c.IDs() {
			c.Restart(id)
		}
		c.one(Cmd(1), n, true)
		c.logStats()
	})
}

// TestUnreliableChurn crashes, restarts and partitions nodes at random on a
// lossy network while clients keep proposing, then checks convergence.
func TestUnreliableChurn(t *testing.T) {
	const n = 5
	net := NetConfig{DropRate: 0.1, MinDelay: 1, MaxDelay: 4}
	forBothStorages(t, Options{N: n, Seed: 25, Net: &net}, func(t *testing.T, c *testCluster) {
		rng := rand.New(rand.NewPCG(25, 25))
		for range 3000 {
			for _, id := range c.IDs() {
				if rng.IntN(4) == 0 {
					c.Propose(id, Cmd(rng.Uint64()))
				}
			}
			switch r := rng.IntN(1000); {
			case r < 5:
				c.Crash(raft.NodeID(rng.IntN(n) + 1))
			case r < 15:
				c.Restart(raft.NodeID(rng.IntN(n) + 1))
			case r < 20:
				c.Disconnect(raft.NodeID(rng.IntN(n) + 1))
			case r < 30:
				c.Connect(raft.NodeID(rng.IntN(n) + 1))
			}
			c.Tick(1)
			c.ok()
		}
		c.Heal()
		c.SetNet(Reliable)
		for _, id := range c.IDs() {
			c.Restart(id)
		}
		c.one(Cmd(1), n, true)
		c.logStats()
	})
}
