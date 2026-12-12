package sim

import (
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

func (c *testCluster) read(id raft.NodeID) uint64 {
	c.t.Helper()
	ctx, ok := c.ReadIndex(id)
	if !ok {
		c.t.Fatalf("ReadIndex on %v refused", id)
	}
	return ctx
}

func (c *testCluster) waitRead(ctx uint64, ticks int) (uint64, bool) {
	c.t.Helper()
	c.RunUntil(ticks, func() bool { _, ok := c.ReadResult(ctx); return ok })
	c.ok()
	return c.ReadResult(ctx)
}

func TestReadIndexBasic(t *testing.T) {
	const n = 3
	c := newT(t, Options{N: n, Seed: 40})
	idx := c.one(Cmd(1), n, true)
	leader := c.oneLeader()
	ctx := c.read(leader)
	got, ok := c.waitRead(ctx, 100)
	if !ok || got < idx {
		t.Fatalf("read answered %v at %d, want at least %d", ok, got, idx)
	}
	if _, ok := c.ReadIndex(next(leader, 1, n)); ok {
		t.Fatal("a follower accepted a linearizable read")
	}
}

// TestReadIndexStaleLeader cuts the leader off; the majority elects a new
// leader and commits more. Reads at the old leader must never be confirmed
// (they would miss those writes), and reads at the new one must see them.
func TestReadIndexStaleLeader(t *testing.T) {
	const n = 5
	c := newT(t, Options{N: n, Seed: 41})
	c.one(Cmd(1), n, true)
	old := c.oneLeader()
	var rest []raft.NodeID
	for _, id := range c.IDs() {
		if id != old {
			rest = append(rest, id)
		}
	}
	c.Partition([]raft.NodeID{old}, rest)
	idx := c.one(Cmd(2), n-1, true)

	// The old leader still believes it leads (no CheckQuorum yet).
	if s, _ := c.Status(old); s.State != raft.StateLeader {
		t.Skipf("setup: old leader already stepped down (%v)", s.State)
	}
	var stale []uint64
	for range 5 {
		stale = append(stale, c.read(old))
		c.Tick(20)
	}
	for _, ctx := range stale {
		if _, ok := c.ReadResult(ctx); ok {
			t.Fatal("a partitioned leader confirmed a read")
		}
	}
	ctx := c.read(c.oneLeader())
	if got, ok := c.waitRead(ctx, 200); !ok || got < idx {
		t.Fatalf("new leader's read: %v at %d, want at least %d", ok, got, idx)
	}

	c.Heal()
	c.one(Cmd(3), n, true)
	for _, ctx := range stale {
		if _, ok := c.ReadResult(ctx); ok {
			t.Fatal("a read from the old leadership was confirmed after healing")
		}
	}
	c.ok()
}

// TestReadIndexUnderChurn issues reads on every node at random on a lossy
// network with crashes; the checker validates every confirmed read.
func TestReadIndexUnderChurn(t *testing.T) {
	const n = 5
	net := Unreliable
	c := newT(t, Options{N: n, Seed: 42, Net: &net, SnapshotEvery: 20})
	issued := 0
	for i := range 4000 {
		for _, id := range c.IDs() {
			if i%3 == 0 {
				c.Propose(id, Cmd(uint64(i)))
			}
			if _, ok := c.ReadIndex(id); ok {
				issued++
			}
		}
		switch i % 400 {
		case 100:
			c.Crash(raft.NodeID(i/400%n + 1))
		case 250:
			c.Restart(raft.NodeID(i/400%n + 1))
		}
		c.Tick(1)
		c.ok()
	}
	if c.ReadsServed() < issued/2 {
		t.Fatalf("only %d of %d reads answered", c.ReadsServed(), issued)
	}
	t.Logf("reads issued=%d served=%d", issued, c.ReadsServed())
	c.logStats()
}
