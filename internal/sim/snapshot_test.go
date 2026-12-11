package sim

import (
	"math/rand/v2"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

// snapEvery is how many applied entries trigger a snapshot in these tests.
// Small snapshots and tiny chunks make every transfer take several rounds.
const (
	snapEvery = 9
	snapChunk = 64
	// maxLog bounds how many entries any node may keep in memory while
	// snapshots are on: the entries not yet applied plus at most snapEvery.
	maxLog = 60
)

func snapOpts(seed uint64) Options {
	return Options{N: 3, Seed: seed, SnapshotEvery: snapEvery, SnapshotChunkSize: snapChunk}
}

// checkLogSize fails if a node kept more entries than snapshots allow.
func (c *testCluster) checkLogSize() {
	c.t.Helper()
	for _, id := range c.IDs() {
		if s, ok := c.Status(id); ok && s.LastIndex >= s.FirstIndex && s.LastIndex-s.FirstIndex+1 > maxLog {
			c.t.Fatalf("%v keeps %d entries (%d..%d): the log is not being compacted",
				id, s.LastIndex-s.FirstIndex+1, s.FirstIndex, s.LastIndex)
		}
	}
}

// snapCommon cuts off a node (by disconnecting or crashing it) while the
// others commit enough entries to compact past it, then brings it back so
// that only a snapshot can catch it up.
func snapCommon(t *testing.T, opts Options, disconnect, crash bool) {
	const n = 3
	forBothStorages(t, opts, func(t *testing.T, c *testCluster) {
		cmd := uint64(1000)
		nextCmd := func() []byte { cmd++; return Cmd(cmd) }

		c.one(nextCmd(), n, true)
		leader := c.oneLeader()
		for i := range 30 {
			victim, sender := next(leader, 1, n), leader
			if i%3 == 1 {
				victim, sender = sender, victim
			}
			if disconnect {
				c.Disconnect(victim)
				c.one(nextCmd(), n-1, true)
			}
			if crash {
				c.Crash(victim)
				c.one(nextCmd(), n-1, true)
			}
			// Enough entries for at least one snapshot; proposals to a
			// node that is no longer leader just fail.
			for range snapEvery + 1 {
				c.Propose(sender, nextCmd())
			}
			if disconnect || crash {
				c.one(nextCmd(), n-1, true)
			} else {
				c.one(nextCmd(), n, true)
			}
			c.checkLogSize()
			if disconnect {
				c.Connect(victim)
				c.one(nextCmd(), n, true)
				leader = c.oneLeader()
			}
			if crash {
				c.Restart(victim)
				c.one(nextCmd(), n, true)
				leader = c.oneLeader()
			}
		}
		c.ok()
		if c.SnapshotsTaken == 0 {
			t.Fatal("no snapshot was taken")
		}
		if (disconnect || crash) && c.SnapshotsInstalled == 0 {
			t.Fatal("no node caught up through a snapshot")
		}
		t.Logf("snapshots taken=%d installed=%d snap-msgs=%d", c.SnapshotsTaken, c.SnapshotsInstalled, c.MsgCount(raft.MsgSnap))
		c.logStats()
	})
}

func TestSnapshotBasic(t *testing.T) { snapCommon(t, snapOpts(30), false, false) }

func TestSnapshotInstall(t *testing.T) { snapCommon(t, snapOpts(31), true, false) }

func TestSnapshotInstallUnreliable(t *testing.T) {
	o := snapOpts(32)
	o.Net = &Unreliable
	snapCommon(t, o, true, false)
}

func TestSnapshotInstallCrash(t *testing.T) { snapCommon(t, snapOpts(33), false, true) }

func TestSnapshotInstallUnreliableCrash(t *testing.T) {
	o := snapOpts(34)
	o.Net = &Unreliable
	snapCommon(t, o, false, true)
}

// TestSnapshotCrashMidReady keeps crashing nodes part-way through
// persisting (including while saving a snapshot received from the leader)
// with compaction on, and restarts them at random.
func TestSnapshotCrashMidReady(t *testing.T) {
	const n = 5
	o := snapOpts(38)
	o.N = n
	o.CrashMidReady = 0.02
	o.CrashMidSnapshot = 0.3
	o.SnapshotChunkSize = 4 << 10 // the state grows to tens of KB here
	forBothStorages(t, o, func(t *testing.T, c *testCluster) {
		rng := rand.New(rand.NewPCG(38, 38))
		for range 4000 {
			for _, id := range c.IDs() {
				if !c.Up(id) && rng.IntN(40) == 0 {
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
		t.Logf("snapshots taken=%d installed=%d, crashes while saving a received snapshot=%d",
			c.SnapshotsTaken, c.SnapshotsInstalled, c.MidReadySnapshotCrashes)
		c.logStats()
		if c.SnapshotsInstalled == 0 || c.MidReadySnapshotCrashes == 0 {
			t.Fatal("the run never crashed while installing a snapshot")
		}
	})
}

// TestSnapshotChunksAcknowledged checks a snapshot larger than one chunk
// really travels as several messages.
func TestSnapshotChunksAcknowledged(t *testing.T) {
	const n = 3
	c := newT(t, snapOpts(35))
	c.one(Cmd(1), n, true)
	victim := next(c.oneLeader(), 1, n)
	c.Disconnect(victim)
	for i := range 40 {
		c.one(Cmd(uint64(10+i)), n-1, true)
	}
	before := c.MsgCount(raft.MsgSnap)
	c.Connect(victim)
	c.one(Cmd(99), n, true)
	chunks := c.MsgCount(raft.MsgSnap) - before
	if c.SnapshotsInstalled == 0 || chunks < 5 {
		t.Fatalf("installed %d snapshots with %d chunk messages; want a multi-chunk install", c.SnapshotsInstalled, chunks)
	}
	if s, _ := c.Status(victim); s.FirstIndex <= 2 {
		t.Fatalf("%v first index %d: it did not take the snapshot", victim, s.FirstIndex)
	}
	c.ok()
}

// TestSnapshotAllCrash crashes every node after snapshots were taken; they
// must recover from snapshot plus WAL without losing or repeating entries.
func TestSnapshotAllCrash(t *testing.T) {
	const n = 3
	o := snapOpts(36)
	forBothStorages(t, o, func(t *testing.T, c *testCluster) {
		cmd := uint64(0)
		c.one(Cmd(cmd), n, true)
		for range 5 {
			for range snapEvery/2 + int(cmd%7) {
				cmd++
				c.one(Cmd(cmd), n, true)
			}
			cmd++
			index1 := c.one(Cmd(cmd), n, true)
			for _, id := range c.IDs() {
				c.Crash(id)
			}
			for _, id := range c.IDs() {
				c.Restart(id)
			}
			cmd++
			index2 := c.one(Cmd(cmd), n, true)
			if index2 < index1+1 {
				t.Fatalf("index went from %d to %d after a full restart", index1, index2)
			}
		}
		c.ok()
		if c.SnapshotsTaken == 0 {
			t.Fatal("no snapshot was taken")
		}
	})
}

// TestSnapshotInit restarts nodes whose state comes from a snapshot and
// checks they keep working: the state machine is rebuilt from the
// snapshot, and only entries after it are applied again.
func TestSnapshotInit(t *testing.T) {
	const n = 3
	forBothStorages(t, snapOpts(37), func(t *testing.T, c *testCluster) {
		restartAll := func() {
			for _, id := range c.IDs() {
				c.Crash(id)
				c.Restart(id)
			}
		}
		c.one(Cmd(1), n, true)
		restartAll()
		for i := range snapEvery + 1 {
			c.one(Cmd(uint64(10+i)), n, true)
		}
		restartAll()
		for _, id := range c.IDs() {
			if s, ok := c.Status(id); !ok || s.FirstIndex <= 1 || s.Applied < s.FirstIndex-1 {
				t.Fatalf("%v after restart: %+v", id, s)
			}
		}
		c.one(Cmd(100), n, true)
		restartAll()
		c.one(Cmd(101), n, true)
		c.ok()
	})
}
