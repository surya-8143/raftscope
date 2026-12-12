package sim

import (
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

// testCluster wraps a Cluster with helpers that fail the test on error.
type testCluster struct {
	*Cluster
	t       *testing.T
	loadSeq uint64
}

func newT(t *testing.T, opts Options) *testCluster {
	t.Helper()
	return &testCluster{Cluster: New(opts), t: t}
}

func (c *testCluster) check(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
}

func (c *testCluster) ok() { c.t.Helper(); c.check(c.Err()) }

func (c *testCluster) oneLeader() raft.NodeID {
	c.t.Helper()
	id, err := c.CheckOneLeader()
	c.check(err)
	return id
}

func (c *testCluster) noLeader() { c.t.Helper(); c.check(c.CheckNoLeader()) }

func (c *testCluster) terms() uint64 {
	c.t.Helper()
	term, err := c.CheckTerms()
	c.check(err)
	return term
}

func (c *testCluster) one(cmd []byte, expected int, retry bool) uint64 {
	c.t.Helper()
	index, err := c.One(cmd, expected, retry)
	c.check(err)
	return index
}

func (c *testCluster) wait(index uint64, n int, startTerm uint64) []byte {
	c.t.Helper()
	data, err := c.Wait(index, n, startTerm)
	c.check(err)
	return data
}

// next returns the ID k places after id in a cluster of n nodes.
func next(id raft.NodeID, k, n int) raft.NodeID {
	return raft.NodeID((int(id)-1+k)%n + 1)
}

// logStats records how much happened in a run, to show tests are not vacuous.
func (c *testCluster) logStats() {
	c.t.Helper()
	c.t.Logf("ticks=%d terms-with-leader=%d committed=%d sent=%d dropped=%d mid-ready-crashes=%d",
		c.Now(), len(c.Leaders()), c.CommittedIndex(), c.MsgCount(raft.MsgVote, raft.MsgVoteResp, raft.MsgApp, raft.MsgAppResp), c.dropped, c.MidReadyCrashes)
}
