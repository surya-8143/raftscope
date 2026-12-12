package sim

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/surya-8143/raftscope/internal/raft"
)

// Timing helpers for tests, in ticks.
const (
	// ElectionTimeout is an upper bound on one randomized election timeout
	// with the default configuration.
	ElectionTimeout = 2 * raft.DefaultElectionTick
	// leaderCheckTicks is how long CheckOneLeader waits between looks.
	leaderCheckTicks = 50
)

// CheckOneLeader waits for a single leader among connected, running nodes
// and returns it. It fails if two connected nodes lead the same term.
func (c *Cluster) CheckOneLeader() (raft.NodeID, error) {
	for iter := 0; iter < 10 && c.err == nil; iter++ {
		c.Tick(leaderCheckTicks)
		leaders := map[uint64][]raft.NodeID{}
		var lastTerm uint64
		for _, n := range c.nodes {
			if n.raft == nil || n.disconnected {
				continue
			}
			if s := n.raft.Status(); s.State == raft.StateLeader {
				leaders[s.Term] = append(leaders[s.Term], n.id)
				lastTerm = max(lastTerm, s.Term)
			}
		}
		for term, ls := range leaders {
			if len(ls) > 1 {
				return raft.None, fmt.Errorf("term %d has %d leaders: %v", term, len(ls), ls)
			}
		}
		if len(leaders) > 0 {
			return leaders[lastTerm][0], nil
		}
	}
	if c.err != nil {
		return raft.None, c.err
	}
	return raft.None, errors.New("expected one leader, got none")
}

// Leader returns the running, connected node that leads the highest term,
// or None.
func (c *Cluster) Leader() raft.NodeID {
	lead, term := raft.None, uint64(0)
	for _, n := range c.nodes {
		if n.raft == nil || n.disconnected {
			continue
		}
		if s := n.raft.Status(); s.State == raft.StateLeader && s.Term >= term {
			lead, term = n.id, s.Term
		}
	}
	return lead
}

// CheckNoLeader fails if any connected, running node believes it leads.
func (c *Cluster) CheckNoLeader() error {
	for _, n := range c.nodes {
		if n.raft != nil && !n.disconnected && n.raft.Status().State == raft.StateLeader {
			return fmt.Errorf("expected no leader among connected nodes, but %v claims to be leader", n.id)
		}
	}
	return c.err
}

// CheckTerms returns the term shared by all connected, running nodes.
func (c *Cluster) CheckTerms() (uint64, error) {
	var term uint64
	for _, n := range c.nodes {
		if n.raft == nil || n.disconnected {
			continue
		}
		t := n.raft.Status().Term
		if term == 0 {
			term = t
		} else if t != term {
			return 0, fmt.Errorf("nodes disagree on term: %d vs %d", term, t)
		}
	}
	return term, c.err
}

// NCommitted returns how many nodes applied an entry at index, and its data.
func (c *Cluster) NCommitted(index uint64) (int, []byte, error) {
	count := 0
	var data []byte
	for _, n := range c.nodes {
		e, ok := c.Applied(n.id, index)
		if !ok {
			continue
		}
		if count > 0 && !bytes.Equal(e.Data, data) {
			return 0, nil, fmt.Errorf("index %d applied with different data on different nodes", index)
		}
		data = e.Data
		count++
	}
	return count, data, c.err
}

// One submits cmd to whichever node accepts it and waits until at least
// expected nodes applied it. With retry, it re-submits after a failed
// attempt (for instance when the leader lost its job). It gives up after
// about 10 seconds of simulated time.
func (c *Cluster) One(cmd []byte, expected int, retry bool) (uint64, error) {
	return c.OneWithin(cmd, expected, retry, 1000, 200)
}

// OneWithin is One with explicit budgets: total ticks overall and perTry
// ticks for each submitted copy to reach agreement.
func (c *Cluster) OneWithin(cmd []byte, expected int, retry bool, total, perTry int64) (uint64, error) {
	start := c.now
	next := 0
	for c.now-start < total && c.err == nil {
		var index uint64
		for range c.nodes {
			n := c.nodes[next]
			next = (next + 1) % len(c.nodes)
			if n.disconnected {
				continue
			}
			if idx, _, ok := c.Propose(n.id, cmd); ok {
				index = idx
				break
			}
		}
		if index != 0 {
			// Someone claimed to be leader and accepted the command; give
			// the cluster two seconds to agree.
			t1 := c.now
			for c.now-t1 < perTry && c.err == nil {
				nd, data, err := c.NCommitted(index)
				if err != nil {
					return 0, err
				}
				if nd >= expected && bytes.Equal(data, cmd) {
					return index, nil
				}
				c.Tick(2)
			}
			if !retry {
				return 0, fmt.Errorf("one(%x) failed to reach agreement on %d nodes", cmd, expected)
			}
		} else {
			c.Tick(5)
		}
	}
	if c.err != nil {
		return 0, c.err
	}
	return 0, fmt.Errorf("one(%x) failed to reach agreement in time", cmd)
}

// Wait waits until at least n nodes applied index. It returns nil data if
// some node moved past startTerm, since the entry may then never commit.
func (c *Cluster) Wait(index uint64, n int, startTerm uint64) ([]byte, error) {
	for wait := 1; wait <= 64; wait *= 2 {
		nd, _, err := c.NCommitted(index)
		if err != nil {
			return nil, err
		}
		if nd >= n {
			break
		}
		c.Tick(wait)
		if startTerm != 0 {
			for _, node := range c.nodes {
				if node.raft != nil && node.raft.Status().Term > startTerm {
					return nil, nil
				}
			}
		}
	}
	nd, data, err := c.NCommitted(index)
	if err != nil {
		return nil, err
	}
	if nd < n {
		return nil, fmt.Errorf("only %d nodes applied index %d, wanted %d", nd, index, n)
	}
	return data, nil
}

// describe summarizes the nodes ids, for failure messages.
func (c *Cluster) describe(ids []raft.NodeID) string {
	out := fmt.Sprintf("\n  committed configuration %+v", c.CommittedConf())
	for _, id := range ids {
		s, up := c.Status(id)
		if !up {
			out += fmt.Sprintf("\n  %v: down", id)
			continue
		}
		out += fmt.Sprintf("\n  %v: %v term %d lead %v commit %d applied %d last %d conf %+v transferee %v prevote %v checkquorum %v",
			id, s.State, s.Term, s.Lead, s.Commit, c.AppliedIndex(id), s.LastIndex, s.Conf, s.LeadTransferee, s.PreVote, s.CheckQuorum)
		for _, p := range s.Progress {
			out += fmt.Sprintf("\n      progress %v: match %d next %d %v inflight %d learner %v", p.ID, p.Match, p.Next, p.State, p.Inflight, p.Learner)
		}
	}
	return out
}
