package sim

import (
	"container/heap"

	"github.com/surya-8143/raftscope/internal/raft"
)

// NetConfig describes how the simulated network misbehaves. All randomness
// comes from the cluster's seeded source, so a seed fully determines which
// messages are dropped, duplicated and reordered.
type NetConfig struct {
	// DropRate is the probability that a message is lost.
	DropRate float64
	// DupRate is the probability that a message is delivered twice.
	DupRate float64
	// MinDelay and MaxDelay bound the uniform delivery delay, in ticks.
	MinDelay, MaxDelay int
	// LongDelayRate is the probability that a message is additionally held
	// back for up to LongDelayMax ticks, which reorders it far behind newer
	// messages (the "unreliable" network of the Figure 8 tests).
	LongDelayRate float64
	LongDelayMax  int
}

// Reliable is a network that delivers everything after 1 to 2 ticks.
var Reliable = NetConfig{MinDelay: 1, MaxDelay: 2}

// Unreliable drops 10% of messages and reorders some of them badly.
var Unreliable = NetConfig{DropRate: 0.1, DupRate: 0.02, MinDelay: 1, MaxDelay: 3, LongDelayRate: 0.05, LongDelayMax: 60}

type envelope struct {
	at  int64
	key uint64 // random tie-breaker: same-tick deliveries happen in random order
	m   raft.Message
}

type msgQueue []envelope

func (q msgQueue) Len() int { return len(q) }
func (q msgQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].key < q[j].key
}
func (q msgQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *msgQueue) Push(x any)   { *q = append(*q, x.(envelope)) }
func (q *msgQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = envelope{}
	*q = old[:len(old)-1]
	return e
}

// send puts m on the wire, applying the network's fault model.
func (c *Cluster) send(m raft.Message) {
	c.tracef("send %v", m)
	c.sent[m.Type]++
	if !c.linkUp(m.From, m.To) || c.chance(c.net.DropRate) {
		c.dropped++
		return
	}
	c.enqueue(m)
	if c.chance(c.net.DupRate) {
		c.enqueue(m)
	}
}

func (c *Cluster) enqueue(m raft.Message) {
	delay := c.net.MinDelay
	if span := c.net.MaxDelay - c.net.MinDelay; span > 0 {
		delay += c.rng.IntN(span + 1)
	}
	if c.net.LongDelayMax > 0 && c.chance(c.net.LongDelayRate) {
		delay += c.rng.IntN(c.net.LongDelayMax + 1)
	}
	heap.Push(&c.queue, envelope{at: c.now + int64(delay), key: c.rng.Uint64(), m: m})
}

func (c *Cluster) chance(p float64) bool { return p > 0 && c.rng.Float64() < p }

// linkUp reports whether a message can currently travel from -> to.
func (c *Cluster) linkUp(from, to raft.NodeID) bool {
	a, b := c.node(from), c.node(to)
	if a.disconnected || b.disconnected {
		return false
	}
	if c.partitioned && a.group != b.group {
		return false
	}
	return !c.blocked[[2]raft.NodeID{from, to}]
}
