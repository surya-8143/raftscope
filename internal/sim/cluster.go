// Package sim is a deterministic simulator for the raft core.
//
// A Cluster runs N raft cores in a single goroutine on a fake clock. A seeded
// random source decides message delays, drops, duplicates and delivery order,
// so every run is reproducible from its seed. After every step an invariant
// checker verifies Raft's safety properties (see checker.go); the first
// violation stops the run and is reported together with the seed.
package sim

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime/debug"

	"github.com/surya-8143/raftscope/internal/raft"
)

// Options configures a Cluster.
type Options struct {
	// N is the number of servers, with IDs 1..N.
	N int
	// Seed determines every random choice in the run.
	Seed uint64
	// Net is the initial network behavior (default: Reliable).
	Net *NetConfig

	ElectionTick    int
	HeartbeatTick   int
	MaxInflightMsgs int
	MaxSizePerMsg   uint64

	// Trace, if set, receives a line for every delivered message and
	// every state change. Useful when replaying a failing seed.
	Trace func(format string, args ...any)
}

type simNode struct {
	id      raft.NodeID
	raft    *raft.Raft // nil while crashed
	storage memStorage

	// Volatile observations of the current incarnation.
	state      raft.StateType
	term       uint64
	lastCommit uint64
	applied    []raft.Entry // applied[i].Index == i+1

	disconnected bool
	group        int
}

// Cluster is a simulated Raft cluster.
type Cluster struct {
	opts  Options
	seed  uint64
	rng   *rand.Rand
	net   NetConfig
	now   int64
	nodes []*simNode
	queue msgQueue

	partitioned bool
	blocked     map[[2]raft.NodeID]bool

	sent    map[raft.MessageType]int
	dropped int

	check *checker
	err   error
}

// New builds a cluster of opts.N fresh nodes.
func New(opts Options) *Cluster {
	if opts.N < 1 {
		panic("sim: need at least one node")
	}
	c := &Cluster{
		opts:    opts,
		seed:    opts.Seed,
		rng:     rand.New(rand.NewPCG(opts.Seed, 0x9e3779b97f4a7c15)),
		net:     Reliable,
		blocked: map[[2]raft.NodeID]bool{},
		sent:    map[raft.MessageType]int{},
	}
	if opts.Net != nil {
		c.net = *opts.Net
	}
	c.check = newChecker(c)
	for i := 1; i <= opts.N; i++ {
		c.nodes = append(c.nodes, &simNode{id: raft.NodeID(i)})
	}
	for _, n := range c.nodes {
		c.start(n)
	}
	return c
}

// IDs returns every node ID.
func (c *Cluster) IDs() []raft.NodeID {
	ids := make([]raft.NodeID, len(c.nodes))
	for i, n := range c.nodes {
		ids[i] = n.id
	}
	return ids
}

func (c *Cluster) peers() []raft.NodeID { return c.IDs() }

func (c *Cluster) node(id raft.NodeID) *simNode { return c.nodes[id-1] }

// start boots a node from its stable storage.
func (c *Cluster) start(n *simNode) {
	r, err := raft.New(raft.Config{
		ID:              n.id,
		Peers:           c.peers(),
		ElectionTick:    c.opts.ElectionTick,
		HeartbeatTick:   c.opts.HeartbeatTick,
		MaxInflightMsgs: c.opts.MaxInflightMsgs,
		MaxSizePerMsg:   c.opts.MaxSizePerMsg,
		HardState:       n.storage.hs,
		Entries:         n.storage.ents,
		Rand:            rand.New(rand.NewPCG(c.rng.Uint64(), uint64(n.id))),
	})
	if err != nil {
		c.fail(fmt.Errorf("restart %v: %w", n.id, err))
		return
	}
	n.raft = r
	n.state = raft.StateFollower
	n.term = n.storage.hs.Term
	n.lastCommit = n.storage.hs.Commit
	n.applied = n.applied[:0]
	c.handleReady(n)
}

func (c *Cluster) tracef(format string, args ...any) {
	if c.opts.Trace != nil {
		c.opts.Trace("[%5d] "+format, append([]any{c.now}, args...)...)
	}
}

// Err returns the first invariant violation or internal error, if any.
func (c *Cluster) Err() error { return c.err }

// Seed returns the seed this cluster was built with.
func (c *Cluster) Seed() uint64 { return c.seed }

// Now returns the current tick.
func (c *Cluster) Now() int64 { return c.now }

func (c *Cluster) fail(err error) {
	if c.err == nil {
		c.err = fmt.Errorf("seed %d, tick %d: %w", c.seed, c.now, err)
	}
}

// Tick advances the simulation by n ticks. It stops early after a failure.
func (c *Cluster) Tick(n int) {
	for i := 0; i < n && c.err == nil; i++ {
		c.tickOnce()
	}
}

func (c *Cluster) tickOnce() {
	defer func() {
		if p := recover(); p != nil {
			c.fail(fmt.Errorf("panic: %v\n%s", p, debug.Stack()))
		}
	}()
	for _, n := range c.nodes {
		if n.raft != nil {
			n.raft.Tick()
			c.handleReady(n)
		}
	}
	for c.err == nil && c.queue.Len() > 0 && c.queue[0].at <= c.now {
		env := heap.Pop(&c.queue).(envelope)
		to := c.node(env.m.To)
		if to.raft == nil || !c.linkUp(env.m.From, env.m.To) {
			c.dropped++
			continue
		}
		c.tracef("deliver %v", env.m)
		if err := to.raft.Step(env.m); err != nil {
			c.fail(fmt.Errorf("%v step %v: %w", to.id, env.m, err))
			return
		}
		c.handleReady(to)
	}
	c.now++
}

// RunUntil ticks until cond holds or maxTicks pass, and reports whether cond
// held.
func (c *Cluster) RunUntil(maxTicks int, cond func() bool) bool {
	for i := 0; i <= maxTicks && c.err == nil; i++ {
		if cond() {
			return true
		}
		c.tickOnce()
	}
	return false
}

// handleReady drains a node's Ready queue in the order a real driver must:
// persist, then send, then apply.
func (c *Cluster) handleReady(n *simNode) {
	for c.err == nil && n.raft.HasReady() {
		rd := n.raft.Ready()

		// 1. Persist.
		prevHS, prevLast := n.storage.hs, n.storage.lastIndex()
		if !rd.HardState.IsEmpty() {
			n.storage.hs = rd.HardState
			n.term = rd.HardState.Term
		}
		n.storage.append(rd.Entries)
		if rd.SoftState != nil {
			n.state = rd.SoftState.State
			c.tracef("%v is now %v (term %d, lead %v)", n.id, n.state, n.term, rd.SoftState.Lead)
		}
		c.check.afterPersist(n, rd, prevHS, prevLast)

		// 2. Send.
		for _, m := range rd.Messages {
			c.send(m)
		}

		// 3. Apply.
		for _, e := range rd.CommittedEntries {
			c.check.onApply(n, e)
			n.applied = append(n.applied, e)
		}
		n.raft.Advance(rd)
	}
}

// --- fault injection ---

// Disconnect isolates a node from every other node.
func (c *Cluster) Disconnect(id raft.NodeID) { c.node(id).disconnected = true }

// Connect undoes Disconnect.
func (c *Cluster) Connect(id raft.NodeID) { c.node(id).disconnected = false }

// Connected reports whether a node is not disconnected.
func (c *Cluster) Connected(id raft.NodeID) bool { return !c.node(id).disconnected }

// Partition splits the cluster into groups that cannot talk to each other.
// Nodes not listed form one extra group.
func (c *Cluster) Partition(groups ...[]raft.NodeID) {
	for _, n := range c.nodes {
		n.group = 0
	}
	for gi, g := range groups {
		for _, id := range g {
			c.node(id).group = gi + 1
		}
	}
	c.partitioned = true
}

// Block drops every message from -> to (a one-way link failure).
func (c *Cluster) Block(from, to raft.NodeID) { c.blocked[[2]raft.NodeID{from, to}] = true }

// Heal removes partitions, link blocks and disconnections.
func (c *Cluster) Heal() {
	c.partitioned = false
	clear(c.blocked)
	for _, n := range c.nodes {
		n.disconnected = false
		n.group = 0
	}
}

// SetNet replaces the network fault model.
func (c *Cluster) SetNet(nc NetConfig) { c.net = nc }

// Crash stops a node. Everything it did not persist is lost.
func (c *Cluster) Crash(id raft.NodeID) {
	n := c.node(id)
	n.raft = nil
	n.applied = nil
}

// Restart boots a crashed node from its stable storage.
func (c *Cluster) Restart(id raft.NodeID) {
	n := c.node(id)
	if n.raft == nil {
		c.start(n)
	}
}

// Up reports whether a node is running.
func (c *Cluster) Up(id raft.NodeID) bool { return c.node(id).raft != nil }

// --- observation ---

// Status returns a running node's status.
func (c *Cluster) Status(id raft.NodeID) (raft.Status, bool) {
	n := c.node(id)
	if n.raft == nil {
		return raft.Status{}, false
	}
	return n.raft.Status(), true
}

// MsgCount returns how many messages of the given types were sent.
func (c *Cluster) MsgCount(types ...raft.MessageType) int {
	total := 0
	for _, t := range types {
		total += c.sent[t]
	}
	return total
}

// Propose submits data at node id. ok is false unless id is a running leader.
func (c *Cluster) Propose(id raft.NodeID, data []byte) (index, term uint64, ok bool) {
	n := c.node(id)
	if n.raft == nil || c.err != nil {
		return 0, 0, false
	}
	index, term, err := n.raft.Propose(data)
	if err != nil {
		return 0, 0, false
	}
	c.handleReady(n)
	return index, term, true
}

// Applied returns the entry a node applied at index, if it has.
func (c *Cluster) Applied(id raft.NodeID, index uint64) (raft.Entry, bool) {
	n := c.node(id)
	if index == 0 || index > uint64(len(n.applied)) {
		return raft.Entry{}, false
	}
	return n.applied[index-1], true
}

// AppliedIndex returns the highest index a running node applied.
func (c *Cluster) AppliedIndex(id raft.NodeID) uint64 { return uint64(len(c.node(id).applied)) }

// LogTerms returns a running node's persisted log as a list of terms.
func (c *Cluster) LogTerms(id raft.NodeID) []uint64 {
	n := c.node(id)
	out := make([]uint64, len(n.storage.ents))
	for i, e := range n.storage.ents {
		out[i] = e.Term
	}
	return out
}

// Cmd encodes an integer test command.
func Cmd(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

// CmdValue decodes a command made by Cmd; ok is false for other data.
func CmdValue(data []byte) (uint64, bool) {
	if len(data) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(data), true
}
