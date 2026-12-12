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
	"path/filepath"
	"runtime/debug"
	"slices"

	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/storage"
)

// Options configures a Cluster.
type Options struct {
	// N is the number of servers in the initial configuration, with IDs
	// 1..N.
	N int
	// Spares is the number of extra servers, with IDs N+1..N+Spares, that
	// start outside the configuration; ProposeConfChange can add them.
	Spares int
	// Seed determines every random choice in the run.
	Seed uint64
	// Net is the initial network behavior (default: Reliable).
	Net *NetConfig

	ElectionTick    int
	HeartbeatTick   int
	MaxInflightMsgs int
	MaxSizePerMsg   uint64

	// CrashMidReady is the probability that a node crashes while it is
	// persisting a Ready, before the fsync completes. The term/vote file
	// is replaced atomically or not at all, and any prefix of the unsynced
	// WAL records survives; nothing from that Ready is sent or applied.
	CrashMidReady float64
	// CrashMidSnapshot is the probability of crashing the same way while
	// persisting a Ready that carries a snapshot received from the leader,
	// a rare Ready that CrashMidReady alone would seldom hit.
	CrashMidSnapshot float64
	// DiskDir, if set, mirrors every node's persisted state onto real
	// on-disk storage (internal/storage) under DiskDir/<node>. On every
	// restart the node boots from what the disk recovers, and the run
	// fails if that differs from what the model says was made durable.
	DiskDir string

	// SnapshotEvery makes each node compact its log once this many applied
	// entries are not yet covered by a snapshot (0: never).
	SnapshotEvery int
	// SnapshotChunkSize is the InstallSnapshot chunk size.
	SnapshotChunkSize uint64

	// PreVote and CheckQuorum turn on those election rules on every
	// server; SetPreVote and SetCheckQuorum change them during a run.
	PreVote, CheckQuorum bool

	// Trace, if set, receives a line for every delivered message and
	// every state change. Useful when replaying a failing seed.
	Trace func(format string, args ...any)
}

type simNode struct {
	id      raft.NodeID
	raft    *raft.Raft // nil while crashed
	storage memStorage // the model of what is durable
	disk    *storage.Storage
	// spare servers boot with an empty configuration and join through
	// configuration changes.
	spare bool
	// started is set once the node first booted.
	started bool

	// Volatile observations of the current incarnation.
	state      raft.StateType
	term       uint64
	lastCommit uint64
	applied    []raft.Entry // applied[i].Index == i+1

	disconnected bool
	group        int
}

// simRead is a ReadIndex request and, once confirmed, its answer.
type simRead struct {
	node raft.NodeID
	// frontier is how many entries were known committed when the read was
	// issued: a linearizable read must reflect at least those.
	frontier uint64
	index    uint64
	served   bool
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
	// MidReadyCrashes counts crashes injected while persisting, and
	// MidReadySnapshotCrashes those that hit a Ready carrying a snapshot
	// received from the leader.
	MidReadyCrashes, MidReadySnapshotCrashes int
	// SnapshotsTaken and SnapshotsInstalled count compactions and
	// snapshots installed from a leader.
	SnapshotsTaken, SnapshotsInstalled int

	// Linearizable reads issued with ReadIndex, by request context.
	nextRead uint64
	reads    map[uint64]*simRead

	check *checker
	err   error
}

// New builds a cluster of opts.N fresh nodes.
func New(opts Options) *Cluster {
	if opts.N < 1 {
		panic("sim: need at least one node")
	}
	c := &Cluster{
		reads:   map[uint64]*simRead{},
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
	boot := raft.BootstrapEntry(c.initialVoters(), nil)
	for i := 1; i <= opts.N+opts.Spares; i++ {
		n := &simNode{id: raft.NodeID(i), spare: i > opts.N}
		if !n.spare {
			// Initial servers start from the bootstrap entry, the way a
			// real node is set up; spares start empty and join.
			c.persist(n, raft.BootstrapHardState, nil, []raft.Entry{boot})
		}
		c.nodes = append(c.nodes, n)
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

// initialVoters returns the initial configuration, servers 1..N.
func (c *Cluster) initialVoters() []raft.NodeID {
	ids := make([]raft.NodeID, c.opts.N)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}
	return ids
}

func (c *Cluster) node(id raft.NodeID) *simNode { return c.nodes[id-1] }

// start boots a node from its stable storage.
func (c *Cluster) start(n *simNode) {
	hs, snap, ents := n.storage.hs, n.storage.snap, n.storage.ents
	if c.opts.DiskDir != "" {
		if n.disk != nil {
			n.disk.Close()
		}
		d, st, err := storage.Open(filepath.Join(c.opts.DiskDir, n.id.String()),
			storage.Options{NoSync: true, SegmentSize: 16 << 10})
		if err != nil {
			c.fail(fmt.Errorf("%v: open storage: %w", n.id, err))
			return
		}
		n.disk = d
		if !n.started && !n.spare {
			// First start: write the bootstrap state the model began with.
			if err := d.Save(hs, nil, ents); err != nil {
				c.fail(fmt.Errorf("%v: bootstrap storage: %w", n.id, err))
				return
			}
			st.HardState, st.Entries = hs, slices.Clone(ents)
		}
		if st.HardState != hs || !sameSnapshot(st.Snapshot, snap) || !slices.EqualFunc(st.Entries, ents, sameEntry) {
			c.fail(fmt.Errorf("%v: disk recovered %+v, snapshot %v, %d entries; model has %+v, snapshot %v, %d entries",
				n.id, st.HardState, snapIndexOf(st.Snapshot), len(st.Entries), hs, snapIndexOf(snap), len(ents)))
			return
		}
		hs, snap, ents = st.HardState, st.Snapshot, st.Entries
	}
	var peers []raft.NodeID
	if !n.spare {
		peers = c.initialVoters()
	}
	r, err := raft.New(raft.Config{
		ID:                n.id,
		Peers:             peers,
		PreVote:           c.opts.PreVote,
		CheckQuorum:       c.opts.CheckQuorum,
		ElectionTick:      c.opts.ElectionTick,
		HeartbeatTick:     c.opts.HeartbeatTick,
		MaxInflightMsgs:   c.opts.MaxInflightMsgs,
		MaxSizePerMsg:     c.opts.MaxSizePerMsg,
		SnapshotChunkSize: c.opts.SnapshotChunkSize,
		HardState:         hs,
		Snapshot:          snap,
		Entries:           ents,
		Rand:              rand.New(rand.NewPCG(c.rng.Uint64(), uint64(n.id))),
	})
	if err != nil {
		c.fail(fmt.Errorf("restart %v: %w", n.id, err))
		return
	}
	n.raft = r
	n.started = true
	n.state = raft.StateFollower
	n.term = hs.Term
	n.lastCommit = hs.Commit
	n.applied = nil
	if snap != nil {
		// The state machine comes back from the snapshot; the core then
		// re-applies the committed entries after it.
		c.restoreStateMachine(n, *snap)
	}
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
	for c.err == nil && n.raft != nil && n.raft.HasReady() {
		rd := n.raft.Ready()
		if rd.MustSync() && (c.chance(c.opts.CrashMidReady) || rd.Snapshot != nil && c.chance(c.opts.CrashMidSnapshot)) {
			c.crashMidReady(n, rd)
			return
		}

		// 1. Persist.
		prevHS, prevLast := n.storage.hs, n.storage.lastIndex()
		c.persist(n, rd.HardState, rd.Snapshot, rd.Entries)
		if !rd.HardState.IsEmpty() {
			n.term = rd.HardState.Term
		}
		if rd.SoftState != nil {
			n.state = rd.SoftState.State
			c.tracef("%v is now %v (term %d, lead %v)", n.id, n.state, n.term, rd.SoftState.Lead)
		}
		c.check.afterPersist(n, rd, prevHS, prevLast)
		for _, rs := range rd.ReadStates {
			c.check.onRead(n, rs, c.reads[rs.RequestCtx])
		}

		// 2. Send.
		for _, m := range rd.Messages {
			c.send(m)
		}

		// 3. Apply: a snapshot from the leader first, then entries.
		if rd.Snapshot != nil {
			c.tracef("%v installed snapshot at %d", n.id, rd.Snapshot.Meta.Index)
			c.restoreStateMachine(n, *rd.Snapshot)
			c.SnapshotsInstalled++
		}
		for _, e := range rd.CommittedEntries {
			c.check.onApply(n, e)
			n.applied = append(n.applied, e)
		}
		n.raft.Advance(rd)
		c.maybeCompact(n)
	}
}

// restoreStateMachine replaces a node's state machine with a snapshot.
func (c *Cluster) restoreStateMachine(n *simNode, snap raft.Snapshot) {
	ents, err := decodeApplied(snap.Data)
	if err != nil {
		c.fail(fmt.Errorf("%v: snapshot %d: %w", n.id, snap.Meta.Index, err))
		return
	}
	c.check.onRestore(n, snap.Meta, ents)
	n.applied = ents
}

// maybeCompact takes a snapshot once enough applied entries accumulated,
// the way a real driver does after applying.
func (c *Cluster) maybeCompact(n *simNode) {
	if c.opts.SnapshotEvery <= 0 || n.raft == nil || c.err != nil {
		return
	}
	applied := uint64(len(n.applied))
	var snapIndex uint64
	if s := n.raft.LastSnapshot(); s != nil {
		snapIndex = s.Meta.Index
	}
	if applied < snapIndex+uint64(c.opts.SnapshotEvery) {
		return
	}
	if err := n.raft.Compact(applied, encodeApplied(n.applied)); err != nil {
		c.fail(fmt.Errorf("%v: compact to %d: %w", n.id, applied, err))
		return
	}
	snap := *n.raft.LastSnapshot()
	suffix, err := n.raft.Entries(applied+1, n.raft.LastIndex()+1)
	if err != nil {
		c.fail(fmt.Errorf("%v: entries after snapshot: %w", n.id, err))
		return
	}
	n.storage.setSnapshot(snap, suffix)
	if n.disk != nil {
		if err := n.disk.SaveSnapshot(snap, suffix); err != nil {
			c.fail(fmt.Errorf("%v: save snapshot: %w", n.id, err))
		}
	}
	c.SnapshotsTaken++
}

// persist writes to the durable-state model and, if enabled, to disk.
func (c *Cluster) persist(n *simNode, hs raft.HardState, snap *raft.Snapshot, ents []raft.Entry) {
	// Same order and effect as storage.Save: term and vote, then the
	// snapshot (which raises the commit index to it), then the entries
	// and the commit index.
	if !hs.IsEmpty() {
		n.storage.hs.Term, n.storage.hs.Vote = hs.Term, hs.Vote
	}
	if snap != nil {
		n.storage.setSnapshot(*snap, nil)
	}
	n.storage.append(ents)
	if !hs.IsEmpty() {
		n.storage.hs.Commit = max(n.storage.hs.Commit, hs.Commit)
	}
	if n.disk != nil {
		if err := n.disk.Save(hs, snap, ents); err != nil {
			c.fail(fmt.Errorf("%v: save: %w", n.id, err))
		}
	}
}

// crashMidReady crashes n part-way through persisting rd, following the
// order storage.Save writes in: first the term/vote file (atomically
// replaced, so all or nothing), then the WAL records (entries, then the
// commit index), then one fsync. Before that fsync any prefix of the WAL
// records may have reached the disk.
func (c *Cluster) crashMidReady(n *simNode, rd raft.Ready) {
	prev, prevLast := n.storage.hs, n.storage.lastIndex()
	hs := rd.HardState
	tvChanged := !hs.IsEmpty() && (hs.Term != prev.Term || hs.Vote != prev.Vote)
	commitRec := !hs.IsEmpty() && hs.Commit > prev.Commit

	kept := raft.HardState{}
	var snap *raft.Snapshot
	var ents []raft.Entry
	if !tvChanged || c.rng.IntN(2) == 0 {
		kept = prev
		if tvChanged {
			kept.Term, kept.Vote = hs.Term, hs.Vote
		}
		// A received snapshot is saved (and fsynced) as one step; only if
		// it made it can any of the following WAL records.
		if rd.Snapshot == nil || c.rng.IntN(2) == 0 {
			snap = rd.Snapshot
			records := len(rd.Entries)
			if commitRec {
				records++
			}
			k := c.rng.IntN(records + 1)
			ents = rd.Entries[:min(k, len(rd.Entries))]
			if commitRec && k == records {
				kept.Commit = hs.Commit
			}
		}
		if kept == prev {
			kept = raft.HardState{}
		}
	}
	c.tracef("%v crashed while persisting: kept snapshot %v, %d of %d entries, hard state %+v",
		n.id, snap != nil, len(ents), len(rd.Entries), kept)
	c.persist(n, kept, snap, ents)
	if !kept.IsEmpty() {
		n.term = kept.Term
	}
	// The role change happened in memory before the crash (a leader may
	// have stepped down and truncated its log), so the checker must see it.
	if rd.SoftState != nil {
		n.state = rd.SoftState.State
	}
	c.check.afterPersist(n, raft.Ready{SoftState: rd.SoftState, HardState: kept, Snapshot: snap, Entries: ents}, prev, prevLast)
	c.MidReadyCrashes++
	if rd.Snapshot != nil {
		c.MidReadySnapshotCrashes++
	}
	c.Crash(n.id)
}

func sameSnapshot(a, b *raft.Snapshot) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Meta.Index == b.Meta.Index && a.Meta.Term == b.Meta.Term &&
		slices.Equal(a.Meta.Voters, b.Meta.Voters) && slices.Equal(a.Meta.Learners, b.Meta.Learners) &&
		string(a.Data) == string(b.Data)
}

func snapIndexOf(s *raft.Snapshot) uint64 {
	if s == nil {
		return 0
	}
	return s.Meta.Index
}

func sameEntry(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Type == b.Type && string(a.Data) == string(b.Data)
}

// Close releases on-disk storage. Call it when a DiskDir run is over.
func (c *Cluster) Close() {
	for _, n := range c.nodes {
		if n.disk != nil {
			n.disk.Close()
			n.disk = nil
		}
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
	if n.disk != nil {
		// The process is gone; its file handles close with it.
		n.disk.Close()
		n.disk = nil
	}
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

// ProposeConfChange proposes a membership change at node id, which must be
// a running leader.
func (c *Cluster) ProposeConfChange(id raft.NodeID, cc raft.ConfChange) (index uint64, err error) {
	n := c.node(id)
	if n.raft == nil {
		return 0, fmt.Errorf("sim: %v is down", id)
	}
	if c.err != nil {
		return 0, c.err
	}
	index, _, err = n.raft.ProposeConfChange(cc)
	if err == nil {
		c.tracef("%v proposed %v %v at %d", id, cc.Type, cc.NodeID, index)
		c.handleReady(n)
	}
	return index, err
}

// TransferLeadership asks node id, which must be a running leader, to hand
// leadership to to.
func (c *Cluster) TransferLeadership(id, to raft.NodeID) error {
	n := c.node(id)
	if n.raft == nil {
		return fmt.Errorf("sim: %v is down", id)
	}
	if err := n.raft.TransferLeadership(to); err != nil {
		return err
	}
	c.tracef("%v transfers leadership to %v", id, to)
	c.handleReady(n)
	return nil
}

// SetPreVote turns PreVote on or off on every server, including those
// that restart later.
func (c *Cluster) SetPreVote(on bool) {
	c.opts.PreVote = on
	for _, n := range c.nodes {
		if n.raft != nil {
			n.raft.SetPreVote(on)
		}
	}
}

// SetCheckQuorum turns CheckQuorum on or off on every server, including
// those that restart later.
func (c *Cluster) SetCheckQuorum(on bool) {
	c.opts.CheckQuorum = on
	for _, n := range c.nodes {
		if n.raft != nil {
			n.raft.SetCheckQuorum(on)
		}
	}
}

// CommittedConf returns the configuration as of the global commit
// frontier.
func (c *Cluster) CommittedConf() raft.ConfState { return c.check.conf.Clone() }

// ReadIndex issues a linearizable read on a node. ok is false if the node
// is down or not the leader. The read's answer, if it ever comes, is
// checked against everything committed before it was issued.
func (c *Cluster) ReadIndex(id raft.NodeID) (ctx uint64, ok bool) {
	n := c.node(id)
	if n.raft == nil || c.err != nil {
		return 0, false
	}
	c.nextRead++
	ctx = c.nextRead
	if err := n.raft.ReadIndex(ctx); err != nil {
		return 0, false
	}
	c.reads[ctx] = &simRead{node: id, frontier: c.CommittedIndex()}
	c.handleReady(n)
	return ctx, true
}

// ReadResult returns the confirmed index of a read, if it was answered.
func (c *Cluster) ReadResult(ctx uint64) (index uint64, ok bool) {
	r := c.reads[ctx]
	if r == nil || !r.served {
		return 0, false
	}
	return r.index, true
}

// ReadsServed counts the reads that were answered.
func (c *Cluster) ReadsServed() int {
	n := 0
	for _, r := range c.reads {
		if r.served {
			n++
		}
	}
	return n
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

// LogTerms returns the terms of a node's persisted log after its snapshot.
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

// SetCrashMidReady changes the probability of crashing while persisting.
func (c *Cluster) SetCrashMidReady(p float64) { c.opts.CrashMidReady, c.opts.CrashMidSnapshot = p, p }
