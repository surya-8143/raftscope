// Package events defines the observable events of a node and a
// non-blocking emitter that fans them out to subscribers.
//
// Events exist for people watching the cluster (the dashboard), not for
// correctness: emitting never blocks the node's driver loop. A subscriber
// that falls behind loses events, and the loss is counted, both per
// subscriber and in total.
package events

import (
	"sync"
	"time"

	"github.com/surya-8143/raftscope/internal/raft"
)

// Type classifies an event.
type Type uint8

const (
	_ Type = iota
	// StateChange: the node's role or known leader changed (State, Lead).
	StateChange
	// TermChange: the node's current term changed (Term).
	TermChange
	// ElectionStart: the node started an election or, with PreVote set, a
	// pre-vote for Term.
	ElectionStart
	// VoteRequest: a (pre-)vote request was sent From -> To.
	VoteRequest
	// VoteResponse: a (pre-)vote answer was sent; Reject says which.
	VoteResponse
	// VoteGranted: the node granted its vote to Peer.
	VoteGranted
	// AppendSent: an AppendEntries with Count entries after Index was sent.
	AppendSent
	// AppendResponse: an AppendEntries answer (Index = last matching index,
	// or the rejected one).
	AppendResponse
	// Heartbeat: an empty AppendEntries. At normal speed the heartbeats of
	// one round are coalesced into one event with Count peers and To unset.
	Heartbeat
	// HeartbeatResponse: the answer to a heartbeat (only when slowed down).
	HeartbeatResponse
	// SnapshotSent: a snapshot chunk at Offset of snapshot Index was sent.
	SnapshotSent
	// TimeoutNow: the leader told To to start an election at once.
	TimeoutNow
	// CommitAdvance: the commit index moved to Index.
	CommitAdvance
	// Apply: entries up to Index (Count of them) were applied.
	Apply
	// LogTruncate: a conflicting suffix from Index was removed.
	LogTruncate
	// SnapshotTaken: the log was compacted up to Index.
	SnapshotTaken
	// SnapshotInstalled: a snapshot at Index from Peer replaced the state.
	SnapshotInstalled
	// ConfChange: a configuration change (Detail) for Peer took effect at
	// Index (when appended, before it commits).
	ConfChange
	// TransferStart and TransferAbort: leadership transfer to Peer.
	TransferStart
	TransferAbort
	// CheckQuorumStepDown: the leader stepped down for lack of a quorum.
	CheckQuorumStepDown
	// MsgDropped: a message From -> To was dropped (Detail says why).
	MsgDropped
	// NodeStart: the node (re)started from its storage (Index = commit).
	NodeStart
	// Crash: the node was told to crash and is stopping now.
	Crash
	// ClientRequest and ClientResponse: a KV request (Detail) arrived and
	// was answered (Reject: it failed).
	ClientRequest
	ClientResponse
	// SettingChange: a runtime setting changed (Detail).
	SettingChange
	// Overflow: Count events were lost before this one (stream only).
	Overflow
)

var typeNames = [...]string{
	StateChange: "StateChange", TermChange: "TermChange", ElectionStart: "ElectionStart",
	VoteRequest: "VoteRequest", VoteResponse: "VoteResponse", VoteGranted: "VoteGranted",
	AppendSent: "AppendSent", AppendResponse: "AppendResponse",
	Heartbeat: "Heartbeat", HeartbeatResponse: "HeartbeatResponse",
	SnapshotSent: "SnapshotSent", TimeoutNow: "TimeoutNow",
	CommitAdvance: "CommitAdvance", Apply: "Apply", LogTruncate: "LogTruncate",
	SnapshotTaken: "SnapshotTaken", SnapshotInstalled: "SnapshotInstalled",
	ConfChange: "ConfChange", TransferStart: "TransferStart", TransferAbort: "TransferAbort",
	CheckQuorumStepDown: "CheckQuorumStepDown", MsgDropped: "MsgDropped",
	NodeStart: "NodeStart", Crash: "Crash",
	ClientRequest: "ClientRequest", ClientResponse: "ClientResponse",
	SettingChange: "SettingChange", Overflow: "Overflow",
}

func (t Type) String() string {
	if int(t) < len(typeNames) && typeNames[t] != "" {
		return typeNames[t]
	}
	return "Unknown"
}

// NumTypes is one more than the highest Type.
const NumTypes = int(Overflow) + 1

// Event is one observable occurrence on a node. Which fields are set
// depends on Type (see the constants).
type Event struct {
	Seq  uint64 // per node, from 1, assigned by the Emitter
	Time time.Time
	Node raft.NodeID
	Type Type

	Term    uint64
	State   raft.StateType
	Lead    raft.NodeID
	From    raft.NodeID
	To      raft.NodeID
	Peer    raft.NodeID
	Index   uint64
	LogTerm uint64
	Commit  uint64
	Offset  uint64
	Count   int
	Reject  bool
	PreVote bool
	Detail  string
}

// Emitter stamps events with a sequence number and the time, and hands
// them to every subscriber without blocking.
type Emitter struct {
	node raft.NodeID

	mu      sync.Mutex
	seq     uint64
	subs    map[*Subscription]struct{}
	dropped uint64
	counts  [NumTypes]uint64
}

// NewEmitter returns an emitter for the events of node.
func NewEmitter(node raft.NodeID) *Emitter {
	return &Emitter{node: node, subs: map[*Subscription]struct{}{}}
}

// Emit publishes ev. It never blocks: a subscriber whose buffer is full
// misses the event, which is counted.
func (e *Emitter) Emit(ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.seq++
	ev.Seq = e.seq
	ev.Node = e.node
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}
	if int(ev.Type) < NumTypes {
		e.counts[ev.Type]++
	}
	for s := range e.subs {
		select {
		case s.c <- ev:
		default:
			s.dropped++
			e.dropped++
		}
	}
}

// Subscribed reports whether anyone listens, so callers can skip building
// events nobody will see.
func (e *Emitter) Subscribed() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.subs) > 0
}

// Dropped returns how many events subscribers missed in total.
func (e *Emitter) Dropped() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dropped
}

// Emitted returns how many events of type t were emitted.
func (e *Emitter) Emitted(t Type) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if int(t) >= NumTypes {
		return 0
	}
	return e.counts[t]
}

// Subscribe starts delivering events into a buffer of size buf.
func (e *Emitter) Subscribe(buf int) *Subscription {
	if buf <= 0 {
		buf = 1024
	}
	s := &Subscription{e: e, c: make(chan Event, buf)}
	e.mu.Lock()
	e.subs[s] = struct{}{}
	e.mu.Unlock()
	return s
}

// Subscription receives events from an Emitter.
type Subscription struct {
	e       *Emitter
	c       chan Event
	dropped uint64 // guarded by e.mu
	taken   uint64 // dropped count already reported by TakeDropped
}

// C delivers the events.
func (s *Subscription) C() <-chan Event { return s.c }

// TakeDropped returns how many events this subscriber missed since the
// last call.
func (s *Subscription) TakeDropped() uint64 {
	s.e.mu.Lock()
	defer s.e.mu.Unlock()
	n := s.dropped - s.taken
	s.taken = s.dropped
	return n
}

// Close stops delivery. Events already buffered stay readable.
func (s *Subscription) Close() {
	s.e.mu.Lock()
	delete(s.e.subs, s)
	s.e.mu.Unlock()
}
