// Package raft is a pure implementation of the Raft consensus algorithm.
//
// "Pure" means the package has no goroutines, clocks, network or disk. A
// driver owns a *Raft and feeds it logical clock ticks (Tick), messages from
// peers (Step) and client proposals (Propose). After each input the driver
// collects a Ready, which lists everything the outside world must do:
//
//  1. persist HardState and Entries (fsync),
//  2. send Messages,
//  3. apply CommittedEntries to the state machine,
//
// in exactly that order, then calls Advance. Because all inputs are explicit,
// a simulator can run many nodes in one goroutine with a seeded random source
// and reproduce any execution from its seed.
//
// The rules implemented here follow Figure 2 of the extended Raft paper
// (Ongaro and Ousterhout) and, for the optional extensions, Ongaro's PhD
// thesis.
package raft

import (
	"errors"
	"fmt"
	"slices"
)

// NodeID identifies a server. Zero is reserved for "nobody".
type NodeID uint64

// None is the zero NodeID, meaning "no node" (no vote, no known leader).
const None NodeID = 0

func (id NodeID) String() string {
	if id == None {
		return "none"
	}
	return fmt.Sprintf("n%d", uint64(id))
}

// StateType is the role a server currently plays.
type StateType uint8

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
	StatePreCandidate
)

var stateNames = [...]string{"follower", "candidate", "leader", "precandidate"}

func (s StateType) String() string {
	if int(s) < len(stateNames) {
		return stateNames[s]
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

// EntryType distinguishes ordinary commands from configuration changes.
type EntryType uint8

const (
	// EntryNormal carries an opaque state machine command. A normal entry
	// with nil Data is a no-op, appended by every new leader.
	EntryNormal EntryType = iota
	// EntryConfChange carries an encoded configuration change.
	EntryConfChange
)

// Entry is one slot of the replicated log.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

func (e Entry) String() string {
	return fmt.Sprintf("%d/%d(%dB)", e.Index, e.Term, len(e.Data))
}

// HardState is the state that must be on stable storage before any message
// that depends on it is sent (Figure 2, "Persistent state on all servers").
// Commit is persisted as well so a restarted node can re-apply quickly; it is
// safe for it to lag behind the in-memory value.
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// IsEmpty reports whether hs is the zero value.
func (hs HardState) IsEmpty() bool { return hs == HardState{} }

// SnapshotMeta describes a snapshot: the state machine state after applying
// every entry up to and including Index, whose term is Term.
type SnapshotMeta struct {
	Index uint64
	Term  uint64
	// Voters and Learners are the cluster configuration as of Index.
	Voters   []NodeID
	Learners []NodeID
}

// Conf returns the configuration recorded in the snapshot.
func (m SnapshotMeta) Conf() ConfState {
	return ConfState{Voters: slices.Clone(m.Voters), Learners: slices.Clone(m.Learners)}
}

// Snapshot is a state machine snapshot with its metadata. Data is opaque to
// the core.
type Snapshot struct {
	Meta SnapshotMeta
	Data []byte
}

// SoftState is volatile state that is useful to observe but never persisted.
type SoftState struct {
	Lead  NodeID
	State StateType
}

// MessageType enumerates the Raft RPCs. Requests and responses are separate
// one-way messages so the transport can be fully asynchronous.
type MessageType uint8

const (
	// MsgVote is RequestVote. Index/LogTerm are the candidate's last log
	// index and term.
	MsgVote MessageType = iota
	MsgVoteResp
	// MsgPreVote is a PreVote request (thesis §9.6). Term is the term the
	// sender would campaign in; the sender has not incremented its own term.
	MsgPreVote
	MsgPreVoteResp
	// MsgApp is AppendEntries. Index/LogTerm are prevLogIndex/prevLogTerm.
	// An MsgApp without entries doubles as the leader's heartbeat.
	MsgApp
	// MsgAppResp answers MsgApp. On success Index is the highest index the
	// follower now knows matches the leader. On rejection Index echoes the
	// rejected prevLogIndex and ConflictIndex/ConflictTerm carry the hint
	// used for fast backtracking.
	MsgAppResp
	// MsgSnap is one chunk of InstallSnapshot (Figure 13). SnapMeta
	// identifies the snapshot, Offset is where Chunk starts in its data and
	// Done marks the last chunk.
	MsgSnap
	// MsgSnapResp acknowledges a chunk: Index is the snapshot index and
	// Offset the number of bytes the follower now holds. Once the follower
	// installs the snapshot it answers with an MsgAppResp instead.
	MsgSnapResp
	// MsgTimeoutNow tells the receiver to start an election immediately
	// (leadership transfer, thesis §3.10).
	MsgTimeoutNow
)

var msgNames = [...]string{
	"MsgVote", "MsgVoteResp", "MsgPreVote", "MsgPreVoteResp",
	"MsgApp", "MsgAppResp", "MsgSnap", "MsgSnapResp", "MsgTimeoutNow",
}

func (t MessageType) String() string {
	if int(t) < len(msgNames) {
		return msgNames[t]
	}
	return fmt.Sprintf("msg(%d)", uint8(t))
}

// IsResponse reports whether t is a response type.
func (t MessageType) IsResponse() bool {
	switch t {
	case MsgVoteResp, MsgPreVoteResp, MsgAppResp, MsgSnapResp:
		return true
	}
	return false
}

// Message is a Raft RPC between two servers. Only the fields relevant to a
// given Type are set; see the comments on each MessageType.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	Term uint64

	Index   uint64
	LogTerm uint64
	Entries []Entry
	Commit  uint64
	Reject  bool

	// ConflictIndex and ConflictTerm form the rejection hint of MsgAppResp
	// (fast log backtracking). ConflictTerm is 0 when the follower's log is
	// shorter than the probed index.
	ConflictIndex uint64
	ConflictTerm  uint64

	// ReadSeq is stamped by the leader on every MsgApp and echoed in the
	// matching MsgAppResp; ReadIndex uses it to confirm leadership.
	ReadSeq uint64

	// Force marks a MsgVote of an election started by leadership transfer:
	// voters grant it even though they recently heard from a leader.
	Force bool

	// InstallSnapshot fields (MsgSnap, MsgSnapResp).
	SnapMeta *SnapshotMeta
	Offset   uint64
	Chunk    []byte
	Done     bool
}

// IsHeartbeat reports whether m is an empty AppendEntries.
func (m Message) IsHeartbeat() bool { return m.Type == MsgApp && len(m.Entries) == 0 }

func (m Message) String() string {
	if m.Type == MsgSnap || m.Type == MsgSnapResp {
		idx := m.Index
		if m.SnapMeta != nil {
			idx = m.SnapMeta.Index
		}
		return fmt.Sprintf("%s %v->%v t%d snap=%d off=%d len=%d done=%v",
			m.Type, m.From, m.To, m.Term, idx, m.Offset, len(m.Chunk), m.Done)
	}
	return fmt.Sprintf("%s %v->%v t%d idx=%d lt=%d n=%d c=%d rej=%v",
		m.Type, m.From, m.To, m.Term, m.Index, m.LogTerm, len(m.Entries), m.Commit, m.Reject)
}

// Ready is the batch of work the driver must perform. See the package
// documentation for the required order.
type Ready struct {
	// SoftState is non-nil when the role or known leader changed.
	SoftState *SoftState
	// HardState is set (non-empty) when it changed and must be persisted.
	HardState HardState
	// Snapshot, if set, was received from the leader. It must be persisted
	// before Entries (which follow it) and restored into the state machine
	// before CommittedEntries are applied. It replaces the whole log.
	Snapshot *Snapshot
	// Entries must be appended to stable storage. Entries[0].Index may be
	// at or below the last stored index; stored entries from that index on
	// are replaced (a follower truncating a conflicting suffix).
	Entries []Entry
	// Messages must be sent after HardState and Entries are durable.
	Messages []Message
	// CommittedEntries must be applied, in order, after persisting.
	CommittedEntries []Entry
	// ReadStates are confirmed linearizable reads (see ReadIndex): each may
	// be served once the state machine has applied its Index.
	ReadStates []ReadState
	// Events describe what happened inside the core, for observability.
	Events []Event
}

// MustSync reports whether rd requires an fsync before sending messages.
func (rd Ready) MustSync() bool {
	return !rd.HardState.IsEmpty() || len(rd.Entries) > 0 || rd.Snapshot != nil
}

// EventType classifies an Event.
type EventType uint8

const (
	// EventStateChange: the role, term or known leader changed.
	EventStateChange EventType = iota
	// EventElectionStart: this node started campaigning (Term is the new
	// term, or the prospective term for a pre-vote).
	EventElectionStart
	// EventVoteGranted: this node granted its vote to Peer.
	EventVoteGranted
	// EventCommit: the commit index advanced to Index.
	EventCommit
	// EventLogTruncate: a conflicting suffix starting at Index was removed.
	EventLogTruncate
	// EventSnapshotTaken: the log was compacted up to Index.
	EventSnapshotTaken
	// EventSnapshotInstalled: a snapshot at Index from leader Peer replaced
	// the log.
	EventSnapshotInstalled
	// EventConfChange: the configuration change Change for node Peer, at
	// log index Index, took effect.
	EventConfChange
	// EventTransferStart: the leader started handing leadership to Peer.
	EventTransferStart
	// EventTransferAbort: the transfer to Peer did not finish in time.
	EventTransferAbort
	// EventCheckQuorumStepDown: the leader stepped down because it had not
	// heard from a majority within an election timeout.
	EventCheckQuorumStepDown
)

var eventNames = [...]string{"StateChange", "ElectionStart", "VoteGranted", "Commit", "LogTruncate",
	"SnapshotTaken", "SnapshotInstalled", "ConfChange", "TransferStart", "TransferAbort", "CheckQuorumStepDown"}

func (t EventType) String() string {
	if int(t) < len(eventNames) {
		return eventNames[t]
	}
	return fmt.Sprintf("event(%d)", uint8(t))
}

// Event is an observable occurrence inside the core.
type Event struct {
	Type    EventType
	Term    uint64
	State   StateType
	Lead    NodeID
	Peer    NodeID
	Index   uint64
	PreVote bool
	Change  ConfChangeType
}

// ProgressState is the leader's replication mode for one follower.
type ProgressState uint8

const (
	// ProgressProbe: the leader does not know where the follower's log
	// matches; it sends at most one AppendEntries per heartbeat interval.
	ProgressProbe ProgressState = iota
	// ProgressReplicate: the follower is caught up to Match; the leader
	// streams entries optimistically, bounded by the inflight window.
	ProgressReplicate
	// ProgressSnapshot: the follower needs entries the leader has compacted
	// away; the leader is sending it a snapshot, one chunk at a time.
	ProgressSnapshot
)

func (s ProgressState) String() string {
	switch s {
	case ProgressReplicate:
		return "replicate"
	case ProgressSnapshot:
		return "snapshot"
	}
	return "probe"
}

// PeerStatus is the leader's view of one follower.
type PeerStatus struct {
	ID       NodeID
	Match    uint64
	Next     uint64
	State    ProgressState
	Inflight int
	Learner  bool
	// RecentActive: the peer answered since the last CheckQuorum round.
	RecentActive bool
	// PendingSnapshot and SnapshotSent describe a snapshot transfer in
	// progress (State == ProgressSnapshot).
	PendingSnapshot uint64
	SnapshotSent    uint64
}

// Status is a read-only snapshot of a node, for tests and dashboards.
type Status struct {
	ID         NodeID
	State      StateType
	Term       uint64
	Vote       NodeID
	Lead       NodeID
	Commit     uint64
	Applied    uint64
	FirstIndex uint64
	LastIndex  uint64
	LastTerm   uint64

	ElectionElapsed           int
	RandomizedElectionTimeout int
	HeartbeatElapsed          int

	// Conf is the configuration in effect, uncommitted changes included.
	Conf           ConfState
	PreVote        bool
	CheckQuorum    bool
	LeadTransferee NodeID

	// Progress is set only on the leader, for every member, ordered by ID.
	Progress []PeerStatus
}

// Errors returned by the core.
var (
	// ErrNotLeader is returned by Propose on a non-leader.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrTransferring is returned by Propose while the leader is handing
	// leadership to another server.
	ErrTransferring = errors.New("raft: leadership transfer in progress")
	// ErrCompacted means the requested index is covered by a snapshot.
	ErrCompacted = errors.New("raft: index compacted")
	// ErrUnavailable means the requested index is beyond the last entry.
	ErrUnavailable = errors.New("raft: index unavailable")
)
