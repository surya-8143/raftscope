package gateway

import (
	"strings"
	"time"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
)

// The types in this file are the gateway's JSON API, documented in
// docs/API.md. Times are Unix milliseconds.

// Message is one WebSocket message, and one line of a recording. Type
// says which of the other fields are set.
type Message struct {
	Type string  `json:"type"`
	T    float64 `json:"t"`

	Cluster  *ClusterView   `json:"cluster,omitempty"`  // hello, status
	Events   []Event        `json:"events,omitempty"`   // events
	Action   *Action        `json:"action,omitempty"`   // action
	Scenario *ScenarioState `json:"scenario,omitempty"` // hello, scenario
	Bench    *BenchUpdate   `json:"bench,omitempty"`    // bench
	Dropped  int64          `json:"dropped,omitempty"`  // overflow
	Error    string         `json:"error,omitempty"`    // error
	// Recording names the recording in progress (hello).
	Recording string `json:"recording,omitempty"`
	// Version is the format version (hello).
	Version int `json:"version,omitempty"`
}

// Message types.
const (
	MsgHello    = "hello"
	MsgStatus   = "status"
	MsgEvents   = "events"
	MsgAction   = "action"
	MsgScenario = "scenario"
	MsgBench    = "bench"
	MsgOverflow = "overflow"
	MsgError    = "error"
)

// FormatVersion is the version of the message format, in hello messages
// and at the start of every recording.
const FormatVersion = 1

func unixMilli(t time.Time) float64 { return float64(t.UnixNano()) / 1e6 }

// ClusterView is everything known about the cluster at one moment.
type ClusterView struct {
	Nodes []NodeView `json:"nodes"`
	// Leader is the leader with the highest term among the nodes that
	// answered, and Term its term (0 if none).
	Leader uint64 `json:"leader"`
	Term   uint64 `json:"term"`
	Config Config `json:"config"`
	// Network is the fault injection the gateway keeps in place.
	Network Network `json:"network"`
	// Managed: the gateway runs the node processes, so it can kill,
	// restart, wipe and add them.
	Managed bool `json:"managed"`
}

// NodeView is one server.
type NodeView struct {
	ID   uint64 `json:"id"`
	Addr string `json:"addr"`
	// Running: the process is running (managed clusters only).
	Running bool `json:"running"`
	PID     int  `json:"pid,omitempty"`
	// Reachable: the node answered its last status request.
	Reachable bool `json:"reachable"`
	// Status is the node's last answer, possibly from before it stopped
	// answering (see StatusAge).
	Status *NodeStatus `json:"status,omitempty"`
	// StatusAge is how old Status is, in milliseconds.
	StatusAge float64 `json:"status_age_ms,omitempty"`
}

// NodeStatus is what a node reports about itself.
type NodeStatus struct {
	ID                 uint64            `json:"id"`
	Role               string            `json:"role"`
	Term               uint64            `json:"term"`
	Vote               uint64            `json:"vote"`
	Leader             uint64            `json:"leader"`
	Commit             uint64            `json:"commit"`
	Applied            uint64            `json:"applied"`
	FirstIndex         uint64            `json:"first_index"`
	LastIndex          uint64            `json:"last_index"`
	LastTerm           uint64            `json:"last_term"`
	SnapshotIndex      uint64            `json:"snapshot_index"`
	Voters             []uint64          `json:"voters"`
	Learners           []uint64          `json:"learners"`
	PreVote            bool              `json:"pre_vote"`
	CheckQuorum        bool              `json:"check_quorum"`
	LeadTransferee     uint64            `json:"lead_transferee,omitempty"`
	TimeDilation       uint32            `json:"time_dilation"`
	TickMicros         uint32            `json:"tick_us"`
	ElectionElapsed    uint32            `json:"election_elapsed"`
	ElectionTimeout    uint32            `json:"election_timeout"`
	HeartbeatElapsed   uint32            `json:"heartbeat_elapsed"`
	Progress           []Progress        `json:"progress,omitempty"`
	Log                []LogEntry        `json:"log"`
	Keys               uint64            `json:"keys"`
	SnapshotsTaken     uint64            `json:"snapshots_taken"`
	SnapshotsInstalled uint64            `json:"snapshots_installed"`
	EventsDropped      uint64            `json:"events_dropped"`
	MessagesDropped    uint64            `json:"messages_dropped"`
	Members            map[uint64]string `json:"members"`
	LinkRules          []LinkRule        `json:"link_rules,omitempty"`
}

// Progress is the leader's view of one member.
type Progress struct {
	ID              uint64 `json:"id"`
	Match           uint64 `json:"match"`
	Next            uint64 `json:"next"`
	State           string `json:"state"`
	Inflight        uint32 `json:"inflight"`
	Learner         bool   `json:"learner,omitempty"`
	RecentActive    bool   `json:"recent_active"`
	PendingSnapshot uint64 `json:"pending_snapshot,omitempty"`
	SnapshotSent    uint64 `json:"snapshot_sent,omitempty"`
}

// LogEntry is one entry of a node's log tail.
type LogEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Conf    bool   `json:"conf,omitempty"`
	Summary string `json:"summary"`
}

// LinkRule is fault injection on the messages one node sends to another.
// In a node's status, From is the node itself.
type LinkRule struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
	// Block drops every message from From to To; BlockIn (in a node's
	// status only) drops every message From receives from To.
	Block            bool    `json:"block,omitempty"`
	BlockIn          bool    `json:"block_in,omitempty"`
	DropPercent      float64 `json:"drop_percent,omitempty"`
	DuplicatePercent float64 `json:"duplicate_percent,omitempty"`
	DelayMs          uint32  `json:"delay_ms,omitempty"`
	JitterMs         uint32  `json:"jitter_ms,omitempty"`
	ReorderPercent   float64 `json:"reorder_percent,omitempty"`
}

func (r LinkRule) zero() bool {
	r.From, r.To = 0, 0
	return r == LinkRule{}
}

// Config is the cluster-wide runtime configuration.
type Config struct {
	TimeDilation uint32 `json:"time_dilation"`
	PreVote      bool   `json:"pre_vote"`
	CheckQuorum  bool   `json:"check_quorum"`
}

// ConfigUpdate changes some of the configuration.
type ConfigUpdate struct {
	TimeDilation *uint32 `json:"time_dilation,omitempty"`
	PreVote      *bool   `json:"pre_vote,omitempty"`
	CheckQuorum  *bool   `json:"check_quorum,omitempty"`
}

// Network is the fault injection the gateway keeps in place: a partition
// into groups, and rules on single directed links. It is applied again to
// every node that restarts.
type Network struct {
	// Groups partitions the cluster: nodes in different groups cannot
	// exchange messages. Nodes not listed form one more group together.
	Groups [][]uint64 `json:"groups,omitempty"`
	// Links are faults on single directed links.
	Links []LinkRule `json:"links,omitempty"`
}

// Event is something that happened on a node.
type Event struct {
	Seq     uint64  `json:"seq"`
	T       float64 `json:"t"`
	Node    uint64  `json:"node"`
	Type    string  `json:"type"`
	Term    uint64  `json:"term,omitempty"`
	Role    string  `json:"role,omitempty"`
	Leader  uint64  `json:"leader,omitempty"`
	From    uint64  `json:"from,omitempty"`
	To      uint64  `json:"to,omitempty"`
	Peer    uint64  `json:"peer,omitempty"`
	Index   uint64  `json:"index,omitempty"`
	LogTerm uint64  `json:"log_term,omitempty"`
	Commit  uint64  `json:"commit,omitempty"`
	Offset  uint64  `json:"offset,omitempty"`
	// Count is how many events this one stands for, when several were
	// merged (heartbeats at normal speed, or a burst of appends).
	Count   uint32 `json:"count,omitempty"`
	Reject  bool   `json:"reject,omitempty"`
	PreVote bool   `json:"pre_vote,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

// Action is something done to the cluster through the gateway: by a user,
// a scenario or the gateway itself.
type Action struct {
	Kind   string `json:"kind"`
	Node   uint64 `json:"node,omitempty"`
	Detail string `json:"detail"`
	// Source is "api", "scenario" or "gateway".
	Source string `json:"source"`
	OK     bool   `json:"ok"`
	Error  string `json:"error,omitempty"`
	// LatencyMs is how long it took (KV requests).
	LatencyMs float64 `json:"latency_ms,omitempty"`
}

func lowerEnum(s, prefix string) string { return strings.ToLower(strings.TrimPrefix(s, prefix)) }

func roleName(r adminv1.Role) string { return lowerEnum(r.String(), "ROLE_") }

func eventFromProto(e *adminv1.Event) Event {
	ev := Event{
		Seq: e.GetSeq(), T: float64(e.GetUnixNanos()) / 1e6, Node: e.GetNode(),
		Type: lowerEnum(e.GetType().String(), "EVENT_TYPE_"),
		Term: e.GetTerm(), Leader: e.GetLeader(), From: e.GetFrom(), To: e.GetTo(), Peer: e.GetPeer(),
		Index: e.GetIndex(), LogTerm: e.GetLogTerm(), Commit: e.GetCommit(), Offset: e.GetOffset(),
		Count: e.GetCount(), Reject: e.GetReject(), PreVote: e.GetPreVote(), Detail: e.GetDetail(),
	}
	if e.GetRole() != adminv1.Role_ROLE_UNSPECIFIED {
		ev.Role = roleName(e.GetRole())
	}
	return ev
}

func linkRuleFromProto(from uint64, r *adminv1.LinkRule) LinkRule {
	return LinkRule{
		From: from, To: r.GetPeer(), Block: r.GetBlock(), BlockIn: r.GetBlockIn(),
		DropPercent: r.GetDropPercent(), DuplicatePercent: r.GetDuplicatePercent(),
		DelayMs: r.GetDelayMs(), JitterMs: r.GetJitterMs(), ReorderPercent: r.GetReorderPercent(),
	}
}

func statusFromProto(s *adminv1.NodeStatus) *NodeStatus {
	ns := &NodeStatus{
		ID: s.GetId(), Role: roleName(s.GetRole()), Term: s.GetTerm(), Vote: s.GetVote(), Leader: s.GetLeader(),
		Commit: s.GetCommit(), Applied: s.GetApplied(), FirstIndex: s.GetFirstIndex(), LastIndex: s.GetLastIndex(),
		LastTerm: s.GetLastTerm(), SnapshotIndex: s.GetSnapshotIndex(),
		Voters: nonNilIDs(s.GetVoters()), Learners: nonNilIDs(s.GetLearners()),
		PreVote: s.GetPreVote(), CheckQuorum: s.GetCheckQuorum(), LeadTransferee: s.GetLeadTransferee(),
		TimeDilation: s.GetTimeDilation(), TickMicros: s.GetTickMicros(),
		ElectionElapsed: s.GetElectionElapsed(), ElectionTimeout: s.GetElectionTimeout(), HeartbeatElapsed: s.GetHeartbeatElapsed(),
		Keys: s.GetKeys(), SnapshotsTaken: s.GetSnapshotsTaken(), SnapshotsInstalled: s.GetSnapshotsInstalled(),
		EventsDropped: s.GetEventsDropped(), MessagesDropped: s.GetMessagesDropped(),
		Members: s.GetMembers(), Log: []LogEntry{},
	}
	if ns.Members == nil {
		ns.Members = map[uint64]string{}
	}
	for _, p := range s.GetProgress() {
		ns.Progress = append(ns.Progress, Progress{
			ID: p.GetId(), Match: p.GetMatch(), Next: p.GetNext(), State: lowerEnum(p.GetState().String(), "PROGRESS_STATE_"),
			Inflight: p.GetInflight(), Learner: p.GetLearner(), RecentActive: p.GetRecentActive(),
			PendingSnapshot: p.GetPendingSnapshot(), SnapshotSent: p.GetSnapshotSent(),
		})
	}
	for _, e := range s.GetLogTail() {
		ns.Log = append(ns.Log, LogEntry{Index: e.GetIndex(), Term: e.GetTerm(), Conf: e.GetConf(), Summary: e.GetSummary()})
	}
	for _, r := range s.GetLinkRules() {
		ns.LinkRules = append(ns.LinkRules, linkRuleFromProto(s.GetId(), r))
	}
	return ns
}

func nonNilIDs(ids []uint64) []uint64 {
	if ids == nil {
		return []uint64{}
	}
	return ids
}
