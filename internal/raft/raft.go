package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// Default timing, in ticks. With the driver's 10 ms tick this gives a 50 ms
// heartbeat and an election timeout randomized in [150 ms, 300 ms).
const (
	DefaultElectionTick  = 15
	DefaultHeartbeatTick = 5
	DefaultMaxSizePerMsg = 1 << 20
	// DefaultMaxInflightMsgs is the number of AppendEntries the leader may
	// have outstanding per follower. 1 means stop-and-wait.
	DefaultMaxInflightMsgs = 1
	// DefaultSnapshotChunkSize is the payload size of one InstallSnapshot
	// message.
	DefaultSnapshotChunkSize = 64 << 10
)

// ErrEmptyProposal is returned for a proposal without data; an empty normal
// entry is reserved for the leader's no-op.
var ErrEmptyProposal = errors.New("raft: empty proposal")

// Config configures a Raft node. Fields left zero take the defaults above.
type Config struct {
	// ID is this node's identity. It must not be None.
	ID NodeID
	// Peers is the initial set of voters, used only when neither Snapshot
	// nor a configuration entry in Entries says otherwise. It may be empty
	// for a server that joins an existing cluster: such a server learns
	// the configuration from the leader. (Real nodes write the initial
	// configuration as a ConfBootstrap entry instead; see ConfBootstrap.)
	Peers []NodeID

	// PreVote makes a server check that it could win before it starts an
	// election (thesis §9.6), so that a server rejoining after a partition
	// does not disrupt a working leader. CheckQuorum makes a leader step
	// down when it has not heard from a majority within an election
	// timeout (thesis §6.2), and makes followers that heard from a leader
	// within the minimum election timeout ignore vote requests (§4.2.3).
	// Both can be changed at runtime with SetPreVote and SetCheckQuorum.
	PreVote     bool
	CheckQuorum bool

	// ElectionTick is the minimum election timeout; the actual timeout is
	// randomized in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the leader's heartbeat interval.
	HeartbeatTick int

	// HardState, Snapshot and Entries restore persisted state after a
	// restart. Entries must be contiguous and start right after the
	// snapshot (at index 1 without one). The driver restores the state
	// machine from Snapshot itself.
	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry

	// MaxSizePerMsg caps the payload bytes of one AppendEntries.
	MaxSizePerMsg uint64
	// MaxInflightMsgs caps unacknowledged AppendEntries per follower.
	MaxInflightMsgs int
	// SnapshotChunkSize is the payload size of one InstallSnapshot chunk.
	SnapshotChunkSize uint64

	// Rand drives election timeout randomization. Simulations pass a seeded
	// source; if nil a source derived from ID is used.
	Rand *rand.Rand
	// DisableEvents turns off Ready.Events (saves allocations in benchmarks).
	DisableEvents bool
}

// Raft is one server's consensus state. It is not safe for concurrent use;
// the driver calls every method from a single goroutine.
type Raft struct {
	id    NodeID
	term  uint64
	vote  NodeID
	lead  NodeID
	state StateType

	log *raftLog

	// voters and learners hold the configuration in effect (conf()),
	// sorted so that every loop over peers is deterministic. confBase is
	// the configuration before the first configuration entry in the log
	// (from the snapshot, or Config.Peers), and confPoints the changes in
	// the log after it.
	voters     []NodeID
	learners   []NodeID
	confBase   ConfState
	confPoints []confPoint
	// pendingConfIndex is the index of the last configuration change a
	// leader appended (or its last index at election); no other change may
	// be proposed until it commits.
	pendingConfIndex uint64

	prs   map[NodeID]*progress
	votes map[NodeID]bool

	preVote     bool
	checkQuorum bool
	// leadTransferee is the server a leader is handing leadership to.
	leadTransferee  NodeID
	transferElapsed int

	msgs   []Message
	events []Event

	electionElapsed           int
	heartbeatElapsed          int
	electionTimeout           int
	heartbeatTimeout          int
	randomizedElectionTimeout int

	// snapshot is the latest snapshot, sent to followers that need
	// compacted entries. pendingInstall is a snapshot received from the
	// leader that the next Ready hands to the driver. snapRecv collects
	// the chunks of a snapshot being received.
	snapshot       *Snapshot
	pendingInstall *Snapshot
	snapRecv       *Snapshot

	rng         *rand.Rand
	maxMsgSize  uint64
	maxInflight int
	chunkSize   uint64
	emitEvents  bool
	readSeq     uint64
	// Pending linearizable reads (readindex.go).
	readWaiting   []uint64
	readQueue     []readRequest
	readFlush     bool
	readStates    []ReadState
	prevHard      HardState
	prevSoft      SoftState
	lastNotedTerm uint64
	lastNoted     SoftState
}

// New creates a Raft node from cfg.
func New(cfg Config) (*Raft, error) {
	if cfg.ID == None {
		return nil, errors.New("raft: config ID must not be zero")
	}
	voters := slices.Clone(cfg.Peers)
	slices.Sort(voters)
	voters = slices.Compact(voters)
	if slices.Contains(voters, None) {
		return nil, errors.New("raft: peers must not contain the zero ID")
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = DefaultElectionTick
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = DefaultHeartbeatTick
	}
	if cfg.HeartbeatTick >= cfg.ElectionTick {
		return nil, fmt.Errorf("raft: heartbeat tick %d must be below election tick %d", cfg.HeartbeatTick, cfg.ElectionTick)
	}
	if cfg.MaxSizePerMsg == 0 {
		cfg.MaxSizePerMsg = DefaultMaxSizePerMsg
	}
	if cfg.MaxInflightMsgs == 0 {
		cfg.MaxInflightMsgs = DefaultMaxInflightMsgs
	}
	if cfg.SnapshotChunkSize == 0 {
		cfg.SnapshotChunkSize = DefaultSnapshotChunkSize
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(uint64(cfg.ID), 0x5eed))
	}

	var snapIndex, snapTerm uint64
	if cfg.Snapshot != nil {
		snapIndex, snapTerm = cfg.Snapshot.Meta.Index, cfg.Snapshot.Meta.Term
	}
	lg, err := newLog(snapIndex, snapTerm, cfg.Entries, cfg.HardState.Commit)
	if err != nil {
		return nil, err
	}
	r := &Raft{
		id:               cfg.ID,
		term:             cfg.HardState.Term,
		vote:             cfg.HardState.Vote,
		log:              lg,
		confBase:         ConfState{Voters: voters},
		prs:              make(map[NodeID]*progress, len(voters)),
		preVote:          cfg.PreVote,
		checkQuorum:      cfg.CheckQuorum,
		electionTimeout:  cfg.ElectionTick,
		heartbeatTimeout: cfg.HeartbeatTick,
		rng:              cfg.Rand,
		maxMsgSize:       cfg.MaxSizePerMsg,
		maxInflight:      cfg.MaxInflightMsgs,
		chunkSize:        cfg.SnapshotChunkSize,
		emitEvents:       !cfg.DisableEvents,
		snapshot:         cfg.Snapshot,
	}
	if lt := lg.lastTerm(); lt > r.term {
		return nil, fmt.Errorf("raft: last log term %d above hard state term %d", lt, r.term)
	}
	if cfg.Snapshot != nil {
		r.confBase = cfg.Snapshot.Meta.Conf()
	}
	r.rebuildConf(lg.firstIndex())
	r.prevHard = r.hardState()
	r.becomeFollower(r.term, None)
	r.prevSoft = r.softState()
	r.lastNoted, r.lastNotedTerm = r.prevSoft, r.term
	return r, nil
}

// ID returns this node's ID.
func (r *Raft) ID() NodeID { return r.id }

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() {
	if r.state == StateLeader {
		r.tickHeartbeat()
	} else {
		r.tickElection()
	}
}

// Step processes one message from a peer.
func (r *Raft) Step(m Message) error {
	if m.To != r.id {
		return fmt.Errorf("raft: message for %v delivered to %v", m.To, r.id)
	}
	if m.From == r.id || m.From == None {
		return fmt.Errorf("raft: bad sender %v", m.From)
	}

	// Figure 2, "Rules for all servers": a higher term makes us a follower.
	switch {
	case m.Term > r.term:
		if m.Type == MsgVote && r.checkQuorum && !m.Force && r.inLease() {
			// §4.2.3: while we hear from a leader, a vote request (say from
			// a removed server) must not depose it. Ignoring is like losing
			// the message.
			return nil
		}
		if m.Type == MsgPreVote || (m.Type == MsgPreVoteResp && !m.Reject) {
			// Pre-vote traffic carries a prospective term; adopting it
			// would defeat the purpose of the pre-vote.
			break
		}
		lead := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		r.becomeFollower(m.Term, lead)
	case m.Term < r.term:
		// A stale sender. Tell requesters our term so they step down;
		// stale responses are dropped.
		switch m.Type {
		case MsgApp, MsgSnap:
			r.send(Message{To: m.From, Type: MsgAppResp, Reject: true, Index: m.Index})
		case MsgVote, MsgPreVote:
			r.send(Message{To: m.From, Type: voteRespType(m.Type), Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgVote, MsgPreVote:
		r.handleVoteRequest(m)
		return nil
	}

	switch r.state {
	case StateFollower:
		r.stepFollower(m)
	case StateCandidate, StatePreCandidate:
		r.stepCandidate(m)
	case StateLeader:
		r.stepLeader(m)
	}
	return nil
}

func (r *Raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp, MsgSnap:
		r.electionElapsed = 0
		if r.lead != m.From {
			r.lead = m.From
			r.noteState()
		}
		if m.Type == MsgApp {
			r.handleAppend(m)
		} else {
			r.handleSnapshot(m)
		}
	case MsgTimeoutNow:
		// The leader is handing over leadership: campaign right away,
		// without a pre-vote, and ask voters to ignore their lease.
		if r.promotable() {
			r.campaign(true)
		}
	}
}

// inLease reports whether this server heard from a leader within the
// minimum election timeout (a leader is always in its own lease).
func (r *Raft) inLease() bool {
	return r.lead != None && r.electionElapsed < r.electionTimeout
}

func (r *Raft) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp, MsgSnap:
		// Another server won this term (Figure 2, "Candidates").
		r.becomeFollower(m.Term, m.From)
		r.stepFollower(m)
	case MsgVoteResp:
		if r.state == StateCandidate {
			r.handleVoteResp(m)
		}
	case MsgPreVoteResp:
		if r.state == StatePreCandidate {
			r.handleVoteResp(m)
		}
	}
}

func (r *Raft) stepLeader(m Message) {
	switch m.Type {
	case MsgAppResp:
		r.handleAppendResp(m)
	case MsgSnapResp:
		r.handleSnapshotResp(m)
	}
}

// Propose appends a command to the log if this node is the leader. It
// returns the index and term the entry was assigned; the entry is committed
// once it appears in Ready.CommittedEntries with that term.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	return r.ProposeBatch([][]byte{data})
}

// ProposeBatch appends several commands as consecutive entries and sends
// them to the followers together, in one AppendEntries per follower
// (split only by MaxSizePerMsg). It returns the index of the first entry
// and the term; the i-th command is at first+i. Either every command is
// appended or none is.
func (r *Raft) ProposeBatch(data [][]byte) (first, term uint64, err error) {
	if r.state != StateLeader {
		return 0, 0, ErrNotLeader
	}
	if len(data) == 0 {
		return 0, 0, ErrEmptyProposal
	}
	for _, d := range data {
		if len(d) == 0 {
			return 0, 0, ErrEmptyProposal
		}
	}
	if r.leadTransferee != None {
		return 0, 0, ErrTransferring
	}
	es := make([]Entry, len(data))
	for i, d := range data {
		es[i] = Entry{Type: EntryNormal, Data: d}
	}
	first = r.log.lastIndex() + 1
	r.appendEntries(es...)
	r.bcastAppend()
	return first, r.term, nil
}

// HasReady reports whether Ready would return any work.
func (r *Raft) HasReady() bool {
	return r.softState() != r.prevSoft ||
		r.hardState() != r.prevHard ||
		r.log.hasUnstable() ||
		r.log.hasNextCommitted() ||
		r.pendingInstall != nil ||
		r.readFlush ||
		len(r.readStates) > 0 ||
		len(r.msgs) > 0 ||
		len(r.events) > 0
}

// Ready returns the pending work. The caller must handle it (persist, send,
// apply) and call Advance before calling Step, Tick, Propose or Ready again.
func (r *Raft) Ready() Ready {
	r.flushReads()
	rd := Ready{
		Entries:          r.log.unstableEntries(),
		CommittedEntries: r.log.nextCommitted(),
		Messages:         r.msgs,
		Events:           r.events,
		Snapshot:         r.pendingInstall,
		ReadStates:       r.readStates,
	}
	r.pendingInstall = nil
	r.readStates = nil
	if ss := r.softState(); ss != r.prevSoft {
		rd.SoftState = &ss
		r.prevSoft = ss
	}
	if hs := r.hardState(); hs != r.prevHard {
		rd.HardState = hs
		r.prevHard = hs
	}
	r.msgs = nil
	r.events = nil
	return rd
}

// Advance acknowledges that rd was fully handled.
func (r *Raft) Advance(rd Ready) {
	if n := len(rd.Entries); n > 0 {
		e := rd.Entries[n-1]
		r.log.stableTo(e.Index, e.Term)
	}
	if n := len(rd.CommittedEntries); n > 0 {
		r.log.appliedTo(rd.CommittedEntries[n-1].Index)
	}
}

// Status returns a snapshot of the node's state.
func (r *Raft) Status() Status {
	s := Status{
		ID:                        r.id,
		State:                     r.state,
		Term:                      r.term,
		Vote:                      r.vote,
		Lead:                      r.lead,
		Commit:                    r.log.committed,
		Applied:                   r.log.applied,
		FirstIndex:                r.log.firstIndex(),
		LastIndex:                 r.log.lastIndex(),
		LastTerm:                  r.log.lastTerm(),
		ElectionElapsed:           r.electionElapsed,
		RandomizedElectionTimeout: r.randomizedElectionTimeout,
		HeartbeatElapsed:          r.heartbeatElapsed,
		Conf:                      r.conf().Clone(),
		PreVote:                   r.preVote,
		CheckQuorum:               r.checkQuorum,
		LeadTransferee:            r.leadTransferee,
	}
	if r.state == StateLeader {
		for _, id := range r.members() {
			pr := r.prs[id]
			ps := PeerStatus{ID: id, Match: pr.match, Next: pr.next, State: pr.state, Inflight: pr.inflight.count,
				Learner: slices.Contains(r.learners, id), RecentActive: pr.recentActive}
			if pr.state == ProgressSnapshot {
				ps.PendingSnapshot, ps.SnapshotSent = pr.pendingSnapshot, pr.snapOffset
			}
			s.Progress = append(s.Progress, ps)
		}
	}
	return s
}

// Term returns the term of the entry at index i.
func (r *Raft) Term(i uint64) (uint64, error) { return r.log.term(i) }

// Entries returns a copy of the log entries in [lo, hi).
func (r *Raft) Entries(lo, hi uint64) ([]Entry, error) {
	if lo <= r.log.snapIndex {
		return nil, ErrCompacted
	}
	if hi > r.log.lastIndex()+1 || lo > hi {
		return nil, ErrUnavailable
	}
	return r.log.slice(lo, hi, 0), nil
}

// CurrentTerm returns the node's current term.
func (r *Raft) CurrentTerm() uint64 { return r.term }

// LastIndex returns the index of the last log entry.
func (r *Raft) LastIndex() uint64 { return r.log.lastIndex() }

// Voters returns the current voter IDs in ascending order.
func (r *Raft) Voters() []NodeID { return slices.Clone(r.voters) }

// SetPreVote turns PreVote on or off.
func (r *Raft) SetPreVote(on bool) { r.preVote = on }

// SetCheckQuorum turns CheckQuorum on or off.
func (r *Raft) SetCheckQuorum(on bool) { r.checkQuorum = on }

func (r *Raft) hardState() HardState {
	return HardState{Term: r.term, Vote: r.vote, Commit: r.log.committed}
}

func (r *Raft) softState() SoftState { return SoftState{Lead: r.lead, State: r.state} }

func (r *Raft) quorum() int { return len(r.voters)/2 + 1 }

// send queues m for the driver, stamping sender and term.
func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

func (r *Raft) event(e Event) {
	if r.emitEvents {
		if e.Term == 0 {
			e.Term = r.term
		}
		r.events = append(r.events, e)
	}
}

// noteState emits a StateChange event when role, term or leader changed.
func (r *Raft) noteState() {
	ss := r.softState()
	if ss == r.lastNoted && r.term == r.lastNotedTerm {
		return
	}
	r.lastNoted, r.lastNotedTerm = ss, r.term
	r.event(Event{Type: EventStateChange, State: r.state, Lead: r.lead})
}

func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rng.IntN(r.electionTimeout)
}

func (r *Raft) becomeFollower(term uint64, lead NodeID) {
	wasLeader := r.state == StateLeader
	if term > r.term {
		r.term = term
		r.vote = None
	}
	if wasLeader {
		r.dropReads()
	}
	r.leadTransferee = None
	r.state = StateFollower
	r.lead = lead
	r.votes = nil
	// Restart the election timer when we hear from a leader, and when
	// leaving leadership (the leader's counter measures something else).
	// Discovering a higher term from a candidate we did not vote for does
	// not restart it, so an up-to-date server is not kept from campaigning.
	if lead != None || wasLeader || r.randomizedElectionTimeout == 0 {
		r.electionElapsed = 0
		r.resetRandomizedElectionTimeout()
	}
	r.noteState()
}

// becomePreCandidate starts a pre-vote: the term and vote stay as they
// are, so a pre-vote that fails leaves no trace.
func (r *Raft) becomePreCandidate() {
	if r.state == StateLeader {
		panic("raft: leader cannot become pre-candidate")
	}
	r.state = StatePreCandidate
	r.lead = None
	r.votes = make(map[NodeID]bool, len(r.voters))
	r.electionElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.noteState()
}

func (r *Raft) becomeCandidate() {
	if r.state == StateLeader {
		panic("raft: leader cannot become candidate")
	}
	r.term++
	r.vote = r.id
	r.state = StateCandidate
	r.lead = None
	r.votes = make(map[NodeID]bool, len(r.voters))
	r.electionElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.noteState()
}

func (r *Raft) becomeLeader() {
	if r.state != StateCandidate {
		panic(fmt.Sprintf("raft: %v cannot become leader from %v", r.id, r.state))
	}
	r.state = StateLeader
	r.lead = r.id
	r.votes = nil
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.leadTransferee = None
	last := r.log.lastIndex()
	clear(r.prs)
	for _, id := range append(r.members(), r.id) {
		r.prs[id] = newProgress(last+1, r.maxInflight)
	}
	r.prs[r.id].match = last
	// Any configuration change in the log may still be uncommitted.
	r.pendingConfIndex = last
	r.noteState()
	// A new leader commits an entry from its own term right away so that
	// earlier entries become committed (Figure 8) and reads can be served.
	r.appendEntries(Entry{Type: EntryNormal})
	r.bcastAppend()
}

// appendEntries assigns term and index to es and appends them to the
// leader's log.
func (r *Raft) appendEntries(es ...Entry) {
	li := r.log.lastIndex()
	for i := range es {
		es[i].Term = r.term
		es[i].Index = li + 1 + uint64(i)
	}
	r.log.append(es...)
	for _, e := range es {
		if e.Type == EntryConfChange {
			// The new configuration applies as soon as it is in the log.
			r.noteConfEntry(e)
			r.setConf(r.conf())
			r.pendingConfIndex = e.Index
		}
	}
	r.prs[r.id].maybeUpdate(r.log.lastIndex())
	r.maybeCommit()
}

func voteRespType(t MessageType) MessageType {
	if t == MsgPreVote {
		return MsgPreVoteResp
	}
	return MsgVoteResp
}
