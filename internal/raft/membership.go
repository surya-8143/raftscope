package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// Membership changes, one server at a time (thesis §4.1, §4.2):
//
//   - A configuration takes effect on a server as soon as its entry is in
//     the server's log, committed or not. If the entry is later removed by
//     a conflicting append, the server goes back to the latest
//     configuration still in its log.
//   - A leader appends at most one configuration change at a time, and
//     only after it has committed an entry of its own term (the fix for
//     the single-server change bug Ongaro described in 2015).
//   - New servers join as learners: they receive the log but do not vote
//     or count toward a quorum until they are promoted to voters.
//   - A leader that removes itself keeps leading, without counting its own
//     vote, until the change commits; then it steps down.

var (
	// ErrConfChangePending: a configuration change is still uncommitted,
	// or the leader has not yet committed an entry in its term. Retry.
	ErrConfChangePending = errors.New("raft: a configuration change is already in progress")
	// ErrInvalidConfChange: the change does not apply to the current
	// configuration.
	ErrInvalidConfChange = errors.New("raft: invalid configuration change")
)

// ConfState is a cluster configuration.
type ConfState struct {
	Voters   []NodeID
	Learners []NodeID
}

// Clone returns a deep copy.
func (cs ConfState) Clone() ConfState {
	return ConfState{Voters: slices.Clone(cs.Voters), Learners: slices.Clone(cs.Learners)}
}

func (cs ConfState) isVoter(id NodeID) bool   { return slices.Contains(cs.Voters, id) }
func (cs ConfState) isLearner(id NodeID) bool { return slices.Contains(cs.Learners, id) }

// ConfChangeType says what a ConfChange does.
type ConfChangeType uint8

const (
	// ConfAddLearner adds a non-voting member.
	ConfAddLearner ConfChangeType = iota
	// ConfAddVoter promotes a learner to voter.
	ConfAddVoter
	// ConfRemoveNode removes a voter or learner.
	ConfRemoveNode
	// ConfBootstrap sets the initial configuration (Voters). The driver of
	// a new cluster writes it as the first log entry, committed, on every
	// initial server; it cannot be proposed.
	ConfBootstrap
)

var confChangeNames = [...]string{"AddLearner", "AddVoter", "RemoveNode", "Bootstrap"}

func (t ConfChangeType) String() string {
	if int(t) < len(confChangeNames) {
		return confChangeNames[t]
	}
	return fmt.Sprintf("confchange(%d)", uint8(t))
}

// ConfChange is the payload of an EntryConfChange entry.
type ConfChange struct {
	Type   ConfChangeType
	NodeID NodeID
	// Voters is the initial configuration of a ConfBootstrap.
	Voters []NodeID
	// Context is opaque to Raft; the driver uses it to carry addresses.
	Context []byte
}

// Marshal encodes cc: type u8 | node u64 | voters uvarint | voter u64... |
// context len uvarint | context.
func (cc ConfChange) Marshal() []byte {
	b := []byte{byte(cc.Type)}
	b = binary.LittleEndian.AppendUint64(b, uint64(cc.NodeID))
	b = binary.AppendUvarint(b, uint64(len(cc.Voters)))
	for _, v := range cc.Voters {
		b = binary.LittleEndian.AppendUint64(b, uint64(v))
	}
	b = binary.AppendUvarint(b, uint64(len(cc.Context)))
	return append(b, cc.Context...)
}

// UnmarshalConfChange decodes a ConfChange made by Marshal.
func UnmarshalConfChange(b []byte) (ConfChange, error) {
	bad := fmt.Errorf("raft: malformed configuration change")
	if len(b) < 9 {
		return ConfChange{}, bad
	}
	cc := ConfChange{Type: ConfChangeType(b[0]), NodeID: NodeID(binary.LittleEndian.Uint64(b[1:9]))}
	b = b[9:]
	n, k := binary.Uvarint(b)
	if k <= 0 || n > uint64(len(b))/8 {
		return ConfChange{}, bad
	}
	b = b[k:]
	for range n {
		cc.Voters = append(cc.Voters, NodeID(binary.LittleEndian.Uint64(b)))
		b = b[8:]
	}
	n, k = binary.Uvarint(b)
	if k <= 0 || n != uint64(len(b)-k) {
		return ConfChange{}, bad
	}
	if n > 0 {
		cc.Context = slices.Clone(b[k:])
	}
	if cc.Type > ConfBootstrap {
		return ConfChange{}, bad
	}
	return cc, nil
}

// Apply returns the configuration after cc, or an error if cc does not
// fit cs.
func (cs ConfState) Apply(cc ConfChange) (ConfState, error) {
	out := cs.Clone()
	id := cc.NodeID
	switch cc.Type {
	case ConfBootstrap:
		v := slices.Clone(cc.Voters)
		slices.Sort(v)
		v = slices.Compact(v)
		if len(v) == 0 || slices.Contains(v, None) {
			return cs, fmt.Errorf("%w: bootstrap with voters %v", ErrInvalidConfChange, cc.Voters)
		}
		return ConfState{Voters: v}, nil
	case ConfAddLearner:
		if id == None || cs.isVoter(id) || cs.isLearner(id) {
			return cs, fmt.Errorf("%w: %v is already a member", ErrInvalidConfChange, id)
		}
		out.Learners = append(out.Learners, id)
		slices.Sort(out.Learners)
	case ConfAddVoter:
		if !cs.isLearner(id) {
			return cs, fmt.Errorf("%w: %v is not a learner; add it as a learner first", ErrInvalidConfChange, id)
		}
		out.Learners = slices.DeleteFunc(out.Learners, func(x NodeID) bool { return x == id })
		out.Voters = append(out.Voters, id)
		slices.Sort(out.Voters)
	case ConfRemoveNode:
		switch {
		case cs.isLearner(id):
			out.Learners = slices.DeleteFunc(out.Learners, func(x NodeID) bool { return x == id })
		case cs.isVoter(id):
			if len(cs.Voters) == 1 {
				return cs, fmt.Errorf("%w: cannot remove the last voter", ErrInvalidConfChange)
			}
			out.Voters = slices.DeleteFunc(out.Voters, func(x NodeID) bool { return x == id })
		default:
			return cs, fmt.Errorf("%w: %v is not a member", ErrInvalidConfChange, id)
		}
	default:
		return cs, fmt.Errorf("%w: unknown type %v", ErrInvalidConfChange, cc.Type)
	}
	return out, nil
}

// confPoint is a configuration that took effect at a log index.
type confPoint struct {
	index uint64
	cs    ConfState
}

// conf returns the configuration in effect: the latest one in the log.
func (r *Raft) conf() ConfState {
	if n := len(r.confPoints); n > 0 {
		return r.confPoints[n-1].cs
	}
	return r.confBase
}

// confAt returns the configuration in effect at index i.
func (r *Raft) confAt(i uint64) ConfState {
	cs := r.confBase
	for _, p := range r.confPoints {
		if p.index > i {
			break
		}
		cs = p.cs
	}
	return cs
}

// rebuildConf recomputes the configuration from the log entries at index
// from and later, after they were appended or replaced.
func (r *Raft) rebuildConf(from uint64) {
	r.confPoints = slices.DeleteFunc(r.confPoints, func(p confPoint) bool { return p.index >= from })
	from = max(from, r.log.firstIndex())
	if from <= r.log.lastIndex() {
		for _, e := range r.log.slice(from, r.log.lastIndex()+1, 0) {
			r.noteConfEntry(e)
		}
	}
	r.setConf(r.conf())
}

// noteConfEntry records the configuration change in e, if it is one. A
// change that does not apply (which a correct leader never appends) is
// ignored.
func (r *Raft) noteConfEntry(e Entry) {
	if e.Type != EntryConfChange {
		return
	}
	cc, err := UnmarshalConfChange(e.Data)
	if err != nil {
		return
	}
	cs, err := r.conf().Apply(cc)
	if err != nil {
		return
	}
	r.confPoints = append(r.confPoints, confPoint{index: e.Index, cs: cs})
	r.event(Event{Type: EventConfChange, Index: e.Index, Peer: cc.NodeID, Change: cc.Type})
}

// setConf switches the node's voter and learner sets to cs and, on a
// leader, starts or stops tracking the progress of changed members.
func (r *Raft) setConf(cs ConfState) {
	r.voters, r.learners = slices.Clone(cs.Voters), slices.Clone(cs.Learners)
	if r.state != StateLeader {
		return
	}
	for _, id := range append(slices.Clone(cs.Voters), cs.Learners...) {
		if _, ok := r.prs[id]; !ok {
			// Probe from the last entry (the configuration change itself),
			// so the new member hears from us right away.
			r.prs[id] = newProgress(r.log.lastIndex(), r.maxInflight)
		}
	}
	for id := range r.prs {
		if id != r.id && !cs.isVoter(id) && !cs.isLearner(id) {
			delete(r.prs, id)
			if r.leadTransferee == id {
				r.abortTransfer()
			}
		}
	}
}

// BootstrapEntry returns the first log entry of a new cluster: a committed
// ConfBootstrap at index 1, term 1, naming the initial voters. Before its
// first start, every initial server stores it together with
// HardState{Term: 1, Commit: 1}. Servers that join later learn the whole
// configuration history from the log (or from a snapshot), which they
// could not do if the initial voters existed only in Config.Peers.
func BootstrapEntry(voters []NodeID, context []byte) Entry {
	v := slices.Clone(voters)
	slices.Sort(v)
	return Entry{Index: 1, Term: 1, Type: EntryConfChange,
		Data: ConfChange{Type: ConfBootstrap, Voters: slices.Compact(v), Context: context}.Marshal()}
}

// BootstrapHardState is the hard state stored with BootstrapEntry.
var BootstrapHardState = HardState{Term: 1, Commit: 1}

// members returns the voters and learners, sorted (a leader replicates to
// all of them).
func (r *Raft) members() []NodeID {
	m := append(slices.Clone(r.voters), r.learners...)
	slices.Sort(m)
	return m
}

// ProposeConfChange appends a configuration change if this node is the
// leader and no other change is in progress. Like Propose, it returns the
// entry's index and term.
func (r *Raft) ProposeConfChange(cc ConfChange) (index, term uint64, err error) {
	if r.state != StateLeader {
		return 0, 0, ErrNotLeader
	}
	if r.leadTransferee != None {
		return 0, 0, ErrTransferring
	}
	if cc.Type == ConfBootstrap {
		return 0, 0, fmt.Errorf("%w: bootstrap cannot be proposed", ErrInvalidConfChange)
	}
	if r.pendingConfIndex > r.log.committed || !r.committedInTerm() {
		return 0, 0, ErrConfChangePending
	}
	if _, err := r.conf().Apply(cc); err != nil {
		return 0, 0, err
	}
	r.appendEntries(Entry{Type: EntryConfChange, Data: cc.Marshal()})
	r.bcastAppend()
	return r.log.lastIndex(), r.term, nil
}

// maybeStepDownRemoved makes a leader that is no longer a voter step down
// once the change removing it has committed.
func (r *Raft) maybeStepDownRemoved() {
	if r.state == StateLeader && !slices.Contains(r.voters, r.id) && r.pendingConfIndex <= r.log.committed {
		r.becomeFollower(r.term, None)
	}
}

// Conf returns the configuration in effect (including uncommitted
// changes).
func (r *Raft) Conf() ConfState { return r.conf().Clone() }
