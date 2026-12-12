package node

import (
	"github.com/surya-8143/raftscope/internal/events"
	"github.com/surya-8143/raftscope/internal/raft"
)

// emitReady turns what the core reported and is about to send into
// events. At normal speed the heartbeats of one Ready become a single
// event and heartbeat answers are left out: there are too many to watch,
// and they say nothing new. Slowed down, every message is its own event.
func (n *Node) emitReady(rd raft.Ready) {
	term := n.core.CurrentTerm()
	for _, ce := range rd.Events {
		if ev, ok := coreEvent(ce); ok {
			n.evs.Emit(ev)
		}
	}
	if !rd.HardState.IsEmpty() && rd.HardState.Term != n.term.Load() {
		n.evs.Emit(events.Event{Type: events.TermChange, Term: rd.HardState.Term})
	}

	slow := n.dilation > 1
	heartbeats := 0
	var hbCommit uint64
	for _, m := range rd.Messages {
		ev := events.Event{From: m.From, To: m.To, Term: m.Term, Index: m.Index, LogTerm: m.LogTerm, Commit: m.Commit, Reject: m.Reject}
		switch m.Type {
		case raft.MsgVote, raft.MsgPreVote:
			ev.Type, ev.PreVote = events.VoteRequest, m.Type == raft.MsgPreVote
		case raft.MsgVoteResp, raft.MsgPreVoteResp:
			ev.Type, ev.PreVote = events.VoteResponse, m.Type == raft.MsgPreVoteResp
		case raft.MsgApp:
			if !m.IsHeartbeat() {
				ev.Type, ev.Count = events.AppendSent, len(m.Entries)
				break
			}
			if !slow {
				heartbeats++
				hbCommit = m.Commit
				continue
			}
			ev.Type = events.Heartbeat
		case raft.MsgAppResp:
			if n.hbFrom[m.To] && !m.Reject {
				if !slow {
					continue
				}
				ev.Type = events.HeartbeatResponse
				break
			}
			ev.Type = events.AppendResponse
		case raft.MsgSnap:
			ev.Type, ev.Offset, ev.Count = events.SnapshotSent, m.Offset, len(m.Chunk)
			if m.SnapMeta != nil {
				ev.Index = m.SnapMeta.Index
			}
		case raft.MsgSnapResp:
			ev.Type, ev.Offset, ev.Detail = events.AppendResponse, m.Offset, "snapshot chunk"
		case raft.MsgTimeoutNow:
			ev.Type = events.TimeoutNow
		default:
			continue
		}
		n.evs.Emit(ev)
	}
	if heartbeats > 0 {
		n.evs.Emit(events.Event{Type: events.Heartbeat, From: n.cfg.ID, Term: term, Commit: hbCommit, Count: heartbeats})
	}
	if k := len(rd.CommittedEntries); k > 0 {
		n.evs.Emit(events.Event{Type: events.Apply, Index: rd.CommittedEntries[k-1].Index, Count: k, Term: term})
	}
}

// coreEvent translates an event of the consensus core.
func coreEvent(ce raft.Event) (events.Event, bool) {
	ev := events.Event{Term: ce.Term, State: ce.State, Lead: ce.Lead, Peer: ce.Peer, Index: ce.Index, PreVote: ce.PreVote}
	switch ce.Type {
	case raft.EventStateChange:
		ev.Type = events.StateChange
	case raft.EventElectionStart:
		ev.Type = events.ElectionStart
	case raft.EventVoteGranted:
		ev.Type = events.VoteGranted
	case raft.EventCommit:
		ev.Type = events.CommitAdvance
	case raft.EventLogTruncate:
		ev.Type = events.LogTruncate
	case raft.EventSnapshotTaken:
		ev.Type = events.SnapshotTaken
	case raft.EventSnapshotInstalled:
		ev.Type = events.SnapshotInstalled
	case raft.EventConfChange:
		ev.Type, ev.Detail = events.ConfChange, ce.Change.String()
	case raft.EventTransferStart:
		ev.Type = events.TransferStart
	case raft.EventTransferAbort:
		ev.Type = events.TransferAbort
	case raft.EventCheckQuorumStepDown:
		ev.Type = events.CheckQuorumStepDown
	default:
		return events.Event{}, false
	}
	return ev, true
}

// onDrop reports a message the transport dropped.
func (n *Node) onDrop(m raft.Message, reason string) {
	if n.evs.Subscribed() {
		n.evs.Emit(events.Event{Type: events.MsgDropped, From: m.From, To: m.To, Term: m.Term, Index: m.Index,
			Detail: m.Type.String() + ": " + reason})
	}
}
