package raft

import "fmt"

// Leadership transfer (thesis §3.10): the leader stops accepting
// proposals, brings the target's log up to date, then tells it to start an
// election at once (MsgTimeoutNow). The target's log is at least as
// up to date as anyone's, so it wins unless something fails, in which case
// the transfer is abandoned after an election timeout.

// TransferLeadership starts handing leadership to the voter to.
func (r *Raft) TransferLeadership(to NodeID) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	if to == r.id || to == r.leadTransferee {
		return nil
	}
	if !r.conf().isVoter(to) {
		return fmt.Errorf("raft: cannot transfer leadership to %v, which is not a voter", to)
	}
	r.leadTransferee = to
	r.transferElapsed = 0
	r.event(Event{Type: EventTransferStart, Peer: to})
	if r.prs[to].match == r.log.lastIndex() {
		r.sendTimeoutNow(to)
	} else {
		r.maybeSendAppend(to, true)
	}
	return nil
}

func (r *Raft) sendTimeoutNow(to NodeID) {
	r.send(Message{To: to, Type: MsgTimeoutNow})
}

func (r *Raft) abortTransfer() {
	if r.leadTransferee != None {
		r.event(Event{Type: EventTransferAbort, Peer: r.leadTransferee})
		r.leadTransferee = None
	}
}
