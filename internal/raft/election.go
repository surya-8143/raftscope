package raft

import "slices"

// tickElection runs on followers and candidates: when no leader has been
// heard from for a randomized election timeout, start an election.
func (r *Raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		if r.preVote {
			r.preCampaign()
		} else {
			r.campaign(false)
		}
	}
}

// tickHeartbeat runs on the leader. Every election timeout it checks that
// a majority is still answering (CheckQuorum) and gives up a leadership
// transfer that did not finish.
func (r *Raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.leadTransferee != None {
		if r.transferElapsed++; r.transferElapsed >= r.electionTimeout {
			r.abortTransfer()
		}
	}
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum && !r.quorumActive() {
			r.event(Event{Type: EventCheckQuorumStepDown})
			r.becomeFollower(r.term, None)
			return
		}
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat()
	}
}

// quorumActive reports whether a majority of voters (this leader included,
// if it is one) answered since the last check, and starts a new round.
func (r *Raft) quorumActive() bool {
	active := 0
	for _, id := range r.voters {
		if id == r.id || r.prs[id].recentActive {
			active++
		}
	}
	for id, pr := range r.prs {
		if id != r.id {
			pr.recentActive = false
		}
	}
	return active >= r.quorum()
}

// promotable reports whether this node may campaign: only voters can.
func (r *Raft) promotable() bool { return slices.Contains(r.voters, r.id) }

// preCampaign asks the voters whether they would vote for us in the next
// term, without changing our term (thesis §9.6).
func (r *Raft) preCampaign() {
	r.becomePreCandidate()
	r.event(Event{Type: EventElectionStart, Term: r.term + 1, PreVote: true})
	if r.poll(r.id, true) {
		return
	}
	r.requestVotes(MsgPreVote, r.term+1, false)
}

// campaign starts an election (Figure 2, "Candidates"): increment the term,
// vote for ourselves, and request votes from every other voter. force marks
// an election started by leadership transfer.
func (r *Raft) campaign(force bool) {
	r.becomeCandidate()
	r.event(Event{Type: EventElectionStart})
	if r.poll(r.id, true) {
		return
	}
	r.requestVotes(MsgVote, r.term, force)
}

func (r *Raft) requestVotes(t MessageType, term uint64, force bool) {
	lastIndex, lastTerm := r.log.lastIndex(), r.log.lastTerm()
	for _, id := range r.voters {
		if id != r.id {
			r.send(Message{To: id, Type: t, Term: term, Index: lastIndex, LogTerm: lastTerm, Force: force})
		}
	}
}

// poll records a vote and reports whether it decided the election.
func (r *Raft) poll(from NodeID, granted bool) bool {
	if _, seen := r.votes[from]; !seen {
		r.votes[from] = granted
	}
	yes, no := 0, 0
	for _, id := range r.voters {
		v, ok := r.votes[id]
		switch {
		case !ok:
		case v:
			yes++
		default:
			no++
		}
	}
	switch q := r.quorum(); {
	case yes >= q:
		if r.state == StatePreCandidate {
			r.campaign(false) // the pre-vote succeeded: now for real
		} else {
			r.becomeLeader()
		}
		return true
	case no >= q:
		// A majority said no; there is no point waiting for the rest.
		r.becomeFollower(r.term, None)
		return true
	}
	return false
}

// handleVoteRequest implements the RequestVote receiver (Figure 2). By the
// time it runs, Step has already adopted a higher term if m carried one.
func (r *Raft) handleVoteRequest(m Message) {
	canVote := r.vote == None || r.vote == m.From
	if m.Type == MsgPreVote {
		// A pre-vote is granted to a candidate for a future term whose log
		// is up to date, unless we heard from a leader within the minimum
		// election timeout; it changes no local state.
		canVote = m.Term > r.term && !r.inLease()
	}
	if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
		if m.Type == MsgVote {
			r.vote = m.From
			// Granting a vote restarts the election timer (Figure 2).
			r.electionElapsed = 0
			r.event(Event{Type: EventVoteGranted, Peer: m.From})
		}
		r.send(Message{To: m.From, Type: voteRespType(m.Type), Term: m.Term})
		return
	}
	r.send(Message{To: m.From, Type: voteRespType(m.Type), Reject: true})
}

func (r *Raft) handleVoteResp(m Message) {
	r.poll(m.From, !m.Reject)
}
