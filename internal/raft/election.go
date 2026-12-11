package raft

import "slices"

// tickElection runs on followers and candidates: when no leader has been
// heard from for a randomized election timeout, start an election.
func (r *Raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		r.campaign()
	}
}

// tickHeartbeat runs on the leader.
func (r *Raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat()
	}
}

// promotable reports whether this node may campaign: only voters can.
func (r *Raft) promotable() bool { return slices.Contains(r.voters, r.id) }

// campaign starts an election (Figure 2, "Candidates"): increment the term,
// vote for ourselves, and request votes from every other voter.
func (r *Raft) campaign() {
	r.becomeCandidate()
	r.event(Event{Type: EventElectionStart})
	if r.poll(r.id, true) {
		return
	}
	lastIndex, lastTerm := r.log.lastIndex(), r.log.lastTerm()
	for _, id := range r.voters {
		if id == r.id {
			continue
		}
		r.send(Message{To: id, Type: MsgVote, Index: lastIndex, LogTerm: lastTerm})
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
		r.becomeLeader()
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
		// A pre-vote is granted to any candidate for a future term whose
		// log is up to date; it changes no local state.
		canVote = m.Term > r.term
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
