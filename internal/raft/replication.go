package raft

import (
	"errors"
	"fmt"
	"slices"
)

// bcastAppend sends pending entries to every follower that is not paused.
func (r *Raft) bcastAppend() {
	for _, id := range r.members() {
		if id != r.id {
			r.maybeSendAppend(id, false)
		}
	}
}

// bcastHeartbeat sends a heartbeat to every follower.
func (r *Raft) bcastHeartbeat() {
	for _, id := range r.members() {
		if id != r.id {
			r.sendHeartbeat(id)
		}
	}
}

// maybeSendAppend sends an AppendEntries carrying entries from pr.next on.
// With sendIfEmpty false it sends nothing when there are no new entries. It
// returns whether a message was sent.
func (r *Raft) maybeSendAppend(to NodeID, sendIfEmpty bool) bool {
	pr := r.prs[to]
	if pr.state == ProgressSnapshot {
		return r.sendSnapshot(to)
	}
	if pr.isPaused() {
		return false
	}
	prevIndex := pr.next - 1
	prevTerm, err := r.log.term(prevIndex)
	if errors.Is(err, ErrCompacted) {
		// The follower needs entries we no longer have.
		return r.sendSnapshot(to)
	}
	if err != nil {
		panic(fmt.Sprintf("raft: %v has no term for %v's prevIndex %d: %v", r.id, to, prevIndex, err))
	}
	var ents []Entry
	if last := r.log.lastIndex(); pr.next <= last {
		ents = r.log.slice(pr.next, last+1, r.maxMsgSize)
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	r.send(Message{
		To: to, Type: MsgApp,
		Index: prevIndex, LogTerm: prevTerm,
		Entries: ents, Commit: r.log.committed, ReadSeq: r.readSeq,
	})
	switch pr.state {
	case ProgressProbe:
		pr.probeSent = true
	case ProgressReplicate:
		if n := len(ents); n > 0 {
			last := ents[n-1].Index
			pr.next = last + 1
			pr.inflight.add(last)
		}
	}
	return true
}

// sendHeartbeat sends the periodic AppendEntries that keeps followers from
// starting elections. For a probing follower the heartbeat is the next probe
// and carries entries. For a replicating follower it is an empty
// AppendEntries at next-1; if earlier entries were lost the follower rejects
// it, which moves the follower back to probing.
func (r *Raft) sendHeartbeat(to NodeID) {
	pr := r.prs[to]
	if pr.state == ProgressProbe || pr.state == ProgressSnapshot {
		// Resend the probe, or the current snapshot chunk, in case it or
		// its acknowledgement was lost.
		pr.probeSent = false
		r.maybeSendAppend(to, true)
		return
	}
	prevIndex := pr.next - 1
	prevTerm, err := r.log.term(prevIndex)
	if errors.Is(err, ErrCompacted) {
		r.sendSnapshot(to)
		return
	}
	if err != nil {
		panic(fmt.Sprintf("raft: %v has no term for %v's heartbeat index %d: %v", r.id, to, prevIndex, err))
	}
	r.send(Message{
		To: to, Type: MsgApp,
		Index: prevIndex, LogTerm: prevTerm,
		Commit: r.log.committed, ReadSeq: r.readSeq,
	})
}

// handleAppend implements the AppendEntries receiver (Figure 2). The caller
// has already checked the term and recorded the leader.
func (r *Raft) handleAppend(m Message) {
	if m.Index < r.log.committed {
		// Everything up to our commit index already matches the leader
		// (Leader Completeness); report that and let it continue from there.
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.committed, ReadSeq: m.ReadSeq})
		return
	}
	oldCommit := r.log.committed
	lastNew, ok, truncatedAt := r.log.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries)
	if ok {
		if truncatedAt != 0 {
			r.event(Event{Type: EventLogTruncate, Index: truncatedAt, Peer: m.From})
		}
		if len(m.Entries) > 0 {
			// The appended (or replaced) entries may change the configuration.
			r.rebuildConf(m.Entries[0].Index)
		}
		if r.log.committed > oldCommit {
			r.event(Event{Type: EventCommit, Index: r.log.committed})
		}
		r.send(Message{To: m.From, Type: MsgAppResp, Index: lastNew, ReadSeq: m.ReadSeq})
		return
	}

	// Rejection with a hint for fast backtracking: either our log is too
	// short, or the entry at prevIndex has a different term, in which case
	// we report that term and the first index we hold for it.
	resp := Message{To: m.From, Type: MsgAppResp, Reject: true, Index: m.Index, ReadSeq: m.ReadSeq}
	if last := r.log.lastIndex(); m.Index > last {
		resp.ConflictIndex = last + 1
	} else {
		t, _ := r.log.term(m.Index)
		resp.ConflictTerm = t
		resp.ConflictIndex = r.log.firstIndexOfTerm(m.Index, r.log.committed+1)
	}
	r.send(resp)
}

// handleAppendResp processes a follower's answer to AppendEntries.
func (r *Raft) handleAppendResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true
	if m.ReadSeq > pr.readSeq {
		pr.readSeq = m.ReadSeq
		r.releaseReads()
	}

	if pr.state == ProgressSnapshot {
		// While a snapshot is in flight only its installation (or proof
		// that the follower already has everything it covers) matters.
		if m.Reject || m.Index < pr.pendingSnapshot {
			return
		}
		pr.maybeUpdate(m.Index)
		pr.becomeProbe()
		pr.next = pr.match + 1
		if r.maybeCommit(); r.state != StateLeader {
			return
		}
		r.maybeSendAppend(m.From, true)
		return
	}

	if m.Reject {
		if m.Index <= pr.match {
			return // stale: we already know the logs match there
		}
		if pr.state == ProgressProbe && m.Index != pr.next-1 {
			return // answer to an older probe
		}
		next := m.ConflictIndex
		if m.ConflictTerm != 0 {
			// If we have entries from the follower's conflicting term, the
			// logs may agree up to our last entry of that term.
			if idx, found := r.log.lastIndexOfTerm(m.ConflictTerm, m.Index); found {
				next = idx + 1
			}
		}
		// Always move strictly backwards from the rejected index, but never
		// below what we know matches.
		next = max(min(next, m.Index), pr.match+1)
		pr.becomeProbe()
		pr.next = next
		r.maybeSendAppend(m.From, true)
		return
	}

	updated := pr.maybeUpdate(m.Index)
	if !updated && !(pr.state == ProgressProbe && pr.match == m.Index) {
		return
	}
	switch pr.state {
	case ProgressProbe:
		pr.becomeReplicate()
	case ProgressReplicate:
		pr.inflight.freeLE(m.Index)
	}
	if updated {
		r.maybeCommit()
		if r.state != StateLeader {
			return // committed our own removal
		}
	}
	for r.maybeSendAppend(m.From, false) {
	}
	if m.From == r.leadTransferee && pr.match == r.log.lastIndex() {
		r.sendTimeoutNow(m.From)
	}
}

// maybeCommit advances the commit index to the highest index stored on a
// majority, but only if that entry is from the current term: entries from
// earlier terms are committed indirectly (§5.4.2, Figure 8).
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, len(r.voters))
	for i, id := range r.voters {
		matches[i] = r.prs[id].match
	}
	slices.Sort(matches)
	// matches is ascending; the value at len-quorum is held by a majority.
	mci := matches[len(matches)-r.quorum()]
	if mci <= r.log.committed {
		return false
	}
	if t, err := r.log.term(mci); err != nil || t != r.term {
		return false
	}
	r.log.commitTo(mci)
	r.event(Event{Type: EventCommit, Index: mci})
	r.startWaitingReads()
	r.maybeStepDownRemoved()
	return true
}
