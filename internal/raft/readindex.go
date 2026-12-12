package raft

import "slices"

// Linearizable reads without writing to the log (Ongaro's thesis, §6.4):
//
//  1. The leader must have committed an entry from its current term, so
//     its commit index is at least that of any earlier leader. Until then
//     reads wait (the no-op appended on election commits quickly).
//  2. The leader records its commit index as the read index.
//  3. It confirms it is still the leader with a round of heartbeats: once
//     a majority answered a heartbeat sent after the read arrived, no other
//     leader can have committed anything newer at that point.
//  4. The state machine serves the read once it has applied the read index.
//
// Steps 1 to 3 happen here; ReadStates in Ready report confirmed reads and
// the driver does step 4. Reads that arrive between two Ready calls share
// one heartbeat round: Ready stamps them with a new ReadSeq and broadcasts
// it, and followers echo the highest ReadSeq they have seen.

// ReadState is a confirmed read: once the state machine has applied Index,
// it reflects every write that committed before the read was requested.
type ReadState struct {
	Index      uint64
	RequestCtx uint64
}

type readRequest struct {
	ctx   uint64
	index uint64
	seq   uint64 // 0 until a heartbeat round for it was sent
}

// ReadIndex asks for a linearizable read point; ctx identifies the request
// in the ReadState that answers it. Only the leader serves reads. A read is
// dropped without an answer if the node stops being leader first, which
// the driver sees as a change of role or term.
func (r *Raft) ReadIndex(ctx uint64) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	if !r.committedInTerm() {
		r.readWaiting = append(r.readWaiting, ctx)
		return nil
	}
	r.queueRead(ctx)
	return nil
}

// committedInTerm reports whether the leader has committed an entry from
// its own term.
func (r *Raft) committedInTerm() bool {
	t, err := r.log.term(r.log.committed)
	return err == nil && t == r.term
}

func (r *Raft) queueRead(ctx uint64) {
	if r.quorum() == 1 {
		// No one else can have been elected: the read is safe right away.
		r.readStates = append(r.readStates, ReadState{Index: r.log.committed, RequestCtx: ctx})
		return
	}
	r.readQueue = append(r.readQueue, readRequest{ctx: ctx, index: r.log.committed})
	r.readFlush = true
}

// flushReads starts a heartbeat round for reads that arrived since the
// last one.
func (r *Raft) flushReads() {
	if !r.readFlush {
		return
	}
	r.readFlush = false
	r.readSeq++
	for i := len(r.readQueue) - 1; i >= 0 && r.readQueue[i].seq == 0; i-- {
		r.readQueue[i].seq = r.readSeq
	}
	r.bcastReadHeartbeat()
}

// bcastReadHeartbeat sends every follower an empty AppendEntries carrying
// the current ReadSeq. Any answer in this term (success or rejection)
// confirms leadership. Unlike a regular heartbeat it never resends a
// probe's entries or a snapshot chunk, so frequent reads stay cheap; a
// follower receiving a snapshot is skipped and the others form the quorum.
func (r *Raft) bcastReadHeartbeat() {
	for _, id := range r.voters {
		pr := r.prs[id]
		if id == r.id || pr.state == ProgressSnapshot {
			continue
		}
		prev := pr.next - 1
		prevTerm, err := r.log.term(prev)
		if err != nil {
			continue // compacted: the regular heartbeat will send a snapshot
		}
		r.send(Message{
			To: id, Type: MsgApp,
			Index: prev, LogTerm: prevTerm,
			Commit: r.log.committed, ReadSeq: r.readSeq,
		})
	}
}

// startWaitingReads queues the reads that waited for the leader's first
// commit in its term.
func (r *Raft) startWaitingReads() {
	if len(r.readWaiting) == 0 {
		return
	}
	waiting := r.readWaiting
	r.readWaiting = nil
	for _, ctx := range waiting {
		r.queueRead(ctx)
	}
}

// releaseReads answers the reads whose heartbeat round a majority
// acknowledged.
func (r *Raft) releaseReads() {
	if len(r.readQueue) == 0 || r.readQueue[0].seq == 0 {
		return
	}
	seqs := make([]uint64, len(r.voters))
	for i, id := range r.voters {
		if id == r.id {
			seqs[i] = r.readSeq
		} else {
			seqs[i] = r.prs[id].readSeq
		}
	}
	slices.Sort(seqs)
	acked := seqs[len(seqs)-r.quorum()]
	n := 0
	for n < len(r.readQueue) && r.readQueue[n].seq != 0 && r.readQueue[n].seq <= acked {
		rq := r.readQueue[n]
		r.readStates = append(r.readStates, ReadState{Index: rq.index, RequestCtx: rq.ctx})
		n++
	}
	r.readQueue = slices.Delete(r.readQueue, 0, n)
}

// dropReads forgets every pending read, when leadership ends.
func (r *Raft) dropReads() {
	r.readWaiting = nil
	r.readQueue = nil
	r.readFlush = false
}
