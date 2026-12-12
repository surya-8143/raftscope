package raft

import (
	"fmt"
	"slices"
)

// Compact records data as the state machine snapshot as of index and drops
// every log entry up to index from memory. index must already be applied.
// The driver then persists LastSnapshot together with the entries after it
// (storage.SaveSnapshot). Compact only changes memory, so a crash before
// that persists simply leaves the old snapshot and the full log on disk.
func (r *Raft) Compact(index uint64, data []byte) error {
	if index <= r.log.snapIndex {
		return ErrCompacted
	}
	if index > r.log.applied {
		return fmt.Errorf("raft: cannot compact to %d, only %d applied", index, r.log.applied)
	}
	term, err := r.log.term(index)
	if err != nil {
		return err
	}
	cs := r.confAt(index)
	r.snapshot = &Snapshot{
		Meta: SnapshotMeta{Index: index, Term: term, Voters: slices.Clone(cs.Voters), Learners: slices.Clone(cs.Learners)},
		Data: data,
	}
	r.log.compact(index)
	// Configuration changes up to index are now summed up in the snapshot.
	r.confBase = cs
	r.confPoints = slices.DeleteFunc(r.confPoints, func(p confPoint) bool { return p.index <= index })
	r.event(Event{Type: EventSnapshotTaken, Index: index})
	return nil
}

// LastSnapshot returns the most recent snapshot, or nil.
func (r *Raft) LastSnapshot() *Snapshot { return r.snapshot }

// sendSnapshot sends the next chunk of the latest snapshot to a follower
// whose next entry was compacted away. Chunks go out one at a time; the
// follower's acknowledgement (or the next heartbeat) releases the next one.
func (r *Raft) sendSnapshot(to NodeID) bool {
	pr := r.prs[to]
	snap := r.snapshot
	if snap == nil {
		panic(fmt.Sprintf("raft: %v must send %v a snapshot but has none", r.id, to))
	}
	if pr.state != ProgressSnapshot || pr.pendingSnapshot != snap.Meta.Index {
		// Start over if a newer snapshot replaced the one being sent.
		pr.becomeSnapshot(snap.Meta.Index)
	}
	if pr.probeSent {
		return false
	}
	off := min(pr.snapOffset, uint64(len(snap.Data)))
	end := min(off+r.chunkSize, uint64(len(snap.Data)))
	meta := snap.Meta
	r.send(Message{
		To: to, Type: MsgSnap,
		SnapMeta: &meta, Offset: off, Chunk: snap.Data[off:end],
		Done: end == uint64(len(snap.Data)),
	})
	pr.probeSent = true
	return true
}

// handleSnapshot is the InstallSnapshot receiver (Figure 13). The caller has
// already checked the term and recorded the leader.
func (r *Raft) handleSnapshot(m Message) {
	if m.SnapMeta == nil {
		return
	}
	meta := *m.SnapMeta
	if meta.Index <= r.log.committed {
		// We already have everything the snapshot covers.
		r.snapRecv = nil
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.committed})
		return
	}
	if m.Offset == 0 {
		r.snapRecv = &Snapshot{Meta: meta}
	}
	rv := r.snapRecv
	if rv == nil || rv.Meta.Index != meta.Index || rv.Meta.Term != meta.Term || uint64(len(rv.Data)) != m.Offset {
		// A chunk out of order (lost, duplicated or from an older transfer):
		// tell the leader how much of this snapshot we hold.
		var have uint64
		if rv != nil && rv.Meta.Index == meta.Index && rv.Meta.Term == meta.Term {
			have = uint64(len(rv.Data))
		}
		r.send(Message{To: m.From, Type: MsgSnapResp, Index: meta.Index, Offset: have})
		return
	}
	rv.Data = append(rv.Data, m.Chunk...)
	if !m.Done {
		r.send(Message{To: m.From, Type: MsgSnapResp, Index: meta.Index, Offset: uint64(len(rv.Data))})
		return
	}
	r.snapRecv = nil
	r.restore(*rv)
	// Either way our log now matches the leader's up to meta.Index.
	r.send(Message{To: m.From, Type: MsgAppResp, Index: meta.Index})
}

// restore installs a complete snapshot from the leader.
func (r *Raft) restore(snap Snapshot) {
	meta := snap.Meta
	if r.log.matchTerm(meta.Index, meta.Term) {
		// Figure 13, step 6: we already hold the snapshot's last entry, so
		// keep the log that follows it; the entries up to it are committed.
		if r.log.commitTo(meta.Index) {
			r.event(Event{Type: EventCommit, Index: meta.Index})
		}
		return
	}
	// Otherwise the whole log is discarded and replaced by the snapshot.
	r.log.restore(meta)
	r.confBase, r.confPoints = meta.Conf(), nil
	r.setConf(r.conf())
	r.snapshot = &snap
	r.pendingInstall = &snap
	r.event(Event{Type: EventSnapshotInstalled, Index: meta.Index, Peer: r.lead})
}

// handleSnapshotResp advances a snapshot transfer after a chunk was
// acknowledged (or the follower told us where it really is).
func (r *Raft) handleSnapshotResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true
	if pr.state != ProgressSnapshot || m.Index != pr.pendingSnapshot {
		return // an answer about an older transfer
	}
	if m.Offset == pr.snapOffset && pr.probeSent {
		// A second answer for the same chunk (a heartbeat resent it, or
		// the network duplicated it): the next chunk is already on its
		// way. Sending it again would double the traffic for the rest of
		// the transfer. A lower offset is honored: the follower may have
		// lost what it had.
		return
	}
	pr.snapOffset = m.Offset
	pr.probeSent = false
	r.sendSnapshot(m.From)
}
