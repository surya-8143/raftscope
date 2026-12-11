package raft

import "fmt"

// raftLog is the core's in-memory view of the replicated log.
//
// It holds every entry after the latest snapshot. snapIndex/snapTerm describe
// the entry immediately before entries[0], so entries[i].Index is always
// snapIndex+1+i. Entries above stable have not been handed to the driver for
// persistence yet; the next Ready includes them.
type raftLog struct {
	snapIndex uint64
	snapTerm  uint64
	entries   []Entry

	// committed is the highest index known to be committed.
	committed uint64
	// applied is the highest index handed to the application and
	// acknowledged with Advance.
	applied uint64
	// stable is the highest index known to be on stable storage.
	stable uint64
}

func newLog(snapIndex, snapTerm uint64, entries []Entry, committed uint64) (*raftLog, error) {
	l := &raftLog{snapIndex: snapIndex, snapTerm: snapTerm}
	for i, e := range entries {
		if want := snapIndex + 1 + uint64(i); e.Index != want {
			return nil, fmt.Errorf("raft: restored entry %d has index %d, want %d", i, e.Index, want)
		}
	}
	l.entries = append([]Entry(nil), entries...)
	if committed < snapIndex {
		committed = snapIndex
	}
	if committed > l.lastIndex() {
		return nil, fmt.Errorf("raft: restored commit %d beyond last index %d", committed, l.lastIndex())
	}
	l.committed = committed
	l.applied = snapIndex
	l.stable = l.lastIndex()
	return l, nil
}

func (l *raftLog) firstIndex() uint64 { return l.snapIndex + 1 }

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: last term unavailable: %v", err))
	}
	return t
}

// term returns the term of the entry at index i.
func (l *raftLog) term(i uint64) (uint64, error) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, nil
	case i < l.snapIndex:
		return 0, ErrCompacted
	case i > l.lastIndex():
		return 0, ErrUnavailable
	}
	return l.entries[i-l.snapIndex-1].Term, nil
}

// matchTerm reports whether the entry at index i has term t.
func (l *raftLog) matchTerm(i, t uint64) bool {
	lt, err := l.term(i)
	return err == nil && lt == t
}

// isUpToDate implements the RequestVote log comparison (§5.4.1): a candidate
// log is at least as up to date as ours if its last term is greater, or the
// terms are equal and it is at least as long.
func (l *raftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
	ourTerm := l.lastTerm()
	return lastTerm > ourTerm || (lastTerm == ourTerm && lastIndex >= l.lastIndex())
}

// slice returns a copy of entries in [lo, hi), stopping early once maxBytes
// of payload is reached (at least one entry is always returned).
func (l *raftLog) slice(lo, hi, maxBytes uint64) []Entry {
	if lo <= l.snapIndex || hi > l.lastIndex()+1 || lo > hi {
		panic(fmt.Sprintf("raft: slice [%d,%d) out of bounds (snap %d, last %d)", lo, hi, l.snapIndex, l.lastIndex()))
	}
	if lo == hi {
		return nil
	}
	src := l.entries[lo-l.snapIndex-1 : hi-l.snapIndex-1]
	var size uint64
	n := 0
	for n < len(src) {
		size += uint64(len(src[n].Data))
		n++
		if maxBytes > 0 && size >= maxBytes {
			break
		}
	}
	out := make([]Entry, n)
	copy(out, src[:n])
	return out
}

// append adds entries that directly follow the last index (leader path).
func (l *raftLog) append(ents ...Entry) {
	if len(ents) == 0 {
		return
	}
	if ents[0].Index != l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: append at %d, last index is %d", ents[0].Index, l.lastIndex()))
	}
	l.entries = append(l.entries, ents...)
}

// truncateAndAppend replaces everything from ents[0].Index on with ents.
func (l *raftLog) truncateAndAppend(ents []Entry) {
	from := ents[0].Index
	if from <= l.committed {
		panic(fmt.Sprintf("raft: truncating committed entry %d (committed %d)", from, l.committed))
	}
	if from <= l.snapIndex || from > l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: truncate at %d out of range (snap %d, last %d)", from, l.snapIndex, l.lastIndex()))
	}
	// Overwriting the backing array is safe: every slice that leaves the
	// log (Ready entries, message entries) is a copy made by slice().
	keep := from - l.snapIndex - 1
	l.entries = append(l.entries[:keep], ents...)
	if l.stable >= from {
		l.stable = from - 1
	}
}

// findConflict returns the index of the first entry in ents that is missing
// from the log or disagrees with it on term, or 0 if all of ents is present.
func (l *raftLog) findConflict(ents []Entry) uint64 {
	for _, e := range ents {
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

// maybeAppend implements the receiver side of AppendEntries (Figure 2,
// steps 2-5). It returns the index of the last new entry and whether the
// consistency check passed, plus the index of a truncated suffix (0 if none).
func (l *raftLog) maybeAppend(prevIndex, prevTerm, leaderCommit uint64, ents []Entry) (lastNew uint64, ok bool, truncatedAt uint64) {
	if !l.matchTerm(prevIndex, prevTerm) {
		return 0, false, 0
	}
	lastNew = prevIndex + uint64(len(ents))
	if ci := l.findConflict(ents); ci != 0 {
		// Only delete existing entries when they really conflict: a stale
		// or reordered AppendEntries must not drop entries we already hold.
		if ci <= l.lastIndex() {
			truncatedAt = ci
		}
		l.truncateAndAppend(ents[ci-ents[0].Index:])
	}
	// The commit index may only advance as far as the last entry this
	// message proved we share with the leader.
	l.commitTo(min(leaderCommit, lastNew))
	return lastNew, true, truncatedAt
}

func (l *raftLog) commitTo(i uint64) bool {
	if i <= l.committed {
		return false
	}
	if i > l.lastIndex() {
		panic(fmt.Sprintf("raft: commit %d beyond last index %d", i, l.lastIndex()))
	}
	l.committed = i
	return true
}

// unstableEntries returns a copy of the entries that are not yet persisted.
func (l *raftLog) unstableEntries() []Entry {
	if l.stable >= l.lastIndex() {
		return nil
	}
	return l.slice(l.stable+1, l.lastIndex()+1, 0)
}

func (l *raftLog) hasUnstable() bool { return l.stable < l.lastIndex() }

// stableTo records that entries up to i (with term t) were persisted.
func (l *raftLog) stableTo(i, t uint64) {
	if l.matchTerm(i, t) && i > l.stable {
		l.stable = i
	}
}

// nextCommitted returns committed entries not yet applied.
func (l *raftLog) nextCommitted() []Entry {
	if l.committed <= l.applied {
		return nil
	}
	return l.slice(l.applied+1, l.committed+1, 0)
}

func (l *raftLog) hasNextCommitted() bool { return l.committed > l.applied }

func (l *raftLog) appliedTo(i uint64) {
	if i > l.committed || i < l.applied {
		panic(fmt.Sprintf("raft: applied %d out of range [%d,%d]", i, l.applied, l.committed))
	}
	l.applied = i
}

// compact discards every entry up to and including index, which becomes the
// new snapshot point. index must be applied.
func (l *raftLog) compact(index uint64) {
	if index <= l.snapIndex || index > l.applied {
		panic(fmt.Sprintf("raft: compact to %d outside (%d, %d]", index, l.snapIndex, l.applied))
	}
	t, _ := l.term(index)
	// Copy the suffix so the compacted prefix can be garbage collected.
	l.entries = append([]Entry(nil), l.entries[index-l.snapIndex:]...)
	l.snapIndex, l.snapTerm = index, t
}

// restore replaces the whole log with a snapshot received from the leader.
// The snapshot counts as committed, applied and persisted: the Ready that
// hands it out must be persisted and restored before anything else.
func (l *raftLog) restore(meta SnapshotMeta) {
	l.snapIndex, l.snapTerm = meta.Index, meta.Term
	l.entries = nil
	l.committed = meta.Index
	l.applied = meta.Index
	l.stable = meta.Index
}

// lastIndexOfTerm returns the last index <= maxIndex whose entry has term t.
func (l *raftLog) lastIndexOfTerm(t, maxIndex uint64) (uint64, bool) {
	i := min(maxIndex, l.lastIndex())
	for ; i > l.snapIndex; i-- {
		et, _ := l.term(i)
		if et == t {
			return i, true
		}
		if et < t {
			return 0, false
		}
	}
	if i == l.snapIndex && l.snapTerm == t {
		return i, true
	}
	return 0, false
}

// firstIndexOfTerm returns the first index of the run of entries with term t
// that ends at index i, never going below floor.
func (l *raftLog) firstIndexOfTerm(i, floor uint64) uint64 {
	t, err := l.term(i)
	if err != nil {
		return i
	}
	for i > floor && i-1 > l.snapIndex {
		pt, _ := l.term(i - 1)
		if pt != t {
			break
		}
		i--
	}
	return i
}
