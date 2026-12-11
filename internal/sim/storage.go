package sim

import (
	"fmt"

	"github.com/surya-8143/raftscope/internal/raft"
)

// memStorage is the model of a node's stable storage: whatever the node has
// persisted (fsynced) survives a crash, nothing else does.
type memStorage struct {
	hs   raft.HardState
	snap *raft.Snapshot
	ents []raft.Entry // the log after the snapshot
}

func (s *memStorage) snapIndex() uint64 {
	if s.snap == nil {
		return 0
	}
	return s.snap.Meta.Index
}

func (s *memStorage) lastIndex() uint64 { return s.snapIndex() + uint64(len(s.ents)) }

// term returns the term at index i, or 0 when i is 0, compacted or out of
// range.
func (s *memStorage) term(i uint64) uint64 {
	si := s.snapIndex()
	switch {
	case s.snap != nil && i == si:
		return s.snap.Meta.Term
	case i <= si || i > s.lastIndex():
		return 0
	}
	return s.ents[i-si-1].Term
}

// compacted reports whether index i is covered by the snapshot.
func (s *memStorage) compacted(i uint64) bool { return i <= s.snapIndex() }

func (s *memStorage) entry(i uint64) (raft.Entry, bool) {
	si := s.snapIndex()
	if i <= si || i > s.lastIndex() {
		return raft.Entry{}, false
	}
	return s.ents[i-si-1], true
}

// append stores ents, replacing any stored entries from ents[0].Index on.
func (s *memStorage) append(ents []raft.Entry) {
	if len(ents) == 0 {
		return
	}
	first, si := ents[0].Index, s.snapIndex()
	if first <= si || first > s.lastIndex()+1 {
		panic(fmt.Sprintf("sim: storage append at %d outside (%d, %d]", first, si, s.lastIndex()+1))
	}
	s.ents = append(s.ents[:first-si-1], ents...)
}

// setSnapshot records a snapshot and the log suffix kept after it, the way
// storage.SaveSnapshot does (including raising the commit index to it).
func (s *memStorage) setSnapshot(snap raft.Snapshot, suffix []raft.Entry) {
	s.snap = &snap
	s.ents = append([]raft.Entry(nil), suffix...)
	s.hs.Commit = max(s.hs.Commit, snap.Meta.Index)
}
