package sim

import (
	"fmt"

	"github.com/surya-8143/raftscope/internal/raft"
)

// memStorage is a node's simulated stable storage: whatever the node has
// persisted (fsynced) survives a crash, nothing else does.
type memStorage struct {
	hs   raft.HardState
	ents []raft.Entry // ents[i].Index == i+1
}

func (s *memStorage) lastIndex() uint64 { return uint64(len(s.ents)) }

// term returns the term at index i, or 0 when i is 0 or out of range.
func (s *memStorage) term(i uint64) uint64 {
	if i == 0 || i > s.lastIndex() {
		return 0
	}
	return s.ents[i-1].Term
}

func (s *memStorage) entry(i uint64) (raft.Entry, bool) {
	if i == 0 || i > s.lastIndex() {
		return raft.Entry{}, false
	}
	return s.ents[i-1], true
}

// append stores ents, replacing any stored entries from ents[0].Index on.
func (s *memStorage) append(ents []raft.Entry) {
	if len(ents) == 0 {
		return
	}
	first := ents[0].Index
	if first == 0 || first > s.lastIndex()+1 {
		panic(fmt.Sprintf("sim: storage append at %d leaves a gap after %d", first, s.lastIndex()))
	}
	s.ents = append(s.ents[:first-1], ents...)
}
