package transport

import (
	"fmt"

	raftv1 "github.com/surya-8143/raftscope/gen/raft/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

// The wire enums are the core's values plus one, so that zero means
// "unspecified" as protobuf style requires.

func toProto(m raft.Message) *raftv1.Message {
	pm := &raftv1.Message{
		Type:          raftv1.MessageType(m.Type + 1),
		From:          uint64(m.From),
		To:            uint64(m.To),
		Term:          m.Term,
		Index:         m.Index,
		LogTerm:       m.LogTerm,
		Commit:        m.Commit,
		Reject:        m.Reject,
		ConflictIndex: m.ConflictIndex,
		ConflictTerm:  m.ConflictTerm,
		ReadSeq:       m.ReadSeq,
		Offset:        m.Offset,
		Chunk:         m.Chunk,
		Done:          m.Done,
		Force:         m.Force,
	}
	if len(m.Entries) > 0 {
		pm.Entries = make([]*raftv1.Entry, len(m.Entries))
		for i, e := range m.Entries {
			pm.Entries[i] = &raftv1.Entry{Term: e.Term, Index: e.Index, Type: raftv1.EntryType(e.Type + 1), Data: e.Data}
		}
	}
	if s := m.SnapMeta; s != nil {
		pm.SnapMeta = &raftv1.SnapshotMeta{Index: s.Index, Term: s.Term, Voters: idsToProto(s.Voters), Learners: idsToProto(s.Learners)}
	}
	return pm
}

func fromProto(pm *raftv1.Message) (raft.Message, error) {
	if pm.Type <= raftv1.MessageType_MESSAGE_TYPE_UNSPECIFIED || pm.Type > raftv1.MessageType_MESSAGE_TYPE_TIMEOUT_NOW {
		return raft.Message{}, fmt.Errorf("transport: unknown message type %d", pm.Type)
	}
	m := raft.Message{
		Type:          raft.MessageType(pm.Type - 1),
		From:          raft.NodeID(pm.From),
		To:            raft.NodeID(pm.To),
		Term:          pm.Term,
		Index:         pm.Index,
		LogTerm:       pm.LogTerm,
		Commit:        pm.Commit,
		Reject:        pm.Reject,
		ConflictIndex: pm.ConflictIndex,
		ConflictTerm:  pm.ConflictTerm,
		ReadSeq:       pm.ReadSeq,
		Offset:        pm.Offset,
		Chunk:         pm.Chunk,
		Done:          pm.Done,
		Force:         pm.Force,
	}
	if len(pm.Entries) > 0 {
		m.Entries = make([]raft.Entry, len(pm.Entries))
		for i, e := range pm.Entries {
			if e.Type <= raftv1.EntryType_ENTRY_TYPE_UNSPECIFIED || e.Type > raftv1.EntryType_ENTRY_TYPE_CONF_CHANGE {
				return raft.Message{}, fmt.Errorf("transport: unknown entry type %d", e.Type)
			}
			m.Entries[i] = raft.Entry{Term: e.Term, Index: e.Index, Type: raft.EntryType(e.Type - 1), Data: e.Data}
		}
	}
	if s := pm.SnapMeta; s != nil {
		m.SnapMeta = &raft.SnapshotMeta{Index: s.Index, Term: s.Term, Voters: idsFromProto(s.Voters), Learners: idsFromProto(s.Learners)}
	}
	return m, nil
}

func idsToProto(ids []raft.NodeID) []uint64 {
	if len(ids) == 0 {
		return nil
	}
	out := make([]uint64, len(ids))
	for i, id := range ids {
		out[i] = uint64(id)
	}
	return out
}

func idsFromProto(ids []uint64) []raft.NodeID {
	if len(ids) == 0 {
		return nil
	}
	out := make([]raft.NodeID, len(ids))
	for i, id := range ids {
		out[i] = raft.NodeID(id)
	}
	return out
}
