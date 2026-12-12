package kv

import (
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/surya-8143/raftscope/internal/raft"
)

// The state machine keeps an address book of the cluster's members,
// maintained from the committed configuration change entries: the
// bootstrap entry carries every initial server's address, and adding a
// learner carries the new server's. Because it is part of the snapshot, a
// server that catches up from a snapshot learns every address too.

// EncodeAddresses encodes an address book, sorted by ID:
//
//	count uvarint | (id u64 | address length uvarint | address)...
func EncodeAddresses(addrs map[raft.NodeID]string) []byte {
	b := binary.AppendUvarint(nil, uint64(len(addrs)))
	for _, id := range slices.Sorted(maps.Keys(addrs)) {
		b = binary.LittleEndian.AppendUint64(b, uint64(id))
		b = appendBytes(b, []byte(addrs[id]))
	}
	return b
}

// DecodeAddresses decodes an address book made by EncodeAddresses.
func DecodeAddresses(b []byte) (map[raft.NodeID]string, error) {
	d := decoder{b: b}
	m := d.addresses()
	if d.err == nil && len(d.b) != 0 {
		d.err = fmt.Errorf("%d trailing bytes", len(d.b))
	}
	if d.err != nil {
		return nil, fmt.Errorf("kv: bad address book: %w", d.err)
	}
	return m, nil
}

func (d *decoder) addresses() map[raft.NodeID]string {
	n := d.uvarint()
	m := make(map[raft.NodeID]string, min(n, 1024))
	for i := uint64(0); i < n && d.err == nil; i++ {
		id := raft.NodeID(d.u64())
		m[id] = string(d.bytes())
	}
	return m
}

// ApplyConfChange updates the address book for a committed configuration
// change. A learner's address is its Context; a bootstrap's Context is an
// address book.
func (s *StateMachine) ApplyConfChange(cc raft.ConfChange) error {
	switch cc.Type {
	case raft.ConfBootstrap:
		if len(cc.Context) == 0 {
			return nil
		}
		m, err := DecodeAddresses(cc.Context)
		if err != nil {
			return err
		}
		s.members = m
	case raft.ConfAddLearner:
		if len(cc.Context) > 0 {
			s.members[cc.NodeID] = string(cc.Context)
		}
	case raft.ConfRemoveNode:
		delete(s.members, cc.NodeID)
	}
	return nil
}

// Members returns a copy of the address book.
func (s *StateMachine) Members() map[raft.NodeID]string { return maps.Clone(s.members) }
