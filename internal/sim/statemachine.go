package sim

import (
	"encoding/binary"
	"errors"

	"github.com/surya-8143/raftscope/internal/raft"
)

// The simulated state machine is simply the list of entries a node applied.
// Its snapshot encodes that whole list, so after a node restores from a
// snapshot the checker can compare every entry it covers against what was
// committed, and tests can still look up what a node applied at any index.
//
// Encoding: per entry, term uvarint | type byte | data length uvarint | data.

func encodeApplied(ents []raft.Entry) []byte {
	var b []byte
	for _, e := range ents {
		b = binary.AppendUvarint(b, e.Term)
		b = append(b, byte(e.Type))
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

var errBadSnapshot = errors.New("sim: malformed state machine snapshot")

func decodeApplied(b []byte) ([]raft.Entry, error) {
	var out []raft.Entry
	for len(b) > 0 {
		term, n := binary.Uvarint(b)
		if n <= 0 || len(b) < n+1 {
			return nil, errBadSnapshot
		}
		typ := raft.EntryType(b[n])
		b = b[n+1:]
		size, n := binary.Uvarint(b)
		if n <= 0 || uint64(len(b)-n) < size {
			return nil, errBadSnapshot
		}
		e := raft.Entry{Index: uint64(len(out) + 1), Term: term, Type: typ}
		if size > 0 {
			e.Data = append([]byte(nil), b[n:n+int(size)]...)
		}
		out = append(out, e)
		b = b[n+int(size):]
	}
	return out, nil
}
