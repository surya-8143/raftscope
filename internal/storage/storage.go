package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"

	"github.com/surya-8143/raftscope/internal/raft"
)

// DefaultSegmentSize is the size after which the WAL starts a new segment.
const DefaultSegmentSize = 64 << 20

// Options configures a Storage.
type Options struct {
	// SegmentSize is the WAL segment size limit (default 64 MiB).
	SegmentSize int64
	// NoSync skips fsync. Only for tests and simulation, where a crash is
	// modeled rather than real.
	NoSync bool
}

// State is what a node recovers on startup.
type State struct {
	HardState raft.HardState
	// Entries is the log, starting at index 1.
	Entries []raft.Entry
}

// Storage is a node's stable storage. It is not safe for concurrent use.
//
// Layout of the data directory:
//
//	hardstate        term and vote, replaced atomically
//	wal/<seq>.wal    log entries and the commit index
type Storage struct {
	dir    string
	noSync bool
	wal    *wal

	term   uint64
	vote   raft.NodeID
	commit uint64
	buf    []byte
}

// Open opens or creates the storage in dir and returns the recovered state.
func Open(dir string, opts Options) (*Storage, State, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, State{}, err
	}
	var (
		st     State
		commit uint64
	)
	replay := func(t recordType, p []byte) error {
		switch t {
		case recEntry:
			e, err := decodeEntry(p)
			if err != nil {
				return err
			}
			last := uint64(len(st.Entries))
			if e.Index == 0 || e.Index > last+1 {
				return fmt.Errorf("%w: entry %d follows last index %d", ErrCorrupt, e.Index, last)
			}
			// A rewritten index replaces the suffix from that point on.
			st.Entries = append(st.Entries[:e.Index-1], e)
		case recCommit:
			if len(p) != 8 {
				return fmt.Errorf("%w: commit record of %d bytes", ErrCorrupt, len(p))
			}
			commit = max(commit, binary.LittleEndian.Uint64(p))
		default:
			return fmt.Errorf("%w: unknown record type %d", ErrCorrupt, t)
		}
		return nil
	}
	w, err := openWAL(filepath.Join(dir, "wal"), opts.SegmentSize, opts.NoSync, replay)
	if err != nil {
		return nil, State{}, err
	}
	term, vote, err := readHardState(dir)
	if err != nil {
		w.close()
		return nil, State{}, err
	}

	last := uint64(len(st.Entries))
	if commit > last {
		w.close()
		return nil, State{}, fmt.Errorf("%w: commit %d beyond last index %d", ErrCorrupt, commit, last)
	}
	// The hard state is always written before the entries of a new term,
	// so a log term above the stored term means the files are damaged.
	if last > 0 && st.Entries[last-1].Term > term {
		w.close()
		return nil, State{}, fmt.Errorf("%w: last entry term %d above stored term %d", ErrCorrupt, st.Entries[last-1].Term, term)
	}
	st.HardState = raft.HardState{Term: term, Vote: vote, Commit: commit}
	s := &Storage{dir: dir, noSync: opts.NoSync, wal: w, term: term, vote: vote, commit: commit}
	return s, st, nil
}

// Save makes a Ready's HardState and Entries durable. It must return before
// the Ready's messages are sent. The term and vote are written first, so a
// crash part-way can never leave entries from a term the node does not know
// it reached.
func (s *Storage) Save(hs raft.HardState, ents []raft.Entry) error {
	if !hs.IsEmpty() && (hs.Term != s.term || hs.Vote != s.vote) {
		if err := writeHardState(s.dir, hs.Term, hs.Vote, s.noSync); err != nil {
			return fmt.Errorf("storage: write hard state: %w", err)
		}
		s.term, s.vote = hs.Term, hs.Vote
	}
	dirty := false
	for _, e := range ents {
		s.buf = encodeEntry(s.buf[:0], e)
		if err := s.wal.append(recEntry, s.buf); err != nil {
			return err
		}
		dirty = true
	}
	if !hs.IsEmpty() && hs.Commit > s.commit {
		s.buf = binary.LittleEndian.AppendUint64(s.buf[:0], hs.Commit)
		if err := s.wal.append(recCommit, s.buf); err != nil {
			return err
		}
		s.commit = hs.Commit
		dirty = true
	}
	if !dirty {
		return nil
	}
	return s.wal.sync()
}

// Segments returns the number of WAL segment files.
func (s *Storage) Segments() int { return s.wal.segments() }

// Close flushes and closes the storage.
func (s *Storage) Close() error { return s.wal.close() }

// Entry payload: index u64 | term u64 | type u8 | data.
const entryHeader = 17

func encodeEntry(b []byte, e raft.Entry) []byte {
	b = binary.LittleEndian.AppendUint64(b, e.Index)
	b = binary.LittleEndian.AppendUint64(b, e.Term)
	b = append(b, byte(e.Type))
	return append(b, e.Data...)
}

func decodeEntry(p []byte) (raft.Entry, error) {
	if len(p) < entryHeader {
		return raft.Entry{}, fmt.Errorf("%w: entry record of %d bytes", ErrCorrupt, len(p))
	}
	e := raft.Entry{
		Index: binary.LittleEndian.Uint64(p[0:8]),
		Term:  binary.LittleEndian.Uint64(p[8:16]),
		Type:  raft.EntryType(p[16]),
	}
	if len(p) > entryHeader {
		e.Data = append([]byte(nil), p[entryHeader:]...)
	}
	return e, nil
}
