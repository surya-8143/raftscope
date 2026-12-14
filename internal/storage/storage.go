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
	// SyncCommit makes Save fsync when the only change is a higher commit
	// index. By default such a record is written lazily: it becomes durable
	// with the next fsync. Raft does not need the commit index to survive
	// a crash (it is volatile state, relearned from the leader), so losing
	// the latest one only means re-learning it.
	SyncCommit bool
}

// State is what a node recovers on startup.
type State struct {
	HardState raft.HardState
	// Snapshot is the latest snapshot, or nil.
	Snapshot *raft.Snapshot
	// Entries is the log after the snapshot (from index 1 without one).
	Entries []raft.Entry
}

// Storage is a node's stable storage. It is not safe for concurrent use.
//
// Layout of the data directory:
//
//	hardstate        term and vote, replaced atomically
//	wal/<seq>.wal    log entries, the commit index and snapshot markers
//	snap/<index>.snap  the latest snapshot
type Storage struct {
	dir        string
	noSync     bool
	syncCommit bool
	wal        *wal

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
		st                  State
		commit              uint64
		snapIndex, snapTerm uint64
		hasSnap             bool
	)
	replay := func(t recordType, p []byte) error {
		switch t {
		case recEntry:
			e, err := decodeEntry(p)
			if err != nil {
				return err
			}
			last := snapIndex + uint64(len(st.Entries))
			if e.Index <= snapIndex || e.Index > last+1 {
				return fmt.Errorf("%w: entry %d outside (%d, %d]", ErrCorrupt, e.Index, snapIndex, last+1)
			}
			// A rewritten index replaces the suffix from that point on.
			st.Entries = append(st.Entries[:e.Index-snapIndex-1], e)
		case recSnapshot:
			if len(p) != 16 {
				return fmt.Errorf("%w: snapshot record of %d bytes", ErrCorrupt, len(p))
			}
			idx, term := binary.LittleEndian.Uint64(p[0:8]), binary.LittleEndian.Uint64(p[8:16])
			if idx < snapIndex {
				return fmt.Errorf("%w: snapshot %d after snapshot %d", ErrCorrupt, idx, snapIndex)
			}
			// The marker resets the log: SaveSnapshot writes every entry
			// kept after the snapshot right behind it, and a snapshot from
			// the leader replaces the whole log, as it does in the core.
			st.Entries = nil
			snapIndex, snapTerm, hasSnap = idx, term, true
			commit = max(commit, idx)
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

	fail := func(err error) (*Storage, State, error) {
		w.close()
		return nil, State{}, err
	}
	last, lastTerm := snapIndex, snapTerm
	if n := len(st.Entries); n > 0 {
		last, lastTerm = st.Entries[n-1].Index, st.Entries[n-1].Term
	}
	if commit > last {
		return fail(fmt.Errorf("%w: commit %d beyond last index %d", ErrCorrupt, commit, last))
	}
	// The hard state is always written before the entries of a new term,
	// so a log term above the stored term means the files are damaged.
	if lastTerm > term {
		return fail(fmt.Errorf("%w: last entry term %d above stored term %d", ErrCorrupt, lastTerm, term))
	}
	keep := uint64(0) // without a marker, any snapshot file is a leftover
	if hasSnap {
		snap, err := readSnapshotFile(filepath.Join(dir, snapDir), snapIndex, snapTerm)
		if err != nil {
			return fail(err)
		}
		st.Snapshot = &snap
		keep = snapIndex
	}
	// A crash between writing a snapshot file and its WAL marker, or
	// before old files were deleted, leaves files nothing refers to.
	if err := removeSnapshotsExcept(filepath.Join(dir, snapDir), keep); err != nil {
		return fail(err)
	}
	st.HardState = raft.HardState{Term: term, Vote: vote, Commit: commit}
	s := &Storage{dir: dir, noSync: opts.NoSync, syncCommit: opts.SyncCommit, wal: w, term: term, vote: vote, commit: commit}
	return s, st, nil
}

// Save makes a Ready's HardState, Snapshot (received from the leader, or
// nil) and Entries durable, in that order. It must return before the
// Ready's messages are sent. The term and vote are written first, so a
// crash part-way can never leave entries from a term the node does not know
// it reached.
func (s *Storage) Save(hs raft.HardState, snap *raft.Snapshot, ents []raft.Entry) error {
	if !hs.IsEmpty() && (hs.Term != s.term || hs.Vote != s.vote) {
		if err := writeHardState(s.dir, hs.Term, hs.Vote, s.noSync); err != nil {
			return fmt.Errorf("storage: write hard state: %w", err)
		}
		s.term, s.vote = hs.Term, hs.Vote
	}
	if snap != nil {
		// A snapshot from the leader replaces the whole log.
		if err := s.SaveSnapshot(*snap, nil); err != nil {
			return err
		}
	}
	mustSync := false
	for _, e := range ents {
		s.buf = encodeEntry(s.buf[:0], e)
		if err := s.wal.append(recEntry, s.buf); err != nil {
			return err
		}
		mustSync = true
	}
	if !hs.IsEmpty() && hs.Commit > s.commit {
		s.buf = binary.LittleEndian.AppendUint64(s.buf[:0], hs.Commit)
		if err := s.wal.append(recCommit, s.buf); err != nil {
			return err
		}
		s.commit = hs.Commit
		mustSync = mustSync || s.syncCommit
	}
	if !mustSync {
		// Nothing a peer or client may rely on: a buffered commit record
		// rides along with the next fsync.
		return nil
	}
	return s.wal.sync()
}

// Syncs returns how many times the WAL was fsynced since Open.
func (s *Storage) Syncs() uint64 { return s.wal.syncs }

// SaveSnapshot makes snap durable and compacts the log up to it. suffix
// must hold every entry the node keeps after the snapshot (the core's log
// after snap.Meta.Index); they are rewritten into a fresh WAL segment that
// starts with the snapshot marker, after which older segments and
// snapshot files are deleted.
//
// Crash safety: until the marker is durable, recovery ignores the new
// snapshot file and replays the old segments; after it, the marker resets
// the log, so whatever old segments are left over do not matter.
func (s *Storage) SaveSnapshot(snap raft.Snapshot, suffix []raft.Entry) error {
	m := snap.Meta
	if len(suffix) > 0 && suffix[0].Index != m.Index+1 {
		return fmt.Errorf("storage: suffix starts at %d, snapshot is at %d", suffix[0].Index, m.Index)
	}
	snapPath := filepath.Join(s.dir, snapDir)
	if err := writeSnapshotFile(snapPath, snap, s.noSync); err != nil {
		return fmt.Errorf("storage: write snapshot: %w", err)
	}
	seq, err := s.wal.rotate()
	if err != nil {
		return err
	}
	s.buf = binary.LittleEndian.AppendUint64(s.buf[:0], m.Index)
	s.buf = binary.LittleEndian.AppendUint64(s.buf, m.Term)
	if err := s.wal.append(recSnapshot, s.buf); err != nil {
		return err
	}
	for _, e := range suffix {
		s.buf = encodeEntry(s.buf[:0], e)
		if err := s.wal.append(recEntry, s.buf); err != nil {
			return err
		}
	}
	s.commit = max(s.commit, m.Index)
	s.buf = binary.LittleEndian.AppendUint64(s.buf[:0], s.commit)
	if err := s.wal.append(recCommit, s.buf); err != nil {
		return err
	}
	if err := s.wal.sync(); err != nil {
		return err
	}
	if err := s.wal.removeBefore(seq); err != nil {
		return err
	}
	return removeSnapshotsExcept(snapPath, m.Index)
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
