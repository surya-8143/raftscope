package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/surya-8143/raftscope/internal/raft"
)

// A snapshot file holds one state machine snapshot:
//
//	magic "RSSN" | version u8 | index u64 | term u64 |
//	voters u32 | voter ids u64... | learners u32 | learner ids u64... |
//	data length u64 | data | crc32c u32
//
// Version 1 files, written before learners existed, have no learner list.
// It is written to a temporary file, fsynced and renamed into place, so a
// snapshot file that exists is always complete.
const (
	snapDir     = "snap"
	snapExt     = ".snap"
	snapMagic   = "RSSN"
	snapVersion = 2
)

func snapName(index uint64) string { return fmt.Sprintf("%020d%s", index, snapExt) }

func parseSnapName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, snapExt) {
		return 0, false
	}
	idx, err := strconv.ParseUint(strings.TrimSuffix(name, snapExt), 10, 64)
	return idx, err == nil
}

func appendIDs(b []byte, ids []raft.NodeID) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(len(ids)))
	for _, id := range ids {
		b = binary.LittleEndian.AppendUint64(b, uint64(id))
	}
	return b
}

func encodeSnapshot(snap raft.Snapshot) []byte {
	m := snap.Meta
	b := make([]byte, 0, 4+1+8+8+4+8*len(m.Voters)+4+8*len(m.Learners)+8+len(snap.Data)+4)
	b = append(b, snapMagic...)
	b = append(b, snapVersion)
	b = binary.LittleEndian.AppendUint64(b, m.Index)
	b = binary.LittleEndian.AppendUint64(b, m.Term)
	b = appendIDs(b, m.Voters)
	b = appendIDs(b, m.Learners)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(snap.Data)))
	b = append(b, snap.Data...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

// readIDs decodes a list written by appendIDs, returning the rest of p.
func readIDs(p []byte) ([]raft.NodeID, []byte, bool) {
	if len(p) < 4 {
		return nil, nil, false
	}
	n := uint64(binary.LittleEndian.Uint32(p))
	p = p[4:]
	if uint64(len(p)) < 8*n {
		return nil, nil, false
	}
	var ids []raft.NodeID
	for i := uint64(0); i < n; i++ {
		ids = append(ids, raft.NodeID(binary.LittleEndian.Uint64(p[8*i:])))
	}
	return ids, p[8*n:], true
}

func decodeSnapshot(b []byte) (raft.Snapshot, error) {
	bad := func(why string) (raft.Snapshot, error) {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot file: %s", ErrCorrupt, why)
	}
	if len(b) < 4+1+8+8+4+8+4 || string(b[:4]) != snapMagic {
		return bad("bad size or magic")
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, crcTable) != sum {
		return bad("checksum mismatch")
	}
	version := body[4]
	if version != 1 && version != snapVersion {
		return bad(fmt.Sprintf("version %d", version))
	}
	p := body[5:]
	var snap raft.Snapshot
	snap.Meta.Index = binary.LittleEndian.Uint64(p[0:8])
	snap.Meta.Term = binary.LittleEndian.Uint64(p[8:16])
	var ok bool
	if snap.Meta.Voters, p, ok = readIDs(p[16:]); !ok {
		return bad("truncated voter list")
	}
	if version >= 2 {
		if snap.Meta.Learners, p, ok = readIDs(p); !ok {
			return bad("truncated learner list")
		}
	}
	if len(p) < 8 {
		return bad("truncated data length")
	}
	n := binary.LittleEndian.Uint64(p[0:8])
	p = p[8:]
	if uint64(len(p)) != n {
		return bad("data length mismatch")
	}
	if n > 0 {
		snap.Data = append([]byte(nil), p...)
	}
	return snap, nil
}

func writeSnapshotFile(dir string, snap raft.Snapshot, noSync bool) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	final := filepath.Join(dir, snapName(snap.Meta.Index))
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(encodeSnapshot(snap))
	if err == nil && !noSync {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	return syncDir(dir, noSync)
}

func readSnapshotFile(dir string, index, term uint64) (raft.Snapshot, error) {
	b, err := os.ReadFile(filepath.Join(dir, snapName(index)))
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot %d referenced by the WAL: %v", ErrCorrupt, index, err)
	}
	snap, err := decodeSnapshot(b)
	if err != nil {
		return raft.Snapshot{}, err
	}
	if snap.Meta.Index != index || snap.Meta.Term != term {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot file holds %d/%d, WAL expects %d/%d",
			ErrCorrupt, snap.Meta.Index, snap.Meta.Term, index, term)
	}
	return snap, nil
}

// removeSnapshotsExcept deletes every snapshot file (and leftover temporary
// file) other than the one for index keep.
func removeSnapshotsExcept(dir string, keep uint64) error {
	des, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, de := range des {
		name := de.Name()
		if idx, ok := parseSnapName(name); ok && idx == keep {
			continue
		}
		if strings.HasSuffix(name, snapExt) || strings.HasSuffix(name, snapExt+".tmp") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}
