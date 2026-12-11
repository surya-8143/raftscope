package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/surya-8143/raftscope/internal/raft"
)

// The hard state file holds the current term and vote. It is replaced
// atomically: the new contents go to a temporary file, which is fsynced and
// then renamed over the old one, so a crash leaves either the old or the new
// version, never a mix.
//
//	magic "RSHS" | version u8 | term u64 | vote u64 | crc32c u32
const (
	hardStateFile    = "hardstate"
	hardStateTmp     = "hardstate.tmp"
	hardStateMagic   = "RSHS"
	hardStateVersion = 1
	hardStateSize    = 4 + 1 + 8 + 8 + 4
)

func encodeHardState(term uint64, vote raft.NodeID) []byte {
	b := make([]byte, 0, hardStateSize)
	b = append(b, hardStateMagic...)
	b = append(b, hardStateVersion)
	b = binary.LittleEndian.AppendUint64(b, term)
	b = binary.LittleEndian.AppendUint64(b, uint64(vote))
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func decodeHardState(b []byte) (term uint64, vote raft.NodeID, err error) {
	if len(b) != hardStateSize || string(b[:4]) != hardStateMagic {
		return 0, 0, fmt.Errorf("%w: hard state file has bad size or magic", ErrCorrupt)
	}
	if b[4] != hardStateVersion {
		return 0, 0, fmt.Errorf("%w: hard state version %d", ErrCorrupt, b[4])
	}
	if crc32.Checksum(b[:hardStateSize-4], crcTable) != binary.LittleEndian.Uint32(b[hardStateSize-4:]) {
		return 0, 0, fmt.Errorf("%w: hard state checksum mismatch", ErrCorrupt)
	}
	return binary.LittleEndian.Uint64(b[5:13]), raft.NodeID(binary.LittleEndian.Uint64(b[13:21])), nil
}

// readHardState returns the persisted term and vote, or zeros if none were
// ever written.
func readHardState(dir string) (uint64, raft.NodeID, error) {
	b, err := os.ReadFile(filepath.Join(dir, hardStateFile))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, raft.None, nil
	}
	if err != nil {
		return 0, raft.None, err
	}
	return decodeHardState(b)
}

// writeHardState atomically replaces the hard state file.
func writeHardState(dir string, term uint64, vote raft.NodeID, noSync bool) error {
	tmp := filepath.Join(dir, hardStateTmp)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(encodeHardState(term, vote))
	if err == nil && !noSync {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, hardStateFile)); err != nil {
		return err
	}
	return syncDir(dir, noSync)
}
