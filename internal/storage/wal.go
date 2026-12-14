// Package storage persists a Raft node's state: a segmented write-ahead log
// for entries and a small atomically replaced file for the term and vote.
package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Record layout on disk:
//
//	+---------+---------+------+---------+
//	| len u32 | crc u32 | type | payload |
//	+---------+---------+------+---------+
//
// len is the payload length. crc is CRC-32C (Castagnoli) over the type byte
// and the payload. Integers are little-endian.
const (
	headerSize = 9
	// maxRecordSize guards against a corrupt length field asking for a
	// huge allocation.
	maxRecordSize = 64 << 20
)

// recordType identifies a WAL record.
type recordType uint8

const (
	// recEntry holds one log entry. An entry at an index at or below the
	// current last index replaces everything from that index on.
	recEntry recordType = 1
	// recCommit holds the commit index.
	recCommit recordType = 2
	// recSnapshot marks that the state up to (index, term) now lives in a
	// snapshot file. Replay keeps the entries after the marker point if the
	// log holds that entry, and discards the whole log otherwise.
	recSnapshot recordType = 3
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports damage that cannot be explained by a torn final write.
var ErrCorrupt = errors.New("storage: wal corrupt")

const segmentExt = ".wal"

func segmentName(seq uint64) string { return fmt.Sprintf("%016d%s", seq, segmentExt) }

func parseSegmentName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, segmentExt) {
		return 0, false
	}
	seq, err := strconv.ParseUint(strings.TrimSuffix(name, segmentExt), 10, 64)
	return seq, err == nil
}

// wal is an append-only log split into numbered segment files. Records are
// buffered until sync, which flushes and fsyncs them. A new segment is
// started after a sync once the current one exceeds the size limit.
type wal struct {
	dir         string
	segmentSize int64
	noSync      bool

	seqs []uint64 // every segment, ascending; the last one is open
	f    *os.File
	bw   *bufio.Writer
	size int64
	buf  []byte
	// syncs counts fsyncs of segment files (directory syncs excluded).
	syncs uint64
}

// openWAL opens (or creates) the WAL in dir, replaying every record into fn
// in order. A torn record at the end of the last segment, left by a crash
// in the middle of a write, is cut off; damage anywhere else is ErrCorrupt.
func openWAL(dir string, segmentSize int64, noSync bool, fn func(recordType, []byte) error) (*wal, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w := &wal{dir: dir, segmentSize: segmentSize, noSync: noSync}
	names, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, de := range names {
		if seq, ok := parseSegmentName(de.Name()); ok && !de.IsDir() {
			w.seqs = append(w.seqs, seq)
		}
	}
	slices.Sort(w.seqs)

	for i, seq := range w.seqs {
		last := i == len(w.seqs)-1
		good, err := replaySegment(filepath.Join(dir, segmentName(seq)), last, fn)
		if err != nil {
			return nil, err
		}
		if last {
			if err := w.openForAppend(seq, good); err != nil {
				return nil, err
			}
		}
	}
	if w.f == nil {
		if err := w.createSegment(1); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// replaySegment feeds every record of one segment to fn and returns the
// offset just past the last good record.
func replaySegment(path string, last bool, fn func(recordType, []byte) error) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var off int64
	for off < int64(len(data)) {
		rest := data[off:]
		torn := func(reason string) (int64, error) {
			if last && tornTail(rest) {
				return off, nil
			}
			return 0, fmt.Errorf("%w: %s at offset %d of %s", ErrCorrupt, reason, off, filepath.Base(path))
		}
		if len(rest) < headerSize {
			return torn("short header")
		}
		n := binary.LittleEndian.Uint32(rest[0:4])
		sum := binary.LittleEndian.Uint32(rest[4:8])
		if n > maxRecordSize {
			return torn("bad record length")
		}
		end := headerSize + int64(n)
		if int64(len(rest)) < end {
			return torn("short record")
		}
		if crc32.Checksum(rest[8:end], crcTable) != sum {
			// A checksum mismatch in the final record is a torn write;
			// with more records after it, the file is damaged.
			if last && end == int64(len(rest)) {
				return off, nil
			}
			return torn("checksum mismatch")
		}
		if err := fn(recordType(rest[8]), rest[headerSize:end]); err != nil {
			return 0, fmt.Errorf("%s at offset %d: %w", filepath.Base(path), off, err)
		}
		off += end
	}
	return off, nil
}

// tornTail reports whether b looks like the remains of an interrupted
// append: a cut-off header, a record whose payload is cut off, or
// zero-filled space. A garbage length is not something an interrupted
// append produces, so it counts as corruption.
func tornTail(b []byte) bool {
	if len(b) < headerSize {
		return true
	}
	allZero := true
	for _, c := range b {
		if c != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		return true
	}
	n := binary.LittleEndian.Uint32(b[0:4])
	return n <= maxRecordSize && int64(len(b)) < headerSize+int64(n)
}

func (w *wal) openForAppend(seq uint64, good int64) error {
	path := filepath.Join(w.dir, segmentName(seq))
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if st.Size() != good {
		// Cut off the torn tail so new records follow the last good one.
		if err := f.Truncate(good); err != nil {
			f.Close()
			return err
		}
		if err := w.fsync(f); err != nil {
			f.Close()
			return err
		}
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	w.f, w.size = f, good
	w.bw = bufio.NewWriterSize(f, 64<<10)
	return nil
}

func (w *wal) createSegment(seq uint64) error {
	path := filepath.Join(w.dir, segmentName(seq))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := syncDir(w.dir, w.noSync); err != nil {
		f.Close()
		return err
	}
	w.seqs = append(w.seqs, seq)
	w.f, w.size = f, 0
	if w.bw == nil {
		w.bw = bufio.NewWriterSize(f, 64<<10)
	} else {
		w.bw.Reset(f)
	}
	return nil
}

// append buffers one record.
func (w *wal) append(t recordType, payload []byte) error {
	if len(payload) > maxRecordSize {
		return fmt.Errorf("storage: record of %d bytes exceeds the %d byte limit", len(payload), maxRecordSize)
	}
	w.buf = w.buf[:0]
	w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(payload)))
	w.buf = binary.LittleEndian.AppendUint32(w.buf, 0)
	w.buf = append(w.buf, byte(t))
	w.buf = append(w.buf, payload...)
	binary.LittleEndian.PutUint32(w.buf[4:8], crc32.Checksum(w.buf[8:], crcTable))
	n, err := w.bw.Write(w.buf)
	w.size += int64(n)
	return err
}

// sync makes every appended record durable, then rolls over to a new
// segment if the current one is full.
func (w *wal) sync() error {
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if err := w.fsync(w.f); err != nil {
		return err
	}
	if w.size >= w.segmentSize {
		if err := w.f.Close(); err != nil {
			return err
		}
		return w.createSegment(w.seqs[len(w.seqs)-1] + 1)
	}
	return nil
}

func (w *wal) fsync(f *os.File) error {
	w.syncs++
	if w.noSync {
		return nil
	}
	return f.Sync()
}

func (w *wal) close() error {
	if w.f == nil {
		return nil
	}
	err := w.bw.Flush()
	if serr := w.fsync(w.f); err == nil {
		err = serr
	}
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	w.f = nil
	return err
}

// segments returns the number of segment files.
func (w *wal) segments() int { return len(w.seqs) }

// rotate makes everything so far durable and starts a new segment. It
// returns the new segment's sequence number.
func (w *wal) rotate() (uint64, error) {
	if err := w.bw.Flush(); err != nil {
		return 0, err
	}
	if err := w.fsync(w.f); err != nil {
		return 0, err
	}
	if err := w.f.Close(); err != nil {
		return 0, err
	}
	seq := w.seqs[len(w.seqs)-1] + 1
	return seq, w.createSegment(seq)
}

// removeBefore deletes every segment older than seq. It deletes the newest
// first, so a crash part-way leaves the oldest segments, which still replay
// as a valid (older) history that the newer snapshot marker then resets.
func (w *wal) removeBefore(seq uint64) error {
	keep := w.seqs[:0:0]
	var old []uint64
	for _, s := range w.seqs {
		if s < seq {
			old = append(old, s)
		} else {
			keep = append(keep, s)
		}
	}
	for i := len(old) - 1; i >= 0; i-- {
		if err := os.Remove(filepath.Join(w.dir, segmentName(old[i]))); err != nil {
			return err
		}
	}
	w.seqs = keep
	return syncDir(w.dir, w.noSync)
}
