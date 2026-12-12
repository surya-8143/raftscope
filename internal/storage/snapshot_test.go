package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

func snapshot(index, term uint64, data string) raft.Snapshot {
	return raft.Snapshot{Meta: raft.SnapshotMeta{Index: index, Term: term, Voters: []raft.NodeID{1, 2, 3}, Learners: []raft.NodeID{7}}, Data: []byte(data)}
}

func sameSnapshot(a *raft.Snapshot, b raft.Snapshot) bool {
	return a != nil && a.Meta.Index == b.Meta.Index && a.Meta.Term == b.Meta.Term &&
		slices.Equal(a.Meta.Voters, b.Meta.Voters) && slices.Equal(a.Meta.Learners, b.Meta.Learners) &&
		string(a.Data) == string(b.Data)
}

func entries(lo, hi, term uint64) []raft.Entry {
	var out []raft.Entry
	for i := lo; i <= hi; i++ {
		out = append(out, entry(i, term, "payload"))
	}
	return out
}

func snapFiles(t *testing.T, dir string) []string {
	t.Helper()
	des, err := os.ReadDir(filepath.Join(dir, snapDir))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var names []string
	for _, de := range des {
		names = append(names, de.Name())
	}
	return names
}

// readFiles returns the contents of every file in dir/wal.
func readFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	for _, p := range segmentPaths(t, dir) {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		files[p] = b
	}
	return files
}

func writeFiles(t *testing.T, files map[string][]byte) {
	t.Helper()
	for p, b := range files {
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSnapshotRecovery(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{SegmentSize: 256})
	for _, e := range entries(1, 20, 2) {
		save(t, s, raft.HardState{Term: 2, Vote: 1, Commit: min(e.Index, 15)}, e)
	}
	if s.Segments() < 3 {
		t.Fatalf("expected several segments, got %d", s.Segments())
	}
	before := readFiles(t, dir)
	snap := snapshot(10, 2, "state at 10")
	if err := s.SaveSnapshot(snap, entries(11, 20, 2)); err != nil {
		t.Fatal(err)
	}
	for _, p := range segmentPaths(t, dir) {
		if _, ok := before[p]; ok {
			t.Fatalf("segment %s survived compaction", filepath.Base(p))
		}
	}
	save(t, s, raft.HardState{Term: 2, Vote: 1, Commit: 21}, entries(21, 22, 2)...)
	s.Close()

	s, st := open(t, dir, Options{SegmentSize: 256})
	if !sameSnapshot(st.Snapshot, snap) {
		t.Fatalf("recovered snapshot %+v", st.Snapshot)
	}
	if !equalEntries(st.Entries, entries(11, 22, 2)) || st.HardState != (raft.HardState{Term: 2, Vote: 1, Commit: 21}) {
		t.Fatalf("recovered %d entries from %d, hard state %+v", len(st.Entries), st.Entries[0].Index, st.HardState)
	}

	// A second snapshot replaces the first, file and all.
	snap2 := snapshot(20, 2, "state at 20")
	if err := s.SaveSnapshot(snap2, entries(21, 22, 2)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	_, st = open(t, dir, Options{SegmentSize: 256})
	if !sameSnapshot(st.Snapshot, snap2) || !equalEntries(st.Entries, entries(21, 22, 2)) {
		t.Fatalf("after second snapshot: %+v", st)
	}
	if got := snapFiles(t, dir); !slices.Equal(got, []string{snapName(20)}) {
		t.Fatalf("snapshot files %v, want only the newest", got)
	}
}

func TestSnapshotFromLeaderReplacesLog(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 1, Commit: 3}, entries(1, 5, 1)...)
	snap := snapshot(30, 3, "leader state")
	// Entry 5 matches nothing in the snapshot's log; the core dropped its
	// whole log, and storage must do the same.
	if err := s.Save(raft.HardState{Term: 3, Commit: 30}, &snap, nil); err != nil {
		t.Fatal(err)
	}
	save(t, s, raft.HardState{Term: 3, Commit: 31}, entry(31, 3, "x"))
	s.Close()

	_, st := open(t, dir, Options{})
	if !sameSnapshot(st.Snapshot, snap) || !equalEntries(st.Entries, []raft.Entry{entry(31, 3, "x")}) {
		t.Fatalf("recovered %+v", st)
	}
	if st.HardState != (raft.HardState{Term: 3, Commit: 31}) {
		t.Fatalf("hard state %+v", st.HardState)
	}
}

func TestSnapshotMarkerResetsLog(t *testing.T) {
	// Even when the old log holds the snapshot's last entry, a snapshot
	// saved without a suffix leaves no entries behind it.
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 1, Commit: 2}, entries(1, 6, 1)...)
	snap := snapshot(4, 1, "s")
	if err := s.Save(raft.HardState{Term: 1, Commit: 4}, &snap, nil); err != nil {
		t.Fatal(err)
	}
	s.Close()
	_, st := open(t, dir, Options{})
	if len(st.Entries) != 0 || st.HardState.Commit != 4 {
		t.Fatalf("recovered %v, commit %d", st.Entries, st.HardState.Commit)
	}
}

// prepareCrash saves 20 entries over several segments and returns the
// directory, the open storage and a copy of its segment files.
func prepareCrash(t *testing.T) (string, *Storage, map[string][]byte) {
	t.Helper()
	dir := t.TempDir()
	s, _ := open(t, dir, Options{SegmentSize: 256})
	for _, e := range entries(1, 20, 2) {
		save(t, s, raft.HardState{Term: 2, Commit: min(e.Index, 15)}, e)
	}
	if s.Segments() < 3 {
		t.Fatalf("expected several segments, got %d", s.Segments())
	}
	return dir, s, readFiles(t, dir)
}

func TestCrashBeforeSnapshotMarkerIsDurable(t *testing.T) {
	dir, s, before := prepareCrash(t)
	if err := s.SaveSnapshot(snapshot(10, 2, "s"), entries(11, 20, 2)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	// Model the crash: the first new segment only got part of its marker
	// to disk, nothing after it exists, and the old segments were never
	// deleted.
	var created []string
	for _, p := range segmentPaths(t, dir) {
		if _, ok := before[p]; !ok {
			created = append(created, p)
		}
	}
	for _, p := range created[1:] {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Truncate(created[0], headerSize+5); err != nil {
		t.Fatal(err)
	}
	writeFiles(t, before)

	_, st := open(t, dir, Options{SegmentSize: 256})
	if st.Snapshot != nil || !equalEntries(st.Entries, entries(1, 20, 2)) || st.HardState.Commit != 15 {
		t.Fatalf("recovered snapshot %v, %d entries, commit %d; want the state before the snapshot",
			st.Snapshot, len(st.Entries), st.HardState.Commit)
	}
	if got := snapFiles(t, dir); len(got) != 0 {
		t.Fatalf("snapshot file nothing refers to was kept: %v", got)
	}
}

func TestCrashWhileDeletingOldSegments(t *testing.T) {
	dir, s, before := prepareCrash(t)
	snap := snapshot(10, 2, "s")
	if err := s.SaveSnapshot(snap, entries(11, 20, 2)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	// Segments are deleted newest first, so a crash leaves the oldest ones.
	var names []string
	for p := range before {
		names = append(names, p)
	}
	slices.Sort(names)
	for keep := 1; keep <= len(names); keep++ {
		t.Run("", func(t *testing.T) {
			for _, p := range names[:keep] {
				if err := os.WriteFile(p, before[p], 0o644); err != nil {
					t.Fatal(err)
				}
			}
			s, st := open(t, dir, Options{SegmentSize: 256})
			s.Close()
			if !sameSnapshot(st.Snapshot, snap) || !equalEntries(st.Entries, entries(11, 20, 2)) || st.HardState.Commit != 15 {
				t.Fatalf("with %d old segments left: snapshot %v, %d entries, commit %d",
					keep, st.Snapshot, len(st.Entries), st.HardState.Commit)
			}
		})
	}
}

func TestStraySnapshotFilesAreRemoved(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 1, Commit: 1}, entries(1, 3, 1)...)
	s.Close()
	// A crash after writing a snapshot file but before its marker, and one
	// in the middle of writing the temporary file.
	if err := writeSnapshotFile(filepath.Join(dir, snapDir), snapshot(2, 1, "s"), true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, snapDir, snapName(3)+".tmp"), []byte("half"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, st := open(t, dir, Options{})
	if st.Snapshot != nil || len(st.Entries) != 3 {
		t.Fatalf("recovered %+v", st)
	}
	if got := snapFiles(t, dir); len(got) != 0 {
		t.Fatalf("stray files kept: %v", got)
	}
}

func TestDamagedSnapshotFileIsCorrupt(t *testing.T) {
	setup := func(t *testing.T) (dir, path string) {
		dir = t.TempDir()
		s, _ := open(t, dir, Options{})
		save(t, s, raft.HardState{Term: 1, Commit: 3}, entries(1, 3, 1)...)
		if err := s.SaveSnapshot(snapshot(3, 1, "some state"), nil); err != nil {
			t.Fatal(err)
		}
		s.Close()
		return dir, filepath.Join(dir, snapDir, snapName(3))
	}
	t.Run("bit flip", func(t *testing.T) {
		dir, path := setup(t)
		flipByte(t, path, 30)
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
	t.Run("missing", func(t *testing.T) {
		dir, path := setup(t)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
	t.Run("truncated", func(t *testing.T) {
		dir, path := setup(t)
		if err := os.Truncate(path, 20); err != nil {
			t.Fatal(err)
		}
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
}

func TestSnapshotSuffixMustFollowIt(t *testing.T) {
	s, _ := open(t, t.TempDir(), Options{})
	save(t, s, raft.HardState{Term: 1, Commit: 5}, entries(1, 8, 1)...)
	if err := s.SaveSnapshot(snapshot(5, 1, "s"), entries(7, 8, 1)); err == nil {
		t.Fatal("a suffix with a gap after the snapshot must be refused")
	}
}

func TestSnapshotFileEncoding(t *testing.T) {
	for _, snap := range []raft.Snapshot{
		snapshot(10, 3, "state"),
		{Meta: raft.SnapshotMeta{Index: 1, Term: 1, Voters: []raft.NodeID{4}}},
	} {
		got, err := decodeSnapshot(encodeSnapshot(snap))
		if err != nil || !sameSnapshot(&got, snap) {
			t.Fatalf("round trip of %+v: got %+v, %v", snap.Meta, got.Meta, err)
		}
	}

	// A version 1 file (no learner list) still reads.
	v1 := []byte(snapMagic)
	v1 = append(v1, 1)
	v1 = binary.LittleEndian.AppendUint64(v1, 10)
	v1 = binary.LittleEndian.AppendUint64(v1, 3)
	v1 = appendIDs(v1, []raft.NodeID{1, 2, 3})
	v1 = binary.LittleEndian.AppendUint64(v1, 5)
	v1 = append(v1, "state"...)
	v1 = binary.LittleEndian.AppendUint32(v1, crc32.Checksum(v1, crcTable))
	got, err := decodeSnapshot(v1)
	if err != nil || got.Meta.Index != 10 || !slices.Equal(got.Meta.Voters, []raft.NodeID{1, 2, 3}) ||
		got.Meta.Learners != nil || string(got.Data) != "state" {
		t.Fatalf("version 1 file: got %+v, %v", got, err)
	}
}
