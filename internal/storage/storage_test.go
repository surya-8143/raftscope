package storage

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

func entry(index, term uint64, data string) raft.Entry {
	e := raft.Entry{Index: index, Term: term}
	if data != "" {
		e.Data = []byte(data)
	}
	return e
}

func open(t *testing.T, dir string, opts Options) (*Storage, State) {
	t.Helper()
	s, st, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, st
}

func save(t *testing.T, s *Storage, hs raft.HardState, ents ...raft.Entry) {
	t.Helper()
	if err := s.Save(hs, nil, ents); err != nil {
		t.Fatal(err)
	}
}

func equalEntries(a, b []raft.Entry) bool {
	return slices.EqualFunc(a, b, func(x, y raft.Entry) bool {
		return x.Index == y.Index && x.Term == y.Term && x.Type == y.Type && string(x.Data) == string(y.Data)
	})
}

func segmentPaths(t *testing.T, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(paths)
	return paths
}

func TestRecoveryAfterReboot(t *testing.T) {
	dir := t.TempDir()
	s, st := open(t, dir, Options{})
	if !st.HardState.IsEmpty() || len(st.Entries) != 0 {
		t.Fatalf("fresh storage not empty: %+v", st)
	}
	save(t, s, raft.HardState{Term: 1, Vote: 2}, entry(1, 1, ""), entry(2, 1, "a"), entry(3, 1, "b"))
	save(t, s, raft.HardState{Term: 2, Vote: 3, Commit: 2}, entry(3, 2, "c"), entry(4, 2, "d")) // conflict at 3
	save(t, s, raft.HardState{Term: 2, Vote: 3, Commit: 4})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, st = open(t, dir, Options{})
	want := []raft.Entry{entry(1, 1, ""), entry(2, 1, "a"), entry(3, 2, "c"), entry(4, 2, "d")}
	if st.HardState != (raft.HardState{Term: 2, Vote: 3, Commit: 4}) {
		t.Fatalf("hard state %+v", st.HardState)
	}
	if !equalEntries(st.Entries, want) {
		t.Fatalf("entries %v, want %v", st.Entries, want)
	}
	if st.Entries[0].Data != nil {
		t.Fatal("a no-op entry must come back with nil data")
	}

	// Keep going after a reboot, then reboot again.
	save(t, s, raft.HardState{Term: 3, Vote: 1, Commit: 4}, entry(5, 3, "e"))
	s.Close()
	_, st = open(t, dir, Options{})
	if len(st.Entries) != 5 || st.HardState.Term != 3 || st.HardState.Vote != 1 {
		t.Fatalf("after second reboot: %+v", st)
	}
}

func TestSegmentRollover(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{SegmentSize: 200, NoSync: true})
	var want []raft.Entry
	for i := uint64(1); i <= 100; i++ {
		e := entry(i, 1+i/30, "payload")
		want = append(want, e)
		save(t, s, raft.HardState{Term: e.Term, Commit: min(i-1, 50)}, e)
	}
	// Overwrite a suffix that spans several segments.
	var repl []raft.Entry
	for i := uint64(60); i <= 70; i++ {
		repl = append(repl, entry(i, 9, "new"))
	}
	save(t, s, raft.HardState{Term: 9, Commit: 59}, repl...)
	want = append(want[:59], repl...)
	if s.Segments() < 10 {
		t.Fatalf("expected many segments, got %d", s.Segments())
	}
	s.Close()

	_, st := open(t, dir, Options{SegmentSize: 200})
	if !equalEntries(st.Entries, want) {
		t.Fatalf("recovered %d entries, want %d", len(st.Entries), len(want))
	}
	if st.HardState.Commit != 59 {
		t.Fatalf("commit %d, want 59 (the highest persisted)", st.HardState.Commit)
	}
}

// writeThree saves three entries in separate syncs and returns the
// segment file and the file size after each sync.
func writeThree(t *testing.T) (dir, seg string, sizes []int64) {
	t.Helper()
	dir = t.TempDir()
	s, _ := open(t, dir, Options{})
	for i := uint64(1); i <= 3; i++ {
		save(t, s, raft.HardState{Term: 1}, entry(i, 1, "some data"))
		seg = segmentPaths(t, dir)[0]
		fi, err := os.Stat(seg)
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, fi.Size())
	}
	s.Close()
	return dir, seg, sizes
}

func TestTornWrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, seg string, sizes []int64)
	}{
		{"cut inside last payload", func(t *testing.T, seg string, sizes []int64) {
			os.Truncate(seg, sizes[2]-3)
		}},
		{"cut inside last header", func(t *testing.T, seg string, sizes []int64) {
			os.Truncate(seg, sizes[1]+4)
		}},
		{"zero-filled tail", func(t *testing.T, seg string, sizes []int64) {
			os.Truncate(seg, sizes[1])
			f, _ := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0)
			f.Write(make([]byte, 100))
			f.Close()
		}},
		{"last record checksum mismatch", func(t *testing.T, seg string, sizes []int64) {
			flipByte(t, seg, sizes[2]-1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, seg, sizes := writeThree(t)
			tc.damage(t, seg, sizes)

			s, st := open(t, dir, Options{})
			if len(st.Entries) != 2 {
				t.Fatalf("recovered %d entries, want 2 (the torn third dropped)", len(st.Entries))
			}
			if fi, _ := os.Stat(seg); fi.Size() != sizes[1] {
				t.Fatalf("segment is %d bytes after repair, want %d", fi.Size(), sizes[1])
			}
			// The log continues cleanly after the repair.
			save(t, s, raft.HardState{Term: 1}, entry(3, 1, "rewritten"))
			s.Close()
			_, st = open(t, dir, Options{})
			if len(st.Entries) != 3 || string(st.Entries[2].Data) != "rewritten" {
				t.Fatalf("after repair and append: %v", st.Entries)
			}
		})
	}
}

func flipByte(t *testing.T, path string, off int64) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[off] ^= 0xff
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestBadCRC(t *testing.T) {
	t.Run("middle record of last segment", func(t *testing.T) {
		dir, seg, sizes := writeThree(t)
		flipByte(t, seg, sizes[0]+headerSize+2) // inside record 2
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
	t.Run("record in an older segment", func(t *testing.T) {
		dir := t.TempDir()
		s, _ := open(t, dir, Options{SegmentSize: 50, NoSync: true})
		for i := uint64(1); i <= 5; i++ {
			save(t, s, raft.HardState{Term: 1}, entry(i, 1, "0123456789012345678901234567890123456789"))
		}
		s.Close()
		segs := segmentPaths(t, dir)
		if len(segs) < 3 {
			t.Fatalf("want several segments, got %d", len(segs))
		}
		// Even the final record of a non-final segment is not a torn write.
		fi, _ := os.Stat(segs[0])
		flipByte(t, segs[0], fi.Size()-1)
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
	t.Run("garbage length", func(t *testing.T) {
		dir, seg, sizes := writeThree(t)
		b, _ := os.ReadFile(seg)
		b[sizes[0]+3] = 0x7f // record 2's length becomes enormous
		os.WriteFile(seg, b, 0o644)
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
	t.Run("hard state file", func(t *testing.T) {
		dir, _, _ := writeThree(t)
		flipByte(t, filepath.Join(dir, hardStateFile), 6)
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open = %v, want ErrCorrupt", err)
		}
	})
}

func TestHardStateReplacedAtomically(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 4, Vote: 2})
	s.Close()
	// A crash while writing the next version leaves a partial temp file
	// behind; the previous version must still be read.
	if err := os.WriteFile(filepath.Join(dir, hardStateTmp), []byte("RSHS\x01\x05"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, st := open(t, dir, Options{})
	if st.HardState.Term != 4 || st.HardState.Vote != 2 {
		t.Fatalf("hard state %+v, want term 4 vote n2", st.HardState)
	}
	// The next write replaces the stale temp file.
	save(t, s, raft.HardState{Term: 5, Vote: 3})
	s.Close()
	_, st = open(t, dir, Options{})
	if st.HardState.Term != 5 || st.HardState.Vote != 3 {
		t.Fatalf("hard state %+v, want term 5 vote n3", st.HardState)
	}
}

func TestLogTermAboveHardStateIsCorrupt(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 2}, entry(1, 2, "x"))
	s.Close()
	// Replace the hard state with an older term.
	if err := writeHardState(dir, 1, raft.None, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
}

func TestEntryGapIsCorrupt(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 1}, entry(1, 1, "x"), entry(3, 1, "gap"))
	s.Close()
	if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
}

// crashCopy copies what is on disk in dir right now (not what is buffered
// in memory) to a new directory, as if the process had crashed.
func crashCopy(t *testing.T, dir string) string {
	t.Helper()
	dst := t.TempDir()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func TestCommitOnlySaveIsLazy(t *testing.T) {
	dir := t.TempDir()
	s, _ := open(t, dir, Options{})
	save(t, s, raft.HardState{Term: 1, Vote: 1, Commit: 0}, entry(1, 1, ""), entry(2, 1, "a"))
	base := s.Syncs()
	save(t, s, raft.HardState{Term: 1, Vote: 1, Commit: 2})
	if s.Syncs() != base {
		t.Fatalf("a commit-only save fsynced (%d -> %d)", base, s.Syncs())
	}
	// A crash now loses the commit record, which Raft tolerates: the
	// entries are durable and the commit index is relearned.
	_, st := open(t, crashCopy(t, dir), Options{})
	if len(st.Entries) != 2 || st.HardState.Commit != 0 {
		t.Fatalf("after a crash: %d entries, commit %d; want 2 entries, commit 0", len(st.Entries), st.HardState.Commit)
	}
	// The next save with entries makes the commit record durable too.
	save(t, s, raft.HardState{Term: 1, Vote: 1, Commit: 2}, entry(3, 1, "b"))
	if s.Syncs() != base+1 {
		t.Fatalf("syncs = %d, want %d", s.Syncs(), base+1)
	}
	_, st = open(t, crashCopy(t, dir), Options{})
	if len(st.Entries) != 3 || st.HardState.Commit != 2 {
		t.Fatalf("after the next fsync and a crash: %d entries, commit %d; want 3, 2", len(st.Entries), st.HardState.Commit)
	}

	// SyncCommit restores an fsync per commit-only save.
	s2, _ := open(t, t.TempDir(), Options{SyncCommit: true})
	save(t, s2, raft.HardState{Term: 1, Vote: 1}, entry(1, 1, ""))
	before := s2.Syncs()
	save(t, s2, raft.HardState{Term: 1, Vote: 1, Commit: 1})
	if s2.Syncs() != before+1 {
		t.Fatalf("with SyncCommit a commit-only save made %d fsyncs, want 1", s2.Syncs()-before)
	}
}
