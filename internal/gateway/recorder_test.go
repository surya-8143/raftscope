package gateway

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func readRecording(t *testing.T, path string) []Message {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []Message
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var m Message
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("line %d of %s: %v", len(out)+1, path, err)
		}
		out = append(out, m)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRecorder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "rec")
	hellos := 0
	r := newRecorder(dir, 1<<20, func() Message {
		hellos++
		return Message{Type: MsgHello, Version: FormatVersion, Cluster: &ClusterView{Nodes: []NodeView{{ID: 1}}}}
	})
	if list, err := r.list(); err != nil || len(list) != 0 {
		t.Fatalf("list before start: %v, %v", list, err)
	}
	first, err := r.start()
	if err != nil {
		t.Fatal(err)
	}
	h := newHub(r)
	h.broadcast(Message{Type: MsgStatus, Cluster: &ClusterView{Leader: 1}})
	h.broadcast(Message{Type: MsgStatus, Cluster: &ClusterView{Leader: 2}}) // too soon: thinned out
	h.addEvents([]Event{{Node: 1, Type: "became_leader", Term: 2}})
	h.flush()
	h.broadcast(Message{Type: MsgAction, Action: &Action{Kind: "kill", Node: 3, Detail: "killed n3", Source: "api", OK: true}})

	// A second recording in the same second gets another name.
	second, err := r.start()
	if err != nil {
		t.Fatal(err)
	}
	if second == first || !strings.HasPrefix(second, "session-") || !strings.HasSuffix(second, ".ndjson") {
		t.Fatalf("recordings %q then %q", first, second)
	}
	got := readRecording(t, filepath.Join(dir, first))
	types := []string{}
	for _, m := range got {
		types = append(types, m.Type)
	}
	if strings.Join(types, ",") != "hello,status,events,action" {
		t.Fatalf("recorded %v", types)
	}
	if got[0].Recording != first || got[0].Version != FormatVersion || got[0].T == 0 {
		t.Fatalf("hello %+v", got[0])
	}
	if got[1].Cluster.Leader != 1 || got[2].Events[0].Term != 2 || got[3].Action.Node != 3 {
		t.Fatalf("recorded %+v", got)
	}

	list, err := r.list()
	if err != nil || len(list) != 2 {
		t.Fatalf("list: %v, %v", list, err)
	}
	cur := 0
	for _, info := range list {
		if info.Current {
			cur++
			if info.Name != second {
				t.Fatalf("current recording is %q, want %q", info.Name, second)
			}
		}
	}
	if cur != 1 {
		t.Fatalf("%d current recordings", cur)
	}

	for _, bad := range []string{"", "../x.ndjson", `..\x.ndjson`, "a/b.ndjson", "C:x.ndjson", "session.txt", "missing.ndjson"} {
		if _, err := r.path(bad); !errors.Is(err, errBadRecording) {
			t.Errorf("path(%q) = %v, want errBadRecording", bad, err)
		}
	}
	if err := r.remove(second); !errors.Is(err, errBadRequest) {
		t.Fatalf("removing the current recording: %v", err)
	}
	if err := r.remove(first); err != nil {
		t.Fatal(err)
	}
	if _, err := r.path(first); !errors.Is(err, errBadRecording) {
		t.Fatalf("removed recording still found: %v", err)
	}
	r.close()
	if r.current() != "" || hellos != 2 {
		t.Fatalf("after close: current %q, %d hellos", r.current(), hellos)
	}
	h.broadcast(Message{Type: MsgAction, Action: &Action{Kind: "kill"}}) // ignored once closed
}

// A recording stops at its size limit, with a note saying so.
func TestRecorderLimit(t *testing.T) {
	dir := t.TempDir()
	r := newRecorder(dir, 4096, func() Message { return Message{Type: MsgHello} })
	name, err := r.start()
	if err != nil {
		t.Fatal(err)
	}
	h := newHub(r)
	for range 200 {
		h.broadcast(Message{Type: MsgAction, Action: &Action{Kind: "kv", Detail: strings.Repeat("x", 50)}})
	}
	r.close()
	got := readRecording(t, filepath.Join(dir, name))
	last := got[len(got)-1]
	if last.Type != MsgError || !strings.Contains(last.Error, "size limit") {
		t.Fatalf("last line %+v, want the size-limit note", last)
	}
	info, _ := os.Stat(filepath.Join(dir, name))
	if info.Size() > 4096+200 || len(got) < 10 {
		t.Fatalf("%d bytes, %d lines", info.Size(), len(got))
	}
}

// Status snapshots are kept once a second.
func TestRecorderThinsStatus(t *testing.T) {
	if testing.Short() {
		t.Skip("waits a second")
	}
	dir := t.TempDir()
	r := newRecorder(dir, 1<<20, func() Message { return Message{Type: MsgHello} })
	name, _ := r.start()
	h := newHub(r)
	deadline := time.Now().Add(1100 * time.Millisecond)
	for time.Now().Before(deadline) {
		h.broadcast(Message{Type: MsgStatus})
		time.Sleep(10 * time.Millisecond)
	}
	r.close()
	n := 0
	for _, m := range readRecording(t, filepath.Join(dir, name)) {
		if m.Type == MsgStatus {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("%d status lines in 1.1 s, want 2", n)
	}
}
