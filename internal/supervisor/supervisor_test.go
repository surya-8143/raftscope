package supervisor

import (
	"bytes"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/surya-8143/raftscope/internal/raft"
)

// With this variable set, the test binary acts as a node process: it
// prints its arguments and waits to be killed.
const helperEnv = "RAFTSCOPE_SUPERVISOR_HELPER"

func TestMain(m *testing.M) {
	if os.Getenv(helperEnv) != "" {
		os.Stdout.WriteString("args: " + strings.Join(os.Args[1:], " ") + "\n")
		time.Sleep(time.Hour)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestStartKillStopAll(t *testing.T) {
	t.Setenv(helperEnv, "1")
	out := &syncBuf{}
	sup, err := New(Options{Nodes: 3, BasePort: 9500, DataDir: "d", Exe: os.Args[0], NodeArgs: []string{"--tick", "10ms"}, Out: out})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sup.StopAll(0) }) // never leave helpers behind
	for _, id := range sup.IDs() {
		if err := sup.Start(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := sup.Start(1); err == nil {
		t.Fatal("started n1 twice")
	}
	if err := sup.Kill(2); err != nil {
		t.Fatal(err)
	}
	if sup.PID(2) != 0 || sup.PID(1) == 0 {
		t.Fatalf("pids after killing n2: n1=%d n2=%d", sup.PID(1), sup.PID(2))
	}
	if err := sup.Start(2); err != nil {
		t.Fatalf("restart n2: %v", err)
	}
	// Let n1 and n3 print their arguments before everything is killed.
	want := "[n3] args: node --id 3 --peers 1=127.0.0.1:9500,2=127.0.0.1:9501,3=127.0.0.1:9502 --data-dir " +
		sup.DataDir(raft.NodeID(3)) + " --tick 10ms"
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		o := out.String()
		if strings.Contains(o, want) && strings.Contains(o, "[n1] args:") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("processes did not report their arguments:\n%s", o)
		}
	}

	done := make(chan struct{})
	go func() {
		sup.StopAll(0) // must kill every process, not just the first
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("StopAll hung")
	}
	for _, id := range sup.IDs() {
		if sup.PID(id) != 0 {
			t.Fatalf("%v still running", id)
		}
	}
}

func TestWipeForgetAddNode(t *testing.T) {
	t.Setenv(helperEnv, "1")
	out := &syncBuf{}
	sup, err := New(Options{Nodes: 3, BasePort: 9600, DataDir: t.TempDir(), Exe: os.Args[0], Out: out})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sup.StopAll(0) })
	for _, id := range sup.IDs() {
		if err := sup.Start(id); err != nil {
			t.Fatal(err)
		}
	}
	dir := sup.DataDir(2)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/wal", []byte("entries"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := sup.Wipe(2); err == nil {
		t.Fatal("wiped a running node")
	}
	if err := sup.Kill(2); err != nil {
		t.Fatal(err)
	}
	if err := sup.Wipe(2); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("data directory still there: %v", err)
	}
	// Started again, the wiped node joins as a new server.
	if err := sup.Start(2); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		joined := false
		for _, l := range strings.Split(out.String(), "\n") {
			joined = joined || (strings.HasPrefix(l, "[n2] args:") && strings.HasSuffix(strings.TrimSpace(l), "--join"))
		}
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the wiped node did not start with --join:\n%s", out.String())
		}
	}

	if err := sup.Forget(3); err == nil {
		t.Fatal("forgot a running node")
	}
	if err := sup.Kill(3); err != nil {
		t.Fatal(err)
	}
	if err := sup.Forget(3); err != nil {
		t.Fatal(err)
	}
	if ids := sup.IDs(); len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("IDs after forgetting n3: %v", ids)
	}
	if _, ok := sup.Peers()[3]; ok || sup.Addr(3) != "" {
		t.Fatal("n3 is still a peer")
	}
	// IDs are never reused: the next node is n4, not n3.
	if id, addr := sup.AddNode(); id != 4 || addr != "127.0.0.1:9603" {
		t.Fatalf("added %v at %s, want n4 at 127.0.0.1:9603", id, addr)
	}
	if err := sup.Wipe(99); err == nil {
		t.Fatal("wiped an unknown node")
	}
	if err := sup.Forget(99); err == nil {
		t.Fatal("forgot an unknown node")
	}
}
