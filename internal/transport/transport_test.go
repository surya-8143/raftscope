package transport

import (
	"io"
	"log/slog"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	raftv1 "github.com/surya-8143/raftscope/gen/raft/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

func TestConvertRoundTrip(t *testing.T) {
	msgs := []raft.Message{
		{Type: raft.MsgVote, From: 1, To: 2, Term: 3, Index: 4, LogTerm: 2},
		{Type: raft.MsgApp, From: 1, To: 3, Term: 5, Index: 9, LogTerm: 4, Commit: 8, ReadSeq: 77,
			Entries: []raft.Entry{{Term: 5, Index: 10, Data: []byte("x")}, {Term: 5, Index: 11}, {Term: 5, Index: 12, Type: raft.EntryConfChange, Data: []byte{1}}}},
		{Type: raft.MsgAppResp, From: 3, To: 1, Term: 5, Index: 9, Reject: true, ConflictIndex: 6, ConflictTerm: 2, ReadSeq: 77},
		{Type: raft.MsgSnap, From: 1, To: 2, Term: 5, SnapMeta: &raft.SnapshotMeta{Index: 100, Term: 4, Voters: []raft.NodeID{1, 2, 3}, Learners: []raft.NodeID{4}},
			Offset: 64, Chunk: []byte("chunk"), Done: true},
		{Type: raft.MsgTimeoutNow, From: 1, To: 2, Term: 6},
		{Type: raft.MsgVote, From: 2, To: 3, Term: 7, Index: 12, LogTerm: 6, Force: true},
	}
	for _, m := range msgs {
		got, err := fromProto(toProto(m))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("round trip changed %v:\n got %+v\nwant %+v", m, got, m)
		}
	}
	if _, err := fromProto(&raftv1.Message{}); err == nil {
		t.Fatal("unspecified message type accepted")
	}
}

// listen opens a TCP listener at addr ("" picks a free port).
func listen(t *testing.T, addr string) (net.Listener, string) {
	t.Helper()
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var lis net.Listener
	var err error
	for range 50 { // the port of a just-stopped server may linger briefly
		if lis, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	return lis, lis.Addr().String()
}

func serve(t *testing.T, lis net.Listener, tr *Transport) *grpc.Server {
	srv := grpc.NewServer()
	raftv1.RegisterRaftPeerServiceServer(srv, tr.Server())
	go srv.Serve(lis)
	return srv
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func recvN(t *testing.T, ch chan raft.Message, n int) []raft.Message {
	t.Helper()
	var out []raft.Message
	deadline := time.After(5 * time.Second)
	for len(out) < n {
		select {
		case m := <-ch:
			out = append(out, m)
		case <-deadline:
			t.Fatalf("received %d of %d messages", len(out), n)
		}
	}
	return out
}

func TestSendAndReconnect(t *testing.T) {
	lis1, addr1 := listen(t, "")
	lis2, addr2 := listen(t, "")
	got1, got2 := make(chan raft.Message, 1000), make(chan raft.Message, 1000)
	peers := map[raft.NodeID]string{1: addr1, 2: addr2}

	t1, err := New(1, peers, func(m raft.Message) { got1 <- m }, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer t1.Close()
	t2, err := New(2, peers, func(m raft.Message) { got2 <- m }, quiet())
	if err != nil {
		t.Fatal(err)
	}
	srv1 := serve(t, lis1, t1)
	defer srv1.Stop()
	srv2 := serve(t, lis2, t2)

	var msgs []raft.Message
	for i := range 100 {
		msgs = append(msgs, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1, Index: uint64(i)})
	}
	t1.Send(msgs)
	for i, m := range recvN(t, got2, 100) {
		if m.Index != uint64(i) {
			t.Fatalf("message %d has index %d: one stream must keep order", i, m.Index)
		}
	}
	t2.Send([]raft.Message{{Type: raft.MsgAppResp, From: 2, To: 1, Term: 1}, {Type: raft.MsgAppResp, From: 2, To: 9, Term: 1}})
	recvN(t, got1, 1)

	// Peer 2 goes away: sending must not block, and messages are dropped.
	srv2.Stop()
	t2.Close()
	start := time.Now()
	for range 10 * queueSize {
		t1.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 2, Term: 1}})
	}
	if time.Since(start) > time.Second {
		t.Fatal("Send blocked while the peer was down")
	}
	if t1.Dropped()[2] == 0 {
		t.Fatal("no messages counted as dropped")
	}

	// Peer 2 comes back on the same address: traffic resumes.
	lis2, _ = listen(t, addr2)
	got2 = make(chan raft.Message, 1000)
	t2, err = New(2, peers, func(m raft.Message) { got2 <- m }, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer t2.Close()
	srv2 = serve(t, lis2, t2)
	defer srv2.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		t1.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 2, Term: 2, Index: 42}})
		select {
		case m := <-got2:
			if m.Term == 2 {
				return
			}
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("no message arrived after the peer restarted")
		}
	}
}

// pair starts two connected transports, 1 and 2, and returns them with
// the channels their handlers deliver into.
func pair(t *testing.T) (t1, t2 *Transport, got1, got2 chan raft.Message) {
	t.Helper()
	lis1, addr1 := listen(t, "")
	lis2, addr2 := listen(t, "")
	got1, got2 = make(chan raft.Message, 10000), make(chan raft.Message, 10000)
	peers := map[raft.NodeID]string{1: addr1, 2: addr2}
	var err error
	if t1, err = New(1, peers, func(m raft.Message) { got1 <- m }, quiet()); err != nil {
		t.Fatal(err)
	}
	if t2, err = New(2, peers, func(m raft.Message) { got2 <- m }, quiet()); err != nil {
		t.Fatal(err)
	}
	srv1, srv2 := serve(t, lis1, t1), serve(t, lis2, t2)
	t.Cleanup(func() { srv1.Stop(); srv2.Stop(); t1.Close(); t2.Close() })
	return t1, t2, got1, got2
}

func appMsgs(from, to raft.NodeID, n int) []raft.Message {
	out := make([]raft.Message, n)
	for i := range out {
		out[i] = raft.Message{Type: raft.MsgApp, From: from, To: to, Term: 1, Index: uint64(i)}
	}
	return out
}

// settle collects what arrives until nothing has for a while.
func settle(ch chan raft.Message) []raft.Message {
	var out []raft.Message
	for {
		select {
		case m := <-ch:
			out = append(out, m)
		case <-time.After(300 * time.Millisecond):
			return out
		}
	}
}

func TestLinkRuleBlock(t *testing.T) {
	t1, t2, got1, got2 := pair(t)
	var mu sync.Mutex
	reasons := map[string]int{}
	t1.OnDrop(func(m raft.Message, reason string) { mu.Lock(); reasons[reason]++; mu.Unlock() })

	// One-way: 1 -> 2 blocked, 2 -> 1 still works.
	t1.SetRules(map[raft.NodeID]LinkRule{2: {Block: true}})
	t1.Send(appMsgs(1, 2, 10))
	t2.Send(appMsgs(2, 1, 10))
	if got := settle(got2); len(got) != 0 {
		t.Fatalf("%d messages crossed a blocked link", len(got))
	}
	recvN(t, got1, 10)

	// Inbound block on 1: 2 -> 1 is cut too.
	t1.SetRules(map[raft.NodeID]LinkRule{2: {Block: true, BlockIn: true}})
	t2.Send(appMsgs(2, 1, 10))
	if got := settle(got1); len(got) != 0 {
		t.Fatalf("%d messages crossed an inbound block", len(got))
	}
	mu.Lock()
	if reasons[DropBlocked] != 10 || reasons[DropBlockedIn] != 10 {
		t.Fatalf("drop reasons: %v", reasons)
	}
	mu.Unlock()

	// Healing restores both directions.
	t1.SetRules(nil)
	t1.Send(appMsgs(1, 2, 5))
	t2.Send(appMsgs(2, 1, 5))
	recvN(t, got2, 5)
	recvN(t, got1, 5)
}

func TestLinkRuleDropAndDuplicate(t *testing.T) {
	t1, _, _, got2 := pair(t)
	t1.SetRules(map[raft.NodeID]LinkRule{2: {DropRate: 0.5}})
	t1.Send(appMsgs(1, 2, 1000))
	if n := len(settle(got2)); n < 350 || n > 650 {
		t.Fatalf("%d of 1000 arrived with a 50%% drop rate", n)
	}
	t1.SetRules(map[raft.NodeID]LinkRule{2: {DupRate: 1}})
	t1.Send(appMsgs(1, 2, 100))
	if n := len(settle(got2)); n != 200 {
		t.Fatalf("%d arrived with every message duplicated, want 200", n)
	}
}

func TestLinkRuleDelayAndReorder(t *testing.T) {
	t1, _, _, got2 := pair(t)
	t1.SetRules(map[raft.NodeID]LinkRule{2: {Delay: 150 * time.Millisecond}})
	start := time.Now()
	t1.Send(appMsgs(1, 2, 1))
	recvN(t, got2, 1)
	if took := time.Since(start); took < 150*time.Millisecond {
		t.Fatalf("delayed message arrived after %v", took)
	}

	t1.SetRules(map[raft.NodeID]LinkRule{2: {ReorderRate: 0.3}})
	for i, m := range appMsgs(1, 2, 200) {
		t1.Send([]raft.Message{m})
		if i%20 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	got := recvN(t, got2, 200)
	inversions := 0
	for i := 1; i < len(got); i++ {
		if got[i].Index < got[i-1].Index {
			inversions++
		}
	}
	if inversions == 0 {
		t.Fatal("no message was reordered")
	}
}

func TestRemovePeer(t *testing.T) {
	t1, _, _, got2 := pair(t)
	t1.RemovePeer(2)
	t1.Send(appMsgs(1, 2, 10))
	if n := len(settle(got2)); n != 0 {
		t.Fatalf("%d messages reached a removed peer", n)
	}
	if _, ok := t1.Peers()[2]; ok {
		t.Fatal("removed peer still listed")
	}
}
