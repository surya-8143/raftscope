package integration

import (
	"fmt"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/node"
	"github.com/surya-8143/raftscope/internal/raft"
)

func TestBasicOperations(t *testing.T) {
	sizes(t, func(t *testing.T, n int) {
		c := newCluster(t, n, nil)
		cl := c.client()
		ctx := ctx(t)

		if _, err := cl.Put(ctx, "a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		got, err := cl.Get(ctx, "a")
		if err != nil || !got.GetFound() || string(got.GetValue()) != "1" {
			t.Fatalf("get a = %v, %v", got, err)
		}
		if got.GetHeader().GetNodeId() != uint64(c.leader()) {
			t.Fatalf("linearizable read answered by n%d, not the leader", got.GetHeader().GetNodeId())
		}
		if got, err := cl.Get(ctx, "missing"); err != nil || got.GetFound() {
			t.Fatalf("get missing = %v, %v", got, err)
		}

		if r, err := cl.CompareAndSwap(ctx, "a", []byte("0"), []byte("2")); err != nil || r.GetSwapped() || string(r.GetCurrent()) != "1" {
			t.Fatalf("CAS with a wrong expected value: %v, %v", r, err)
		}
		if r, err := cl.CompareAndSwap(ctx, "a", []byte("1"), []byte("2")); err != nil || !r.GetSwapped() {
			t.Fatalf("CAS: %v, %v", r, err)
		}
		if r, err := cl.CompareAndSwap(ctx, "new", nil, []byte("x")); err != nil || !r.GetSwapped() || r.GetFound() {
			t.Fatalf("CAS on an absent key: %v, %v", r, err)
		}
		if r, err := cl.Delete(ctx, "a"); err != nil || !r.GetDeleted() {
			t.Fatalf("delete: %v, %v", r, err)
		}
		if r, err := cl.Delete(ctx, "a"); err != nil || r.GetDeleted() {
			t.Fatalf("second delete: %v, %v", r, err)
		}
		if got, err := cl.Get(ctx, "a"); err != nil || got.GetFound() {
			t.Fatalf("deleted key: %v, %v", got, err)
		}

		// Every node applies the same writes.
		for id := range c.nodes {
			c.eventually(fmt.Sprintf("%v has new=x", id), func() bool {
				v, ok := c.staleValue(cl, id, "new")
				return ok && v == "x"
			})
		}
		if _, err := cl.Put(ctx, "", []byte("x")); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("empty key: %v", err)
		}
	})
}

func TestLeaderFailover(t *testing.T) {
	sizes(t, func(t *testing.T, n int) {
		c := newCluster(t, n, nil)
		cl := c.client()
		ctx := ctx(t)
		if _, err := cl.Put(ctx, "k", []byte("v1")); err != nil {
			t.Fatal(err)
		}
		old := c.leader()
		c.stop(old)

		// The client keeps going: it finds the new leader by itself.
		if _, err := cl.Put(ctx, "k", []byte("v2")); err != nil {
			t.Fatalf("write after the leader died: %v", err)
		}
		if lead := c.leader(); lead == old {
			t.Fatal("stopped node still leads")
		}
		got, err := cl.Get(ctx, "k")
		if err != nil || string(got.GetValue()) != "v2" {
			t.Fatalf("get k = %v, %v", got, err)
		}

		// The old leader comes back and catches up.
		c.restart(old)
		c.eventually("the old leader has k=v2", func() bool {
			v, ok := c.staleValue(cl, old, "k")
			return ok && v == "v2"
		})
	})
}

func rawClient(t *testing.T, addr string) kvv1.KVServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return kvv1.NewKVServiceClient(conn)
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newCluster(t, 3, nil)
	lead := c.leader()
	f := c.follower()
	ctx := ctx(t)
	_, err := rawClient(t, c.peers[f]).Put(ctx, &kvv1.PutRequest{Key: "k", Value: []byte("v")})
	st := status.Convert(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("write to a follower: %v", err)
	}
	var hint *kvv1.NotLeader
	for _, d := range st.Details() {
		if nl, ok := d.(*kvv1.NotLeader); ok {
			hint = nl
		}
	}
	if hint == nil || raft.NodeID(hint.GetLeaderId()) != lead || hint.GetLeaderAddr() != c.peers[lead] {
		t.Fatalf("hint %v, want %v at %s", hint, lead, c.peers[lead])
	}
	// Linearizable reads too must go to the leader...
	if _, err := rawClient(t, c.peers[f]).Get(ctx, &kvv1.GetRequest{Key: "k"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("linearizable read on a follower: %v", err)
	}
	// ...while a stale read is served locally.
	resp, err := rawClient(t, c.peers[f]).Get(ctx, &kvv1.GetRequest{Key: "k", Consistency: kvv1.Consistency_CONSISTENCY_STALE})
	if err != nil || resp.GetHeader().GetNodeId() != uint64(f) {
		t.Fatalf("stale read on a follower: %v, %v", resp, err)
	}
}

// TestExactlyOnce resends one CAS with the same session, to the same
// leader and, after a failover, to the next one. It must execute once.
func TestExactlyOnce(t *testing.T) {
	c := newCluster(t, 3, nil)
	ctx := ctx(t)
	lead := c.leader()
	req := &kvv1.CompareAndSwapRequest{
		Session: &kvv1.Session{ClientId: 42, Seq: 1},
		Key:     "once", ExpectAbsent: true, Value: []byte("first"),
	}
	first, err := rawClient(t, c.peers[lead]).CompareAndSwap(ctx, req)
	if err != nil || !first.GetSwapped() {
		t.Fatalf("first CAS: %v, %v", first, err)
	}
	again, err := rawClient(t, c.peers[lead]).CompareAndSwap(ctx, req)
	if err != nil || !again.GetSwapped() || again.GetHeader().GetIndex() != first.GetHeader().GetIndex() {
		t.Fatalf("duplicate CAS: %v, %v; want the first result (index %d)", again, err, first.GetHeader().GetIndex())
	}

	c.stop(lead)
	next := c.leader()
	again, err = rawClient(t, c.peers[next]).CompareAndSwap(ctx, req)
	if err != nil || !again.GetSwapped() || again.GetHeader().GetIndex() != first.GetHeader().GetIndex() {
		t.Fatalf("duplicate CAS on the new leader: %v, %v", again, err)
	}
	// A new session that skips seq 1 is refused, not executed.
	_, err = rawClient(t, c.peers[next]).Put(ctx, &kvv1.PutRequest{Session: &kvv1.Session{ClientId: 43, Seq: 7}, Key: "once", Value: []byte("x")})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("unknown session at seq 7: %v", err)
	}
	cl := c.client()
	if got, err := cl.Get(ctx, "once"); err != nil || string(got.GetValue()) != "first" {
		t.Fatalf("once = %v, %v", got, err)
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3, func(cfg *node.Config) {
		cfg.SnapshotEvery = 50
		cfg.SnapshotChunkSize = 1 << 10 // several chunks per snapshot
	})
	cl := c.client()
	ctx := ctx(t)
	lagger := c.follower()
	c.stop(lagger)
	for i := range 300 {
		if _, err := cl.Put(ctx, fmt.Sprintf("key%03d", i), []byte(fmt.Sprintf("value %d", i))); err != nil {
			t.Fatal(err)
		}
	}
	s, _ := c.status(c.leader())
	if s.SnapshotsTaken == 0 || s.FirstIndex <= 1 {
		t.Fatalf("leader did not compact: %+v", s)
	}
	c.restart(lagger)
	c.eventually("the restarted node installs a snapshot and catches up", func() bool {
		s, ok := c.status(lagger)
		v, found := c.staleValue(cl, lagger, "key299")
		return ok && s.SnapshotsInstalled > 0 && found && v == "value 299"
	})
	if s, _ := c.status(lagger); s.Keys != 300 {
		t.Fatalf("restarted node has %d keys, want 300", s.Keys)
	}
}

func TestRestartWholeCluster(t *testing.T) {
	c := newCluster(t, 3, func(cfg *node.Config) { cfg.SnapshotEvery = 40 })
	cl := c.client()
	ctx := ctx(t)
	for i := range 100 {
		if _, err := cl.Put(ctx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	// One write whose session we will replay after the restart.
	lead := c.leader()
	req := &kvv1.CompareAndSwapRequest{Session: &kvv1.Session{ClientId: 7, Seq: 1}, Key: "cas", ExpectAbsent: true, Value: []byte("v")}
	first, err := rawClient(t, c.peers[lead]).CompareAndSwap(ctx, req)
	if err != nil {
		t.Fatal(err)
	}

	for id := range c.peers {
		c.stop(id)
	}
	for id := range c.peers {
		c.restart(id)
	}
	for i := range 100 {
		got, err := cl.Get(ctx, fmt.Sprintf("k%d", i))
		if err != nil || string(got.GetValue()) != fmt.Sprint(i) {
			t.Fatalf("k%d after restart = %v, %v", i, got, err)
		}
	}
	again, err := rawClient(t, c.peers[c.leader()]).CompareAndSwap(ctx, req)
	if err != nil || !again.GetSwapped() || again.GetHeader().GetIndex() != first.GetHeader().GetIndex() {
		t.Fatalf("session lost across a restart: %v, %v (first %v)", again, err, first)
	}
}

func TestConcurrentClients(t *testing.T) {
	c := newCluster(t, 3, nil)
	ctx := ctx(t)
	const clients, writes = 8, 40
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for w := range clients {
		cl := c.client()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range writes {
				if _, err := cl.Put(ctx, fmt.Sprintf("c%d", w), []byte(fmt.Sprint(i))); err != nil {
					errs <- err
					return
				}
			}
			// A counter incremented with CAS by every client: lost or
			// repeated increments would show in the final count.
			for range writes {
				for {
					cur, err := cl.Get(ctx, "counter")
					if err != nil {
						errs <- err
						return
					}
					var n int
					var expected []byte
					if cur.GetFound() {
						expected = cur.GetValue()
						fmt.Sscan(string(expected), &n)
					}
					r, err := cl.CompareAndSwap(ctx, "counter", expected, []byte(fmt.Sprint(n+1)))
					if err != nil {
						errs <- err
						return
					}
					if r.GetSwapped() {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	cl := c.client()
	for w := range clients {
		if got, err := cl.Get(ctx, fmt.Sprintf("c%d", w)); err != nil || string(got.GetValue()) != fmt.Sprint(writes-1) {
			t.Fatalf("c%d = %v, %v", w, got, err)
		}
	}
	got, err := cl.Get(ctx, "counter")
	if err != nil || string(got.GetValue()) != fmt.Sprint(clients*writes) {
		t.Fatalf("counter = %v, %v; want %d", got, err, clients*writes)
	}
}

func TestDurableWithFsync(t *testing.T) {
	c := newCluster(t, 3, func(cfg *node.Config) { cfg.NoSync = false })
	cl := c.client()
	ctx := ctx(t)
	for i := range 20 {
		if _, err := cl.Put(ctx, "k", []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	for id := range c.peers {
		c.stop(id)
	}
	for id := range c.peers {
		c.restart(id)
	}
	if got, err := cl.Get(ctx, "k"); err != nil || string(got.GetValue()) != "19" {
		t.Fatalf("k = %v, %v", got, err)
	}
}
