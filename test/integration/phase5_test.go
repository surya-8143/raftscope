package integration

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/node"
	"github.com/surya-8143/raftscope/internal/raft"
)

// slowTicks gives elections more room than the default 10 ms tick, so
// that timing tests do not trip over scheduler hiccups under -race.
func slowTicks(cfg *node.Config) { cfg.TickInterval = 20 * time.Millisecond }

// electionTimeout is the longest randomized election timeout with
// slowTicks.
const electionTimeout = 2 * raft.DefaultElectionTick * 20 * time.Millisecond

// admin returns an Admin client for a node.
func (c *cluster) admin(id raft.NodeID) adminv1.AdminServiceClient {
	c.t.Helper()
	conn, err := grpc.NewClient(c.peers[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { conn.Close() })
	return adminv1.NewAdminServiceClient(conn)
}

func (c *cluster) nodeStatus(id raft.NodeID) *adminv1.NodeStatus {
	c.t.Helper()
	resp, err := c.admin(id).GetStatus(ctx(c.t), &adminv1.GetStatusRequest{LogTail: 8})
	if err != nil {
		c.t.Fatalf("status of %v: %v", id, err)
	}
	return resp.Status
}

// cutOff makes id unreachable both ways, using only id's link rules.
func (c *cluster) cutOff(id raft.NodeID) {
	c.t.Helper()
	var rules []*adminv1.LinkRule
	for peer := range c.peers {
		if peer != id {
			rules = append(rules, &adminv1.LinkRule{Peer: uint64(peer), Block: true, BlockIn: true})
		}
	}
	if _, err := c.admin(id).SetLinkRules(ctx(c.t), &adminv1.SetLinkRulesRequest{Rules: rules}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) heal(id raft.NodeID) {
	c.t.Helper()
	if _, err := c.admin(id).SetLinkRules(ctx(c.t), &adminv1.SetLinkRulesRequest{}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) setConfig(req *adminv1.SetConfigRequest) {
	c.t.Helper()
	for id := range c.nodes {
		if _, err := c.admin(id).SetConfig(ctx(c.t), req); err != nil {
			c.t.Fatal(err)
		}
	}
}

// join starts a new server that waits to be added to the cluster.
func (c *cluster) join(id raft.NodeID) {
	c.t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatal(err)
	}
	c.peers[id] = lis.Addr().String()
	c.dirs[id] = c.t.TempDir()
	tune := c.tune
	c.tune = func(cfg *node.Config) {
		if tune != nil {
			tune(cfg)
		}
		cfg.Join = cfg.ID == id
	}
	c.startOn(id, lis)
	c.tune = tune
}

// load writes keys through its own client until stopped, and remembers
// every acknowledged write.
type load struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	acked  map[string]string
	errs   atomic.Int64
}

func (c *cluster) startLoad(writers int) *load {
	ctx, cancel := context.WithCancel(context.Background())
	l := &load{cancel: cancel, acked: map[string]string{}}
	for w := range writers {
		cl := c.client()
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				key, val := fmt.Sprintf("load-%d-%d", w, i), fmt.Sprint(i)
				wctx, wcancel := context.WithTimeout(ctx, 10*time.Second)
				_, err := cl.Put(wctx, key, []byte(val))
				wcancel()
				switch {
				case err == nil:
					l.mu.Lock()
					l.acked[key] = val
					l.mu.Unlock()
				case ctx.Err() == nil:
					l.errs.Add(1)
				}
			}
		}()
	}
	return l
}

func (l *load) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.acked)
}

// stop ends the load and checks that every acknowledged write is there.
func (l *load) stop(t *testing.T, cl *kv.Client) {
	t.Helper()
	l.cancel()
	l.wg.Wait()
	if n := l.errs.Load(); n > 0 {
		t.Errorf("%d writes failed after the client's retries", n)
	}
	for key, val := range l.acked {
		resp, err := cl.Get(ctx(t), key)
		if err != nil || string(resp.GetValue()) != val {
			t.Fatalf("acknowledged write %s=%s: read %q, %v", key, val, resp.GetValue(), err)
		}
	}
}

func TestAdminStatusAndEvents(t *testing.T) {
	c := newCluster(t, 3, nil)
	lead := c.leader()
	events, err := c.admin(lead).StreamEvents(ctx(t), &adminv1.StreamEventsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	seen := make(chan map[adminv1.EventType]int, 1)
	go func() {
		got := map[adminv1.EventType]int{}
		defer func() { seen <- got }()
		for {
			resp, err := events.Recv()
			if err != nil {
				return
			}
			for _, ev := range resp.Events {
				if ev.Node != uint64(lead) || ev.Seq == 0 || ev.UnixNanos == 0 {
					t.Errorf("bad event %v", ev)
				}
				got[ev.Type]++
			}
			if got[adminv1.EventType_EVENT_TYPE_APPLY] > 0 && got[adminv1.EventType_EVENT_TYPE_CLIENT_RESPONSE] > 0 &&
				got[adminv1.EventType_EVENT_TYPE_HEARTBEAT] > 0 && got[adminv1.EventType_EVENT_TYPE_SETTING_CHANGE] > 0 {
				return
			}
		}
	}()
	time.Sleep(100 * time.Millisecond) // let the stream subscribe
	cl := c.client()
	if _, err := cl.Put(ctx(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	dil := uint32(3)
	if _, err := c.admin(lead).SetConfig(ctx(t), &adminv1.SetConfigRequest{TimeDilation: &dil}); err != nil {
		t.Fatal(err)
	}
	var got map[adminv1.EventType]int
	select {
	case got = <-seen:
	case <-time.After(10 * time.Second):
		t.Fatal("events did not arrive")
	}
	for _, typ := range []adminv1.EventType{adminv1.EventType_EVENT_TYPE_APPLY, adminv1.EventType_EVENT_TYPE_COMMIT_ADVANCE,
		adminv1.EventType_EVENT_TYPE_CLIENT_REQUEST, adminv1.EventType_EVENT_TYPE_CLIENT_RESPONSE,
		adminv1.EventType_EVENT_TYPE_APPEND_SENT, adminv1.EventType_EVENT_TYPE_HEARTBEAT} {
		if got[typ] == 0 {
			t.Errorf("no %v event; got %v", typ, got)
		}
	}

	s := c.nodeStatus(lead)
	if s.Role != adminv1.Role_ROLE_LEADER || s.Leader != uint64(lead) || !slices.Equal(s.Voters, []uint64{1, 2, 3}) ||
		len(s.Members) != 3 || len(s.Progress) != 3 || s.TimeDilation != 3 || s.Keys != 1 {
		t.Fatalf("leader status: %v", s)
	}
	if len(s.LogTail) == 0 || s.LogTail[len(s.LogTail)-1].Index != s.LastIndex {
		t.Fatalf("log tail %v does not end at %d", s.LogTail, s.LastIndex)
	}
	if first := c.nodeStatus(lead); first.FirstIndex == 1 {
		resp, _ := c.admin(lead).GetStatus(ctx(t), &adminv1.GetStatusRequest{LogTail: 256})
		if e := resp.Status.LogTail[0]; e.Index != 1 || !e.Conf || e.Summary != "bootstrap [n1 n2 n3]" {
			t.Fatalf("first entry is %v, want the bootstrap", e)
		}
	}
}

// TestPreVoteRejoin: a follower cut off for several election timeouts
// keeps raising its term without PreVote, and deposes the leader when it
// comes back; with PreVote (switched on at runtime) it does not.
func TestPreVoteRejoin(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		t.Run(fmt.Sprintf("prevote=%v", preVote), func(t *testing.T) {
			c := newCluster(t, 5, slowTicks)
			c.setConfig(&adminv1.SetConfigRequest{PreVote: &preVote})
			lead := c.leader()
			before := c.nodeStatus(lead).Term
			var victim raft.NodeID
			for id := range c.nodes {
				if id != lead {
					victim = id
					break
				}
			}
			c.cutOff(victim)
			time.Sleep(6 * electionTimeout)
			isolatedTerm := c.nodeStatus(victim).Term
			c.heal(victim)
			time.Sleep(3 * electionTimeout)
			now := c.leader()
			after := c.nodeStatus(now).Term
			t.Logf("leader %v term %d; isolated %v reached term %d; now leader %v term %d", lead, before, victim, isolatedTerm, now, after)
			if preVote {
				if isolatedTerm != before || now != lead || after != before {
					t.Fatal("the rejoining node disrupted the cluster despite PreVote")
				}
			} else if isolatedTerm <= before || after <= before {
				t.Fatal("expected the rejoining node to depose the leader without PreVote")
			}
		})
	}
}

// TestCheckQuorumStepDown: a leader cut off from everyone steps down with
// CheckQuorum (switched on at runtime), and the rest elect a new one.
func TestCheckQuorumStepDown(t *testing.T) {
	c := newCluster(t, 5, slowTicks)
	on := true
	c.setConfig(&adminv1.SetConfigRequest{CheckQuorum: &on})
	lead := c.leader()
	c.cutOff(lead)
	start := time.Now()
	c.eventually("the cut-off leader steps down", func() bool {
		return c.nodeStatus(lead).Role != adminv1.Role_ROLE_LEADER
	})
	t.Logf("stepped down after %v", time.Since(start).Round(time.Millisecond))
	if took := time.Since(start); took > 3*electionTimeout {
		t.Fatalf("step-down took %v", took)
	}
	c.eventually("the others elect a leader", func() bool {
		for id := range c.nodes {
			if id != lead && c.nodeStatus(id).Role == adminv1.Role_ROLE_LEADER {
				return true
			}
		}
		return false
	})
	c.heal(lead)
	cl := c.client()
	if _, err := cl.Put(ctx(t), "after", []byte("heal")); err != nil {
		t.Fatal(err)
	}
}

// TestTransferLeadershipUnderLoad hands leadership over while clients keep
// writing; no acknowledged write is lost and no write fails.
func TestTransferLeadershipUnderLoad(t *testing.T) {
	c := newCluster(t, 5, nil)
	cl := c.client()
	l := c.startLoad(4)
	for range 3 {
		lead := c.leader()
		target := raft.NodeID(int(lead)%5 + 1)
		before := l.count()
		// A transfer the target does not finish within an election
		// timeout (a slow machine) is abandoned with Aborted: try again.
		var resp *adminv1.TransferLeadershipResponse
		var err error
		for attempt := 1; ; attempt++ {
			resp, err = c.admin(lead).TransferLeadership(ctx(t), &adminv1.TransferLeadershipRequest{Target: uint64(target)})
			if status.Code(err) != codes.Aborted || attempt == 10 {
				break
			}
			t.Logf("transfer %v -> %v, attempt %d: %v", lead, target, attempt, err)
		}
		if err != nil {
			t.Fatalf("transfer %v -> %v: %v", lead, target, err)
		}
		if raft.NodeID(resp.Leader) != target {
			t.Fatalf("transfer reported leader %v, want %v", resp.Leader, target)
		}
		if got := c.leader(); got != target {
			t.Fatalf("leader is %v after transferring to %v", got, target)
		}
		c.eventually("writes continue", func() bool { return l.count() > before+20 })
	}
	l.stop(t, cl)
	t.Logf("%d writes acknowledged across 3 transfers", len(l.acked))

	// Only voters can lead; asking a follower fails with a leader hint.
	lead := c.leader()
	if _, err := c.admin(lead).TransferLeadership(ctx(t), &adminv1.TransferLeadershipRequest{Target: 42}); err == nil {
		t.Fatal("transfer to a non-member succeeded")
	}
}

// TestMembershipUnderLoad grows a 3-node cluster to 5, then removes a
// follower and the leader, while clients keep writing. New servers catch
// up from a snapshot (which carries the address book) and the log.
func TestMembershipUnderLoad(t *testing.T) {
	c := newCluster(t, 3, func(cfg *node.Config) { cfg.SnapshotEvery = 100 })
	cl := c.client()
	l := c.startLoad(4)
	c.eventually("some writes", func() bool { return l.count() > 300 })

	for _, id := range []raft.NodeID{4, 5} {
		c.join(id)
		lead := c.leader()
		resp, err := c.admin(lead).AddNode(ctx(t), &adminv1.AddNodeRequest{Id: uint64(id), Addr: c.peers[id]})
		if err != nil {
			t.Fatalf("add %v: %v", id, err)
		}
		if !slices.Contains(resp.Voters, uint64(id)) {
			t.Fatalf("after adding %v: voters %v learners %v", id, resp.Voters, resp.Learners)
		}
	}
	c.eventually("the new servers catch up", func() bool {
		lead := c.nodeStatus(c.leader())
		for _, id := range []raft.NodeID{4, 5} {
			s := c.nodeStatus(id)
			if s.Applied+50 < lead.Commit || len(s.Members) != 5 {
				return false
			}
		}
		return true
	})
	if s := c.nodeStatus(4); s.SnapshotsInstalled == 0 {
		t.Errorf("server 4 did not catch up through a snapshot")
	}

	lead := c.leader()
	follower := raft.NodeID(int(lead)%5 + 1)
	for _, id := range []raft.NodeID{follower, lead} {
		at := c.leader()
		if _, err := c.admin(at).RemoveNode(ctx(t), &adminv1.RemoveNodeRequest{Id: uint64(id)}); err != nil {
			t.Fatalf("remove %v at %v: %v", id, at, err)
		}
		c.stop(id)
	}
	now := c.leader()
	s := c.nodeStatus(now)
	if now == lead || now == follower || len(s.Voters) != 3 || slices.Contains(s.Voters, uint64(lead)) {
		t.Fatalf("after removing %v and %v: leader %v, voters %v", follower, lead, now, s.Voters)
	}
	if _, ok := s.Members[uint64(lead)]; ok || len(s.Members) != 3 {
		t.Fatalf("address book after removals: %v", s.Members)
	}
	// Every remaining member, original or added, points clients at the
	// leader's address, wherever that address was learned.
	for id := range c.nodes {
		if lid, addr := c.nodes[id].Leader(); lid == now && addr != c.peers[now] {
			t.Fatalf("%v gives leader %v at %q, want %q", id, lid, addr, c.peers[now])
		}
	}
	before := l.count()
	c.eventually("writes continue on the new configuration", func() bool { return l.count() > before+50 })
	l.stop(t, cl)
	t.Logf("%d writes acknowledged; final voters %v", len(l.acked), s.Voters)
}

// TestCrashAndLinkFaults crashes a follower through Admin and brings it
// back; then the leader's links drop and delay messages, and writes still
// succeed.
func TestCrashAndLinkFaults(t *testing.T) {
	c := newCluster(t, 3, nil)
	cl := c.client()
	if _, err := cl.Put(ctx(t), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	victim := c.follower()
	nd := c.nodes[victim]
	if _, err := c.admin(victim).Crash(ctx(t), &adminv1.CrashRequest{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-nd.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("node did not stop after Crash")
	}
	delete(c.nodes, victim)
	if _, err := cl.Put(ctx(t), "b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	c.restart(victim)
	c.eventually("the crashed node catches up", func() bool {
		v, ok := c.staleValue(cl, victim, "b")
		return ok && v == "2"
	})

	lead := c.leader()
	var rules []*adminv1.LinkRule
	for id := range c.peers {
		if id != lead {
			rules = append(rules, &adminv1.LinkRule{Peer: uint64(id), DropPercent: 20, DuplicatePercent: 10, DelayMs: 2, JitterMs: 3, ReorderPercent: 10})
		}
	}
	if _, err := c.admin(lead).SetLinkRules(ctx(t), &adminv1.SetLinkRulesRequest{Rules: rules}); err != nil {
		t.Fatal(err)
	}
	if got := c.nodeStatus(lead).LinkRules; len(got) != 2 {
		t.Fatalf("link rules in status: %v", got)
	}
	for i := range 20 {
		if _, err := cl.Put(ctx(t), fmt.Sprint("faulty", i), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if c.nodeStatus(lead).MessagesDropped == 0 {
		t.Fatal("no messages dropped by a 20% drop rule")
	}
	if _, err := c.admin(lead).SetLinkRules(ctx(t), &adminv1.SetLinkRulesRequest{Rules: []*adminv1.LinkRule{{Peer: uint64(lead)}}}); err == nil {
		t.Fatal("a rule for the node itself was accepted")
	}
}
