package linearizability

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/supervisor"
	"github.com/surya-8143/raftscope/internal/testbin"
)

// cluster is a set of `raftscope node` processes run by a supervisor, plus
// an Admin connection to each.
type cluster struct {
	t      *testing.T
	sup    *supervisor.Supervisor
	ids    []raft.NodeID
	addrs  map[raft.NodeID]string
	admins map[raft.NodeID]adminv1.AdminServiceClient
	out    *testbin.Output
}

// startCluster starts n node processes with nodeArgs and waits for a
// leader.
func startCluster(t *testing.T, n int, nodeArgs []string) *cluster {
	t.Helper()
	exe := testbin.Raftscope(t)
	dir := t.TempDir()
	out := testbin.NewOutput(t, filepath.Join(dir, "nodes.log"))
	sup, err := supervisor.New(supervisor.Options{
		Nodes:    n,
		BasePort: testbin.ReservePorts(t, n),
		DataDir:  filepath.Join(dir, "data"),
		Exe:      exe,
		NodeArgs: nodeArgs,
		Out:      out,
	})
	if err != nil {
		t.Fatal(err)
	}
	c := &cluster{t: t, sup: sup, ids: sup.IDs(), addrs: sup.Peers(), out: out,
		admins: map[raft.NodeID]adminv1.AdminServiceClient{}}
	// Cleanups run last-in first-out: the processes are gone before the
	// temporary directory is removed.
	t.Cleanup(func() { sup.StopAll(0) })
	for _, id := range c.ids {
		conn, err := grpc.NewClient(c.addrs[id], kv.DialOptions()...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		c.admins[id] = adminv1.NewAdminServiceClient(conn)
	}
	for _, id := range c.ids {
		if err := sup.Start(id); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, ok := c.leader(); ok {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatalf("no leader within 30s; last output:\n%s", strings.Join(out.Tail(40), "\n"))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *cluster) endpoints() []string {
	var eps []string
	for _, id := range c.ids {
		eps = append(eps, c.addrs[id])
	}
	return eps
}

func (c *cluster) running(id raft.NodeID) bool { return c.sup.PID(id) != 0 }

// adminCall runs one Admin call with a short timeout.
func adminCall[T any](c *cluster, id raft.NodeID, timeout time.Duration, call func(context.Context, adminv1.AdminServiceClient) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return call(ctx, c.admins[id])
}

func (c *cluster) status(id raft.NodeID) (*adminv1.NodeStatus, error) {
	resp, err := adminCall(c, id, 500*time.Millisecond, func(ctx context.Context, a adminv1.AdminServiceClient) (*adminv1.GetStatusResponse, error) {
		return a.GetStatus(ctx, &adminv1.GetStatusRequest{})
	})
	if err != nil {
		return nil, err
	}
	return resp.GetStatus(), nil
}

// statuses asks every running node for its status at once.
func (c *cluster) statuses() map[raft.NodeID]*adminv1.NodeStatus {
	var mu sync.Mutex
	var wg sync.WaitGroup
	out := map[raft.NodeID]*adminv1.NodeStatus{}
	for _, id := range c.ids {
		if !c.running(id) {
			continue
		}
		wg.Go(func() {
			if s, err := c.status(id); err == nil {
				mu.Lock()
				out[id] = s
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}

// leader returns the leader with the highest term among the nodes that
// answer.
func (c *cluster) leader() (raft.NodeID, bool) {
	lead, term := raft.None, uint64(0)
	for id, s := range c.statuses() {
		if s.GetRole() == adminv1.Role_ROLE_LEADER && s.GetTerm() >= term {
			lead, term = id, s.GetTerm()
		}
	}
	return lead, lead != raft.None
}

// start launches a stopped node, retrying while its old port is still
// being released, and waits until it answers.
func (c *cluster) start(id raft.NodeID) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !c.running(id) {
			if err := c.sup.Start(id); err != nil {
				return err
			}
		}
		for range 20 {
			if _, err := c.status(id); err == nil {
				return nil
			}
			if !c.running(id) {
				break // it exited (port still in use); start it again
			}
			time.Sleep(25 * time.Millisecond)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%v did not come up within 5s", id)
		}
	}
}

func (c *cluster) setRules(id raft.NodeID, rules []*adminv1.LinkRule) error {
	_, err := adminCall(c, id, time.Second, func(ctx context.Context, a adminv1.AdminServiceClient) (*adminv1.SetLinkRulesResponse, error) {
		return a.SetLinkRules(ctx, &adminv1.SetLinkRulesRequest{Rules: rules})
	})
	return err
}

func (c *cluster) setDilation(id raft.NodeID, d uint32) error {
	_, err := adminCall(c, id, time.Second, func(ctx context.Context, a adminv1.AdminServiceClient) (*adminv1.SetConfigResponse, error) {
		return a.SetConfig(ctx, &adminv1.SetConfigRequest{TimeDilation: &d})
	})
	return err
}

func (c *cluster) transfer(lead, target raft.NodeID) error {
	_, err := adminCall(c, lead, time.Second, func(ctx context.Context, a adminv1.AdminServiceClient) (*adminv1.TransferLeadershipResponse, error) {
		return a.TransferLeadership(ctx, &adminv1.TransferLeadershipRequest{Target: uint64(target)})
	})
	return err
}
