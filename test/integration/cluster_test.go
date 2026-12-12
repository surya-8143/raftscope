// Package integration runs real multi-node clusters over gRPC on loopback
// ports, in one process, with each node's data in a temporary directory.
package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"os"
	"testing"
	"time"

	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/node"
	"github.com/surya-8143/raftscope/internal/raft"
)

type cluster struct {
	t     *testing.T
	peers map[raft.NodeID]string
	dirs  map[raft.NodeID]string
	nodes map[raft.NodeID]*node.Node
	tune  func(*node.Config)
}

func logger() *slog.Logger {
	if os.Getenv("RAFTSCOPE_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newCluster starts n nodes. tune, if set, adjusts each node's config.
func newCluster(t *testing.T, n int, tune func(*node.Config)) *cluster {
	t.Helper()
	c := &cluster{
		t: t, tune: tune,
		peers: map[raft.NodeID]string{},
		dirs:  map[raft.NodeID]string{},
		nodes: map[raft.NodeID]*node.Node{},
	}
	listeners := map[raft.NodeID]net.Listener{}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(i)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = lis
		c.peers[id] = lis.Addr().String()
		c.dirs[id] = t.TempDir()
	}
	for id, lis := range listeners {
		c.startOn(id, lis)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) startOn(id raft.NodeID, lis net.Listener) {
	c.t.Helper()
	cfg := node.Config{ID: id, Peers: maps.Clone(c.peers), DataDir: c.dirs[id], NoSync: true, Logger: logger()}
	if c.tune != nil {
		c.tune(&cfg)
	}
	nd, err := node.Start(cfg, lis)
	if err != nil {
		lis.Close()
		c.t.Fatal(err)
	}
	c.nodes[id] = nd
}

// stop shuts a node down abruptly; whatever it acknowledged is durable.
func (c *cluster) stop(id raft.NodeID) {
	if nd := c.nodes[id]; nd != nil {
		nd.Stop()
		delete(c.nodes, id)
	}
}

// restart brings a stopped node back on its old address and data.
func (c *cluster) restart(id raft.NodeID) {
	c.t.Helper()
	var lis net.Listener
	var err error
	for range 100 {
		if lis, err = net.Listen("tcp", c.peers[id]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("relisten on %s: %v", c.peers[id], err)
	}
	c.startOn(id, lis)
}

func (c *cluster) endpoints() []string {
	var out []string
	for i := 1; i <= len(c.peers); i++ {
		out = append(out, c.peers[raft.NodeID(i)])
	}
	return out
}

func (c *cluster) client() *kv.Client {
	c.t.Helper()
	cl, err := kv.NewClient(c.endpoints(), kv.ClientOptions{AttemptTimeout: 500 * time.Millisecond})
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { cl.Close() })
	return cl
}

func (c *cluster) status(id raft.NodeID) (node.Status, bool) {
	nd := c.nodes[id]
	if nd == nil {
		return node.Status{}, false
	}
	s, err := nd.Status()
	return s, err == nil
}

// leader waits until the running nodes agree on one leader and returns it.
func (c *cluster) leader() raft.NodeID {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var lead raft.NodeID
		var term uint64
		agree := true
		for id := range c.nodes {
			s, ok := c.status(id)
			if !ok {
				continue
			}
			if s.State == raft.StateLeader && s.Term >= term {
				lead, term = id, s.Term
			}
		}
		for id := range c.nodes {
			if s, ok := c.status(id); ok && s.Term == term && s.Lead != lead {
				agree = false
			}
		}
		if lead != raft.None && agree {
			return lead
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected within 10s")
	return raft.None
}

func (c *cluster) follower() raft.NodeID {
	c.t.Helper()
	lead := c.leader()
	for id := range c.nodes {
		if id != lead {
			return id
		}
	}
	c.t.Fatal("no follower running")
	return raft.None
}

// eventually retries cond for up to 10s.
func (c *cluster) eventually(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// staleValue reads key from a node's local state.
func (c *cluster) staleValue(cl *kv.Client, id raft.NodeID, key string) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := cl.GetStale(ctx, c.peers[id], key)
	if err != nil || !resp.GetFound() {
		return "", false
	}
	return string(resp.GetValue()), true
}

func ctx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func sizes(t *testing.T, f func(t *testing.T, n int)) {
	for _, n := range []int{3, 5} {
		t.Run(fmt.Sprintf("%dnodes", n), func(t *testing.T) { f(t, n) })
	}
}
