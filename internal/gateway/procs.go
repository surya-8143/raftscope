package gateway

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/supervisor"
)

// ErrNotManaged: the gateway does not run the node processes, so it cannot
// start, wipe or add them.
var ErrNotManaged = errors.New("gateway: the node processes are not managed by this gateway (start it with `raftscope cluster`)")

// Processes controls the node processes of a cluster.
type Processes interface {
	// Managed reports whether the processes are this gateway's to start
	// and stop.
	Managed() bool
	IDs() []raft.NodeID
	Addr(id raft.NodeID) string
	// PID is the process ID of a running node, or 0.
	PID(id raft.NodeID) int
	// Kill stops a node at once, like a crash.
	Kill(id raft.NodeID) error
	// Start starts a stopped node on its data directory.
	Start(id raft.NodeID) error
	// Wipe deletes a stopped node's data; it then starts as a joiner.
	Wipe(id raft.NodeID) error
	// Allocate reserves an ID and address for a new server.
	Allocate() (raft.NodeID, string, error)
	// Forget drops a stopped node that has left the configuration.
	Forget(id raft.NodeID) error
}

// Supervised adapts a supervisor: the gateway runs the processes.
func Supervised(s *supervisor.Supervisor) Processes { return supervised{s} }

type supervised struct{ s *supervisor.Supervisor }

func (p supervised) Managed() bool               { return true }
func (p supervised) IDs() []raft.NodeID          { return p.s.IDs() }
func (p supervised) Addr(id raft.NodeID) string  { return p.s.Addr(id) }
func (p supervised) PID(id raft.NodeID) int      { return p.s.PID(id) }
func (p supervised) Kill(id raft.NodeID) error   { return p.s.Kill(id) }
func (p supervised) Start(id raft.NodeID) error  { return p.s.Start(id) }
func (p supervised) Wipe(id raft.NodeID) error   { return p.s.Wipe(id) }
func (p supervised) Forget(id raft.NodeID) error { return p.s.Forget(id) }
func (p supervised) Allocate() (raft.NodeID, string, error) {
	id, addr := p.s.AddNode()
	return id, addr, nil
}

// Remote is for nodes the gateway does not run: it can only crash them,
// through their Admin service, and track members that the cluster adds.
func Remote(peers map[raft.NodeID]string) Processes {
	return &remote{peers: maps.Clone(peers)}
}

type remote struct {
	mu    sync.Mutex
	peers map[raft.NodeID]string
	// dial is set by the gateway, to reach a node's Admin service.
	dial func(raft.NodeID) adminv1.AdminServiceClient
}

func (r *remote) Managed() bool { return false }

func (r *remote) IDs() []raft.NodeID {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := slices.Collect(maps.Keys(r.peers))
	slices.Sort(ids)
	return ids
}

func (r *remote) Addr(id raft.NodeID) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.peers[id]
}

func (r *remote) PID(raft.NodeID) int { return 0 }

func (r *remote) Kill(id raft.NodeID) error {
	if r.dial == nil {
		return ErrNotManaged
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := r.dial(id).Crash(ctx, &adminv1.CrashRequest{})
	return err
}

func (r *remote) Start(raft.NodeID) error                { return ErrNotManaged }
func (r *remote) Wipe(raft.NodeID) error                 { return ErrNotManaged }
func (r *remote) Allocate() (raft.NodeID, string, error) { return 0, "", ErrNotManaged }

func (r *remote) Forget(id raft.NodeID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.peers[id]; !ok {
		return fmt.Errorf("gateway: no node %v", id)
	}
	delete(r.peers, id)
	return nil
}
