// Package transport carries Raft messages between servers over gRPC.
//
// Every server keeps one client stream to each peer. Send never blocks the
// caller (the node's driver loop): messages go into a bounded per-peer
// queue and are dropped when it is full or the peer is unreachable, which
// Raft tolerates by design. A peer goroutine drains the queue, batching
// whatever is waiting into one stream message.
//
// The transport also injects faults (see LinkRule): per peer it can block
// the link in either direction, drop, delay, duplicate and reorder
// messages. Network partitions are built from these rules, so no root
// access or firewall changes are needed.
package transport

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	raftv1 "github.com/surya-8143/raftscope/gen/raft/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

const (
	queueSize = 4096
	// maxBatch caps how many messages one stream send carries.
	maxBatch = 256
	// MaxMsgSize is the largest gRPC message accepted; it must hold a full
	// AppendEntries batch (raft.DefaultMaxSizePerMsg) and a snapshot chunk.
	MaxMsgSize = 64 << 20
)

// Handler receives a message from a peer. It may block to apply
// backpressure to that peer's stream.
type Handler func(raft.Message)

// DropFunc observes a dropped message and why it was dropped. It must not
// block.
type DropFunc func(m raft.Message, reason string)

// Reasons passed to a DropFunc.
const (
	DropBlocked     = "link blocked"
	DropBlockedIn   = "inbound link blocked"
	DropRandom      = "random drop"
	DropQueueFull   = "send queue full"
	DropUnreachable = "peer unreachable"
)

// LinkRule describes how this server's link to one peer misbehaves. The
// zero rule is a healthy link.
type LinkRule struct {
	// Block drops every message to the peer, BlockIn every message from
	// it. Both together cut the link; one of them is a one-way failure.
	Block, BlockIn bool
	// DropRate and DupRate are the probabilities (0 to 1) that an outgoing
	// message is lost or sent twice.
	DropRate, DupRate float64
	// Delay holds each outgoing message back, plus a uniform random part
	// of up to Jitter.
	Delay, Jitter time.Duration
	// ReorderRate is the probability that a message is held back longer
	// (ReorderDelay on top of its delay), so later messages overtake it.
	ReorderRate float64
}

// IsZero reports whether r is a healthy link.
func (r LinkRule) IsZero() bool { return r == LinkRule{} }

// ReorderDelay is the extra hold of a reordered message beyond its delay:
// twice its delay and jitter, and at least this long.
const ReorderDelay = 20 * time.Millisecond

// Transport sends and receives Raft messages for one server.
type Transport struct {
	id     raft.NodeID
	log    *slog.Logger
	handle Handler

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	peers  map[raft.NodeID]*peer
	rules  map[raft.NodeID]LinkRule
	onDrop DropFunc
}

type peer struct {
	id     raft.NodeID
	addr   string
	conn   *grpc.ClientConn
	queue  chan raft.Message
	cancel context.CancelFunc

	mu      sync.Mutex
	dropped uint64
}

// New creates a transport for server id. peers maps every other server to
// its address. handle receives incoming messages.
func New(id raft.NodeID, peers map[raft.NodeID]string, handle Handler, log *slog.Logger) (*Transport, error) {
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{id: id, log: log, handle: handle, ctx: ctx, cancel: cancel,
		peers: map[raft.NodeID]*peer{}, rules: map[raft.NodeID]LinkRule{}}
	for pid, addr := range peers {
		if pid == id {
			continue
		}
		if err := t.AddPeer(pid, addr); err != nil {
			t.Close()
			return nil, err
		}
	}
	return t, nil
}

// AddPeer starts sending to a server. A known server with a new address
// is reconnected.
func (t *Transport) AddPeer(id raft.NodeID, addr string) error {
	if id == t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if p, ok := t.peers[id]; ok {
		if p.addr == addr {
			return nil
		}
		t.removeLocked(id)
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMsgSize), grpc.MaxCallRecvMsgSize(MaxMsgSize)),
		// Reconnect quickly: a restarted peer should hear from the leader
		// within a few heartbeats, not after gRPC's default backoff of up
		// to two minutes.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
	)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(t.ctx)
	p := &peer{id: id, addr: addr, conn: conn, queue: make(chan raft.Message, queueSize), cancel: cancel}
	t.peers[id] = p
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.runPeer(ctx, p)
	}()
	return nil
}

// RemovePeer stops sending to a server and forgets its address.
func (t *Transport) RemovePeer(id raft.NodeID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.removeLocked(id)
}

func (t *Transport) removeLocked(id raft.NodeID) {
	if p := t.peers[id]; p != nil {
		p.cancel()
		p.conn.Close()
		delete(t.peers, id)
	}
}

// Addr returns a peer's address, or "" if it is unknown.
func (t *Transport) Addr(id raft.NodeID) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.peers[id]; p != nil {
		return p.addr
	}
	return ""
}

// Peers returns the address of every peer.
func (t *Transport) Peers() map[raft.NodeID]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[raft.NodeID]string, len(t.peers))
	for id, p := range t.peers {
		out[id] = p.addr
	}
	return out
}

// SetRules replaces all link rules; peers without a rule get healthy
// links. A nil or empty map heals everything.
func (t *Transport) SetRules(rules map[raft.NodeID]LinkRule) {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.rules)
	for id, r := range rules {
		if !r.IsZero() {
			t.rules[id] = r
		}
	}
}

// Rules returns the link rules in force.
func (t *Transport) Rules() map[raft.NodeID]LinkRule {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[raft.NodeID]LinkRule, len(t.rules))
	for id, r := range t.rules {
		out[id] = r
	}
	return out
}

// OnDrop registers f to observe every dropped message.
func (t *Transport) OnDrop(f DropFunc) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onDrop = f
}

// Send queues messages for their peers without blocking, applying the
// link rules.
func (t *Transport) Send(msgs []raft.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range msgs {
		p := t.peers[m.To]
		if p == nil {
			continue
		}
		r, ok := t.rules[m.To]
		if !ok {
			t.enqueueLocked(p, m)
			continue
		}
		switch {
		case r.Block:
			t.dropLocked(p, m, DropBlocked)
			continue
		case r.DropRate > 0 && rand.Float64() < r.DropRate:
			t.dropLocked(p, m, DropRandom)
			continue
		}
		copies := 1
		if r.DupRate > 0 && rand.Float64() < r.DupRate {
			copies = 2
		}
		for range copies {
			d := r.Delay
			if r.Jitter > 0 {
				d += rand.N(r.Jitter)
			}
			if r.ReorderRate > 0 && rand.Float64() < r.ReorderRate {
				d += max(2*(r.Delay+r.Jitter), ReorderDelay)
			}
			if d <= 0 {
				t.enqueueLocked(p, m)
				continue
			}
			time.AfterFunc(d, func() {
				t.mu.Lock()
				defer t.mu.Unlock()
				if t.peers[p.id] == p && t.ctx.Err() == nil {
					t.enqueueLocked(p, m)
				}
			})
		}
	}
}

func (t *Transport) enqueueLocked(p *peer, m raft.Message) {
	select {
	case p.queue <- m:
	default:
		t.dropLocked(p, m, DropQueueFull)
	}
}

func (t *Transport) dropLocked(p *peer, m raft.Message, reason string) {
	p.mu.Lock()
	p.dropped++
	p.mu.Unlock()
	if t.onDrop != nil {
		t.onDrop(m, reason)
	}
}

// runPeer sends a peer's queued messages over a stream, reopening the
// stream after errors.
func (t *Transport) runPeer(ctx context.Context, p *peer) {
	client := raftv1.NewRaftPeerServiceClient(p.conn)
	var stream raftv1.RaftPeerService_StreamClient
	retry := 20 * time.Millisecond
	batch := make([]*raftv1.Message, 0, maxBatch)
	for {
		var first raft.Message
		select {
		case first = <-p.queue:
		case <-ctx.Done():
			if stream != nil {
				stream.CloseSend()
			}
			return
		}
		batch = append(batch[:0], toProto(first))
	more:
		for len(batch) < maxBatch {
			select {
			case m := <-p.queue:
				batch = append(batch, toProto(m))
			default:
				break more
			}
		}

		if stream == nil {
			s, err := client.Stream(ctx)
			if err != nil {
				t.dropAfterError(ctx, p, batch, err, &retry)
				continue
			}
			stream = s
		}
		if err := stream.Send(&raftv1.StreamRequest{Messages: batch}); err != nil {
			if errors.Is(err, io.EOF) {
				_, err = stream.CloseAndRecv() // the real error
			}
			stream = nil
			t.dropAfterError(ctx, p, batch, err, &retry)
			continue
		}
		retry = 20 * time.Millisecond
	}
}

// dropAfterError discards a batch that could not be sent, and anything
// queued meanwhile (stale by the time the peer is back), then waits a
// little before the next attempt.
func (t *Transport) dropAfterError(ctx context.Context, p *peer, batch []*raftv1.Message, err error, retry *time.Duration) {
	if ctx.Err() != nil {
		return
	}
	t.log.Debug("peer unreachable", "peer", p.id, "addr", p.addr, "err", err)
	t.mu.Lock()
	onDrop := t.onDrop
	t.mu.Unlock()
	p.mu.Lock()
	p.dropped += uint64(len(batch))
	p.mu.Unlock()
	if onDrop != nil {
		for _, pm := range batch {
			if m, err := fromProto(pm); err == nil {
				onDrop(m, DropUnreachable)
			}
		}
	}
	select {
	case <-time.After(*retry):
	case <-ctx.Done():
	}
	*retry = min(*retry*2, 500*time.Millisecond)
	for {
		select {
		case m := <-p.queue:
			p.mu.Lock()
			p.dropped++
			p.mu.Unlock()
			if onDrop != nil {
				onDrop(m, DropUnreachable)
			}
		default:
			return
		}
	}
}

// Dropped returns how many messages to each peer were dropped.
func (t *Transport) Dropped() map[raft.NodeID]uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[raft.NodeID]uint64, len(t.peers))
	for id, p := range t.peers {
		p.mu.Lock()
		out[id] = p.dropped
		p.mu.Unlock()
	}
	return out
}

// Close stops all peer streams.
func (t *Transport) Close() {
	t.cancel()
	t.wg.Wait()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.peers {
		p.conn.Close()
	}
}

// Server returns the gRPC service that receives this server's messages.
func (t *Transport) Server() raftv1.RaftPeerServiceServer { return &server{t: t} }

type server struct {
	raftv1.UnimplementedRaftPeerServiceServer
	t *Transport
}

func (s *server) Stream(stream raftv1.RaftPeerService_StreamServer) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&raftv1.StreamResponse{})
		}
		if err != nil {
			return err
		}
		for _, pm := range req.Messages {
			m, err := fromProto(pm)
			if err != nil {
				s.t.log.Warn("bad message from peer", "err", err)
				continue
			}
			if m.To != s.t.id {
				continue // meant for a server that used to have our address
			}
			if s.t.blockedIn(m) {
				continue
			}
			s.t.handle(m)
		}
	}
}

// blockedIn reports (and counts) whether an incoming message is dropped by
// a BlockIn rule.
func (t *Transport) blockedIn(m raft.Message) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.rules[m.From].BlockIn {
		return false
	}
	if p := t.peers[m.From]; p != nil {
		p.mu.Lock()
		p.dropped++
		p.mu.Unlock()
	}
	if t.onDrop != nil {
		t.onDrop(m, DropBlockedIn)
	}
	return true
}
