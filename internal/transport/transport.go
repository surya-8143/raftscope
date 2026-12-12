// Package transport carries Raft messages between servers over gRPC.
//
// Every server keeps one client stream to each peer. Send never blocks the
// caller (the node's driver loop): messages go into a bounded per-peer
// queue and are dropped when it is full or the peer is unreachable, which
// Raft tolerates by design. A peer goroutine drains the queue, batching
// whatever is waiting into one stream message.
package transport

import (
	"context"
	"errors"
	"io"
	"log/slog"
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

// Transport sends and receives Raft messages for one server.
type Transport struct {
	id     raft.NodeID
	log    *slog.Logger
	handle Handler

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu    sync.Mutex
	peers map[raft.NodeID]*peer
}

type peer struct {
	id    raft.NodeID
	addr  string
	conn  *grpc.ClientConn
	queue chan raft.Message

	mu      sync.Mutex
	dropped uint64
}

// New creates a transport for server id. peers maps every other server to
// its address. handle receives incoming messages.
func New(id raft.NodeID, peers map[raft.NodeID]string, handle Handler, log *slog.Logger) (*Transport, error) {
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{id: id, log: log, handle: handle, ctx: ctx, cancel: cancel, peers: map[raft.NodeID]*peer{}}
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

// AddPeer starts sending to a server.
func (t *Transport) AddPeer(id raft.NodeID, addr string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.peers[id]; ok {
		return nil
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
	p := &peer{id: id, addr: addr, conn: conn, queue: make(chan raft.Message, queueSize)}
	t.peers[id] = p
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.runPeer(p)
	}()
	return nil
}

// Send queues messages for their peers without blocking.
func (t *Transport) Send(msgs []raft.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range msgs {
		p := t.peers[m.To]
		if p == nil {
			continue
		}
		select {
		case p.queue <- m:
		default:
			p.mu.Lock()
			p.dropped++
			p.mu.Unlock()
		}
	}
}

// runPeer sends a peer's queued messages over a stream, reopening the
// stream after errors.
func (t *Transport) runPeer(p *peer) {
	client := raftv1.NewRaftPeerServiceClient(p.conn)
	var stream raftv1.RaftPeerService_StreamClient
	retry := 20 * time.Millisecond
	batch := make([]*raftv1.Message, 0, maxBatch)
	for {
		var first raft.Message
		select {
		case first = <-p.queue:
		case <-t.ctx.Done():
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
			s, err := client.Stream(t.ctx)
			if err != nil {
				t.dropAfterError(p, len(batch), err, &retry)
				continue
			}
			stream = s
		}
		if err := stream.Send(&raftv1.StreamRequest{Messages: batch}); err != nil {
			if errors.Is(err, io.EOF) {
				_, err = stream.CloseAndRecv() // the real error
			}
			stream = nil
			t.dropAfterError(p, len(batch), err, &retry)
			continue
		}
		retry = 20 * time.Millisecond
	}
}

// dropAfterError discards a batch that could not be sent, and anything
// queued meanwhile (stale by the time the peer is back), then waits a
// little before the next attempt.
func (t *Transport) dropAfterError(p *peer, n int, err error, retry *time.Duration) {
	if t.ctx.Err() != nil {
		return
	}
	t.log.Debug("peer unreachable", "peer", p.id, "addr", p.addr, "err", err)
	p.mu.Lock()
	p.dropped += uint64(n)
	p.mu.Unlock()
	select {
	case <-time.After(*retry):
	case <-t.ctx.Done():
	}
	*retry = min(*retry*2, 500*time.Millisecond)
	for {
		select {
		case <-p.queue:
			p.mu.Lock()
			p.dropped++
			p.mu.Unlock()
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
			s.t.handle(m)
		}
	}
}
