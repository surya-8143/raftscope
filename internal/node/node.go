// Package node runs one Raft server: it wires the pure consensus core to
// durable storage, the gRPC transport and the key-value state machine.
//
// A single goroutine (run) owns the core, the storage and the state
// machine. It feeds the core clock ticks, peer messages, proposals and read
// requests, and after each batch of inputs handles the core's Ready in the
// order Raft requires:
//
//  1. persist the hard state, snapshot and entries (fsync),
//  2. send messages,
//  3. restore a received snapshot and apply committed entries,
//
// then answers the clients whose writes or reads completed.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	raftv1 "github.com/surya-8143/raftscope/gen/raft/v1"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/storage"
	"github.com/surya-8143/raftscope/internal/transport"
)

// Defaults for Config.
const (
	DefaultTickInterval  = 10 * time.Millisecond
	DefaultSnapshotEvery = 10000
)

// Config configures a node.
type Config struct {
	ID raft.NodeID
	// Peers maps every server of the cluster, this one included, to the
	// address its gRPC server listens on.
	Peers   map[raft.NodeID]string
	DataDir string

	// TickInterval is the length of one logical clock tick.
	TickInterval  time.Duration
	ElectionTick  int
	HeartbeatTick int
	// SnapshotEvery is how many applied entries trigger a snapshot.
	SnapshotEvery     uint64
	SnapshotChunkSize uint64
	MaxSizePerMsg     uint64
	MaxInflightMsgs   int
	// MaxSessions bounds the client session table (kv.DefaultMaxSessions).
	MaxSessions int

	// NoSync skips fsync. Only for tests: a crash can lose acknowledged
	// writes.
	NoSync bool
	Logger *slog.Logger
}

// Status describes a running node.
type Status struct {
	raft.Status
	SnapshotIndex      uint64
	Keys               int
	SnapshotsTaken     int
	SnapshotsInstalled int
}

// Node is a running Raft server.
type Node struct {
	cfg   Config
	log   *slog.Logger
	addr  string
	core  *raft.Raft
	store *storage.Storage
	sm    *kv.StateMachine
	trans *transport.Transport
	srv   *grpc.Server

	recvc   chan raft.Message
	propc   chan *proposal
	readc   chan *readRequest
	statusc chan chan Status

	stopOnce sync.Once
	stopc    chan struct{}
	done     chan struct{}
	err      error // why run stopped, set before done is closed

	// lead and term are published by run for Leader and response headers.
	lead atomic.Uint64
	term atomic.Uint64

	// The rest is owned by run.
	state     raft.StateType
	applied   uint64
	snapIndex uint64
	waiters   map[uint64]*proposal // writes waiting to apply, by log index
	reads     map[uint64]*readRequest
	confirmed []*readRequest // reads with a read index, waiting to apply
	nextRead  uint64
	snapsTook int
	snapsGot  int
}

type proposal struct {
	data  []byte
	term  uint64
	index uint64
	done  chan writeResult // buffered: run never blocks on it
}

type writeResult struct {
	res kv.Result
	hdr kv.Header
	err error
}

type readRequest struct {
	linearizable bool
	fn           func(*kv.StateMachine)
	term         uint64 // the leader's term when the read was registered
	index        uint64 // read index, once confirmed
	done         chan readResult
}

type readResult struct {
	hdr kv.Header
	err error
}

// Start opens the node's storage, recovers its state and starts serving
// the Raft peer and KV services on lis.
func Start(cfg Config, lis net.Listener) (*Node, error) {
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = DefaultTickInterval
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = DefaultSnapshotEvery
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("node: %v is not in the peer list", cfg.ID)
	}
	n := &Node{
		cfg:     cfg,
		log:     cfg.Logger.With("node", cfg.ID.String()),
		addr:    cfg.Peers[cfg.ID],
		recvc:   make(chan raft.Message, 1024),
		propc:   make(chan *proposal, 1024),
		readc:   make(chan *readRequest, 1024),
		statusc: make(chan chan Status),
		stopc:   make(chan struct{}),
		done:    make(chan struct{}),
		waiters: map[uint64]*proposal{},
		reads:   map[uint64]*readRequest{},
	}

	store, st, err := storage.Open(cfg.DataDir, storage.Options{NoSync: cfg.NoSync})
	if err != nil {
		return nil, fmt.Errorf("node: open storage: %w", err)
	}
	n.store = store
	n.sm = kv.NewStateMachine(cfg.MaxSessions)
	if st.Snapshot != nil {
		if err := n.sm.Restore(st.Snapshot.Data); err != nil {
			store.Close()
			return nil, fmt.Errorf("node: restore snapshot %d: %w", st.Snapshot.Meta.Index, err)
		}
		n.applied, n.snapIndex = st.Snapshot.Meta.Index, st.Snapshot.Meta.Index
	}
	peers := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peers = append(peers, id)
	}
	slices.Sort(peers)
	n.core, err = raft.New(raft.Config{
		ID:                cfg.ID,
		Peers:             peers,
		ElectionTick:      cfg.ElectionTick,
		HeartbeatTick:     cfg.HeartbeatTick,
		HardState:         st.HardState,
		Snapshot:          st.Snapshot,
		Entries:           st.Entries,
		MaxSizePerMsg:     cfg.MaxSizePerMsg,
		MaxInflightMsgs:   cfg.MaxInflightMsgs,
		SnapshotChunkSize: cfg.SnapshotChunkSize,
		Rand:              rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	})
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("node: %w", err)
	}
	n.term.Store(st.HardState.Term)

	n.trans, err = transport.New(cfg.ID, cfg.Peers, n.deliver, n.log)
	if err != nil {
		store.Close()
		return nil, err
	}
	n.srv = grpc.NewServer(grpc.MaxRecvMsgSize(transport.MaxMsgSize), grpc.MaxSendMsgSize(transport.MaxMsgSize))
	raftv1.RegisterRaftPeerServiceServer(n.srv, n.trans.Server())
	kvv1.RegisterKVServiceServer(n.srv, kv.NewService(n))
	go n.srv.Serve(lis)

	n.log.Info("node started", "addr", n.addr, "term", st.HardState.Term, "commit", st.HardState.Commit,
		"snapshot", n.snapIndex, "entries", len(st.Entries))
	go n.run()
	return n, nil
}

// ID returns the node's ID.
func (n *Node) ID() raft.NodeID { return n.cfg.ID }

// Addr returns the node's gRPC address.
func (n *Node) Addr() string { return n.addr }

// Done is closed when the node has stopped.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns why the node stopped (nil after Stop).
func (n *Node) Err() error {
	select {
	case <-n.done:
		return n.err
	default:
		return nil
	}
}

// Stop shuts the node down. Everything acknowledged is already durable, so
// stopping is the same as crashing, minus in-flight requests.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stopc) })
	<-n.done
}

// deliver hands a message from a peer to run; it blocks (applying
// backpressure to that peer's stream) while run is busy.
func (n *Node) deliver(m raft.Message) {
	select {
	case n.recvc <- m:
	case <-n.stopc:
	}
}

// Leader implements kv.Backend.
func (n *Node) Leader() (raft.NodeID, string) {
	id := raft.NodeID(n.lead.Load())
	return id, n.cfg.Peers[id]
}

// Write implements kv.Backend.
func (n *Node) Write(ctx context.Context, cmd []byte) (kv.Result, kv.Header, error) {
	p := &proposal{data: cmd, done: make(chan writeResult, 1)}
	select {
	case n.propc <- p:
	case <-ctx.Done():
		return kv.Result{}, kv.Header{}, ctx.Err()
	case <-n.done:
		return kv.Result{}, kv.Header{}, kv.ErrStopped
	}
	select {
	case r := <-p.done:
		return r.res, r.hdr, r.err
	case <-ctx.Done():
		return kv.Result{}, kv.Header{}, ctx.Err()
	case <-n.done:
		return kv.Result{}, kv.Header{}, kv.ErrStopped
	}
}

// Read implements kv.Backend.
func (n *Node) Read(ctx context.Context, linearizable bool, fn func(*kv.StateMachine)) (kv.Header, error) {
	rr := &readRequest{linearizable: linearizable, fn: fn, done: make(chan readResult, 1)}
	select {
	case n.readc <- rr:
	case <-ctx.Done():
		return kv.Header{}, ctx.Err()
	case <-n.done:
		return kv.Header{}, kv.ErrStopped
	}
	select {
	case r := <-rr.done:
		return r.hdr, r.err
	case <-ctx.Done():
		return kv.Header{}, ctx.Err()
	case <-n.done:
		return kv.Header{}, kv.ErrStopped
	}
}

// Status returns the node's current status.
func (n *Node) Status() (Status, error) {
	ch := make(chan Status, 1)
	select {
	case n.statusc <- ch:
		return <-ch, nil
	case <-n.done:
		return Status{}, kv.ErrStopped
	}
}

func (n *Node) run() {
	defer n.shutdown()
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.core.Tick()
		case m := <-n.recvc:
			n.step(m)
		case p := <-n.propc:
			n.propose(p)
		case rr := <-n.readc:
			n.read(rr)
		case ch := <-n.statusc:
			ch <- n.status()
		case <-n.stopc:
			return
		}
		// Take everything else that is already waiting, so that one Ready
		// (and one fsync) covers it all.
	drain:
		for range 512 {
			select {
			case m := <-n.recvc:
				n.step(m)
			case p := <-n.propc:
				n.propose(p)
			case rr := <-n.readc:
				n.read(rr)
			default:
				break drain
			}
		}
		if n.core.HasReady() {
			if err := n.handleReady(n.core.Ready()); err != nil {
				n.err = err
				n.log.Error("node failed, stopping", "err", err)
				return
			}
		}
	}
}

func (n *Node) step(m raft.Message) {
	if err := n.core.Step(m); err != nil {
		n.log.Debug("dropped message", "msg", m.String(), "err", err)
	}
}

func (n *Node) propose(p *proposal) {
	index, term, err := n.core.Propose(p.data)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			err = kv.ErrNotLeader
		}
		p.done <- writeResult{err: err}
		return
	}
	p.index, p.term = index, term
	if old := n.waiters[index]; old != nil {
		// An earlier leadership of ours proposed at this index and the
		// entry was replaced before it was applied here.
		old.done <- writeResult{err: kv.ErrUnknownOutcome}
	}
	n.waiters[index] = p
}

func (n *Node) read(rr *readRequest) {
	if !rr.linearizable {
		rr.fn(n.sm)
		rr.done <- readResult{hdr: kv.Header{NodeID: n.cfg.ID, Term: n.term.Load(), Index: n.applied}}
		return
	}
	n.nextRead++
	if err := n.core.ReadIndex(n.nextRead); err != nil {
		rr.done <- readResult{err: kv.ErrNotLeader}
		return
	}
	rr.term = n.core.CurrentTerm()
	n.reads[n.nextRead] = rr
}

func (n *Node) handleReady(rd raft.Ready) error {
	if ss := rd.SoftState; ss != nil {
		if ss.State != n.state || raft.NodeID(n.lead.Load()) != ss.Lead {
			n.log.Info("role changed", "role", ss.State.String(), "term", n.core.CurrentTerm(), "leader", ss.Lead.String())
		}
		n.state = ss.State
		n.lead.Store(uint64(ss.Lead))
	}
	if !rd.HardState.IsEmpty() {
		n.term.Store(rd.HardState.Term)
	}

	// 1. Persist.
	if err := n.store.Save(rd.HardState, rd.Snapshot, rd.Entries); err != nil {
		return fmt.Errorf("persist: %w", err)
	}
	// 2. Send.
	n.trans.Send(rd.Messages)
	// 3. Apply.
	if s := rd.Snapshot; s != nil {
		if err := n.sm.Restore(s.Data); err != nil {
			return fmt.Errorf("restore snapshot %d: %w", s.Meta.Index, err)
		}
		n.applied, n.snapIndex = s.Meta.Index, s.Meta.Index
		n.snapsGot++
		n.log.Info("installed snapshot from leader", "index", s.Meta.Index, "term", s.Meta.Term, "bytes", len(s.Data))
		// Writes covered by the snapshot executed (or not) elsewhere; the
		// result is in the session table, where a retry will find it.
		for idx, p := range n.waiters {
			if idx <= s.Meta.Index {
				p.done <- writeResult{err: kv.ErrUnknownOutcome}
				delete(n.waiters, idx)
			}
		}
	}
	for _, e := range rd.CommittedEntries {
		var res kv.Result
		if e.Type == raft.EntryNormal && e.Data != nil {
			res = n.sm.Apply(e.Index, e.Data)
		}
		n.applied = e.Index
		if p := n.waiters[e.Index]; p != nil {
			delete(n.waiters, e.Index)
			if p.term == e.Term {
				p.done <- writeResult{res: res, hdr: kv.Header{NodeID: n.cfg.ID, Term: e.Term, Index: res.Index}}
			} else {
				// Another leader's entry took the slot: ours was lost.
				p.done <- writeResult{err: kv.ErrUnknownOutcome}
			}
		}
	}
	for _, rs := range rd.ReadStates {
		if rr := n.reads[rs.RequestCtx]; rr != nil {
			delete(n.reads, rs.RequestCtx)
			rr.index = rs.Index
			n.confirmed = append(n.confirmed, rr)
		}
	}
	n.core.Advance(rd)

	n.serveReads()
	if err := n.maybeSnapshot(); err != nil {
		return err
	}
	return nil
}

// serveReads answers confirmed reads whose index has been applied, and
// fails reads the core dropped because this node stopped leading.
func (n *Node) serveReads() {
	keep := n.confirmed[:0]
	for _, rr := range n.confirmed {
		if rr.index <= n.applied {
			rr.fn(n.sm)
			rr.done <- readResult{hdr: kv.Header{NodeID: n.cfg.ID, Term: rr.term, Index: rr.index}}
		} else {
			keep = append(keep, rr)
		}
	}
	clear(n.confirmed[len(keep):])
	n.confirmed = keep

	// The core drops pending reads when it stops leading; a new term or
	// role means these will never be confirmed.
	for ctx, rr := range n.reads {
		if n.state != raft.StateLeader || rr.term != n.core.CurrentTerm() {
			rr.done <- readResult{err: kv.ErrNotLeader}
			delete(n.reads, ctx)
		}
	}
}

// maybeSnapshot compacts the log once enough entries were applied.
func (n *Node) maybeSnapshot() error {
	if n.applied < n.snapIndex+n.cfg.SnapshotEvery {
		return nil
	}
	start := time.Now()
	if err := n.core.Compact(n.applied, n.sm.Snapshot()); err != nil {
		return fmt.Errorf("compact to %d: %w", n.applied, err)
	}
	snap := *n.core.LastSnapshot()
	suffix, err := n.core.Entries(n.applied+1, n.core.LastIndex()+1)
	if err != nil {
		return fmt.Errorf("entries after snapshot: %w", err)
	}
	if err := n.store.SaveSnapshot(snap, suffix); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}
	n.snapIndex = n.applied
	n.snapsTook++
	n.log.Info("took snapshot", "index", snap.Meta.Index, "bytes", len(snap.Data), "took", time.Since(start).Round(time.Millisecond))
	return nil
}

func (n *Node) status() Status {
	return Status{
		Status:             n.core.Status(),
		SnapshotIndex:      n.snapIndex,
		Keys:               n.sm.Len(),
		SnapshotsTaken:     n.snapsTook,
		SnapshotsInstalled: n.snapsGot,
	}
}

// shutdown runs when run returns: it fails everything still waiting and
// releases the server's resources.
func (n *Node) shutdown() {
	n.stopOnce.Do(func() { close(n.stopc) }) // unblocks deliver
	n.srv.Stop()
	n.trans.Close()
	if err := n.store.Close(); err != nil && n.err == nil {
		n.err = err
	}
	for _, p := range n.waiters {
		p.done <- writeResult{err: kv.ErrStopped}
	}
	for _, rr := range n.reads {
		rr.done <- readResult{err: kv.ErrStopped}
	}
	for _, rr := range n.confirmed {
		rr.done <- readResult{err: kv.ErrStopped}
	}
	n.log.Info("node stopped")
	close(n.done)
}
