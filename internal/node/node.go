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
//
// A new cluster is bootstrapped by writing the same committed first entry
// (raft.BootstrapEntry, carrying every initial server's address) on each
// initial server. A server started with Join begins empty and is added by
// the leader (Admin.AddNode): as a learner first, then as a voter once it
// has caught up. Addresses of later members travel in the configuration
// change entries and live in the state machine's address book.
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

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	raftv1 "github.com/surya-8143/raftscope/gen/raft/v1"
	"github.com/surya-8143/raftscope/internal/events"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/storage"
	"github.com/surya-8143/raftscope/internal/transport"
)

// Defaults for Config.
const (
	DefaultTickInterval  = 10 * time.Millisecond
	DefaultSnapshotEvery = 10000
	// DefaultMaxInflightMsgs is how many AppendEntries the leader keeps in
	// flight to one follower (pipelining). 1 would wait for each answer.
	DefaultMaxInflightMsgs = 64
	// DefaultInputsPerReady bounds the inputs (messages, proposals, reads)
	// the driver takes before handling one Ready, with its one fsync.
	DefaultInputsPerReady = 512
	// MaxTimeDilation is the slowest the clock can be made to run.
	MaxTimeDilation = 100
)

// Config configures a node.
type Config struct {
	ID raft.NodeID
	// Peers maps servers, this one included, to the address their gRPC
	// server listens on. For a new cluster it is the initial
	// configuration. A joining server needs at least the current members.
	Peers   map[raft.NodeID]string
	DataDir string
	// Join starts a server that is not in the initial configuration: it
	// does not bootstrap and waits for the leader to add it. It matters
	// only the first time DataDir is used. Starting a server meant to join
	// without it would bootstrap a conflicting first entry.
	Join bool

	// TickInterval is the length of one logical clock tick.
	TickInterval  time.Duration
	ElectionTick  int
	HeartbeatTick int
	// SnapshotEvery is how many applied entries trigger a snapshot.
	SnapshotEvery     uint64
	SnapshotChunkSize uint64
	MaxSizePerMsg     uint64
	// MaxInflightMsgs caps the AppendEntries in flight to one follower
	// (default DefaultMaxInflightMsgs).
	MaxInflightMsgs int
	// NoProposalBatching proposes each write on its own instead of
	// gathering the writes taken in one loop iteration into one append.
	NoProposalBatching bool
	// SyncCommit fsyncs a Ready whose only durable change is a higher
	// commit index (see storage.Options.SyncCommit).
	SyncCommit bool
	// InputsPerReady bounds the inputs taken before each Ready (default
	// DefaultInputsPerReady); 1 handles a Ready, and fsyncs, after every
	// input.
	InputsPerReady int
	// MaxSessions bounds the client session table (kv.DefaultMaxSessions).
	MaxSessions int

	// PreVote and CheckQuorum turn on those election rules (they can be
	// changed at runtime through Admin.SetConfig).
	PreVote, CheckQuorum bool
	// TimeDilation makes every tick last this many times longer (1 to
	// MaxTimeDilation), to watch elections in slow motion.
	TimeDilation int
	// OnCrash, if set, is what Admin.Crash does (the CLI exits the
	// process). Without it the node stops in-process.
	OnCrash func()

	// NoSync skips fsync. Only for tests: a crash can lose acknowledged
	// writes.
	NoSync bool
	Logger *slog.Logger
}

// Status describes a running node.
type Status struct {
	raft.Status
	Addr               string
	SnapshotIndex      uint64
	Keys               int
	SnapshotsTaken     int
	SnapshotsInstalled int
	TimeDilation       int
	TickInterval       time.Duration
	// Members is the address book.
	Members         map[raft.NodeID]string
	LinkRules       map[raft.NodeID]transport.LinkRule
	MessagesDropped uint64
	EventsDropped   uint64
	// Work counters since start, to measure what a write costs: Readies
	// handled, WAL fsyncs, and AppendEntries sent that carried entries.
	Readies     uint64
	Fsyncs      uint64
	AppendsSent uint64
	// LogTail holds the last entries of the log (see StatusWithLog).
	LogTail []raft.Entry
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

	recvc chan raft.Message
	propc chan *proposal
	readc chan *readRequest
	ctlc  chan func() // run these in the driver loop
	evs   *events.Emitter

	stopOnce sync.Once
	stopc    chan struct{}
	done     chan struct{}
	err      error // why run stopped, set before done is closed

	// lead and term are published by run for Leader and response headers.
	lead atomic.Uint64
	term atomic.Uint64

	// The rest is owned by run.
	ticker    *time.Ticker
	dilation  int
	hbFrom    map[raft.NodeID]bool // the last AppendEntries from a peer was a heartbeat
	state     raft.StateType
	applied   uint64
	snapIndex uint64
	waiters   map[uint64]*proposal // writes waiting to apply, by log index
	batch     []*proposal          // writes taken this iteration, not yet proposed
	reads     map[uint64]*readRequest
	confirmed []*readRequest // reads with a read index, waiting to apply
	nextRead  uint64
	snapsTook int
	snapsGot  int
	readies   uint64
	appends   uint64
}

type proposal struct {
	data  []byte
	cc    *raft.ConfChange // a membership change instead of a command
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
	if cfg.MaxInflightMsgs <= 0 {
		cfg.MaxInflightMsgs = DefaultMaxInflightMsgs
	}
	if cfg.InputsPerReady <= 0 {
		cfg.InputsPerReady = DefaultInputsPerReady
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.TimeDilation = min(max(cfg.TimeDilation, 1), MaxTimeDilation)
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("node: %v is not in the peer list", cfg.ID)
	}
	n := &Node{
		cfg:      cfg,
		log:      cfg.Logger.With("node", cfg.ID.String()),
		addr:     cfg.Peers[cfg.ID],
		recvc:    make(chan raft.Message, 1024),
		propc:    make(chan *proposal, 1024),
		readc:    make(chan *readRequest, 1024),
		ctlc:     make(chan func(), 64),
		evs:      events.NewEmitter(cfg.ID),
		stopc:    make(chan struct{}),
		done:     make(chan struct{}),
		waiters:  map[uint64]*proposal{},
		reads:    map[uint64]*readRequest{},
		dilation: cfg.TimeDilation,
		hbFrom:   map[raft.NodeID]bool{},
	}

	store, st, err := storage.Open(cfg.DataDir, storage.Options{NoSync: cfg.NoSync, SyncCommit: cfg.SyncCommit})
	if err != nil {
		return nil, fmt.Errorf("node: open storage: %w", err)
	}
	n.store = store
	peers := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peers = append(peers, id)
	}
	slices.Sort(peers)
	fresh := st.HardState.IsEmpty() && st.Snapshot == nil && len(st.Entries) == 0
	if fresh && !cfg.Join {
		// A new cluster: every initial server writes the same committed
		// first entry, which names the voters and their addresses.
		boot := raft.BootstrapEntry(peers, kv.EncodeAddresses(cfg.Peers))
		if err := store.Save(raft.BootstrapHardState, nil, []raft.Entry{boot}); err != nil {
			store.Close()
			return nil, fmt.Errorf("node: bootstrap: %w", err)
		}
		st.HardState, st.Entries = raft.BootstrapHardState, []raft.Entry{boot}
		n.log.Info("bootstrapped a new cluster", "voters", fmt.Sprint(peers))
	}
	n.sm = kv.NewStateMachine(cfg.MaxSessions)
	if st.Snapshot != nil {
		if err := n.sm.Restore(st.Snapshot.Data); err != nil {
			store.Close()
			return nil, fmt.Errorf("node: restore snapshot %d: %w", st.Snapshot.Meta.Index, err)
		}
		n.applied, n.snapIndex = st.Snapshot.Meta.Index, st.Snapshot.Meta.Index
	}
	corePeers := peers
	if cfg.Join {
		// Not a member yet: the configuration comes from the leader.
		corePeers = nil
	}
	n.core, err = raft.New(raft.Config{
		ID:                cfg.ID,
		Peers:             corePeers,
		PreVote:           cfg.PreVote,
		CheckQuorum:       cfg.CheckQuorum,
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
	n.trans.OnDrop(n.onDrop)
	// Members known from the snapshot, and any added in the log.
	for id, addr := range n.sm.Members() {
		n.addPeer(id, addr)
	}
	for _, e := range st.Entries {
		n.learnAddress(e)
	}
	n.srv = grpc.NewServer(grpc.MaxRecvMsgSize(transport.MaxMsgSize), grpc.MaxSendMsgSize(transport.MaxMsgSize))
	raftv1.RegisterRaftPeerServiceServer(n.srv, n.trans.Server())
	kvv1.RegisterKVServiceServer(n.srv, kv.NewService(n))
	adminv1.RegisterAdminServiceServer(n.srv, &admin{n: n})
	go n.srv.Serve(lis)

	n.log.Info("node started", "addr", n.addr, "term", st.HardState.Term, "commit", st.HardState.Commit,
		"snapshot", n.snapIndex, "entries", len(st.Entries), "join", cfg.Join && fresh)
	n.evs.Emit(events.Event{Type: events.NodeStart, Term: st.HardState.Term, Commit: st.HardState.Commit, Index: n.snapIndex})
	go n.run()
	return n, nil
}

// Events returns the node's event emitter.
func (n *Node) Events() *events.Emitter { return n.evs }

// addPeer makes the transport reach a server.
func (n *Node) addPeer(id raft.NodeID, addr string) {
	if id == n.cfg.ID || addr == "" {
		return
	}
	if err := n.trans.AddPeer(id, addr); err != nil {
		n.log.Warn("cannot reach new member", "peer", id.String(), "addr", addr, "err", err)
	}
}

// learnAddress picks up the addresses a configuration change entry
// carries, as soon as the entry is in the log: the leader must reach a new
// learner before the change commits.
func (n *Node) learnAddress(e raft.Entry) {
	if e.Type != raft.EntryConfChange {
		return
	}
	cc, err := raft.UnmarshalConfChange(e.Data)
	if err != nil || len(cc.Context) == 0 {
		return
	}
	switch cc.Type {
	case raft.ConfAddLearner:
		n.addPeer(cc.NodeID, string(cc.Context))
	case raft.ConfBootstrap:
		if addrs, err := kv.DecodeAddresses(cc.Context); err == nil {
			for id, addr := range addrs {
				n.addPeer(id, addr)
			}
		}
	}
}

// exec runs f in the driver loop and waits for it. If it returns an
// error, f may run later or never: callers must take results from f only
// after a nil error (or through a buffered channel).
func (n *Node) exec(ctx context.Context, f func()) error {
	done := make(chan struct{})
	select {
	case n.ctlc <- func() { f(); close(done) }:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopc:
		return kv.ErrStopped
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopc:
		// The loop is gone (or finishing f): don't wait for shutdown,
		// which waits for the gRPC handlers that may be calling us.
		return kv.ErrStopped
	}
}

// ListKeys reads up to limit keys starting with prefix from this node's
// own state machine (a stale read), with the applied index it read them at.
func (n *Node) ListKeys(ctx context.Context, prefix string, limit int) (kvs []kv.KV, more bool, applied uint64, total int, err error) {
	err = n.exec(ctx, func() {
		kvs, more = n.sm.Scan(prefix, limit)
		for i := range kvs {
			kvs[i].Value = slices.Clone(kvs[i].Value)
		}
		applied, total = n.applied, n.sm.Len()
	})
	return kvs, more, applied, total, err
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

// crash is Admin.Crash: the node stops at once.
func (n *Node) crash() {
	n.evs.Emit(events.Event{Type: events.Crash, Term: n.term.Load()})
	n.log.Warn("crashing on request")
	if n.cfg.OnCrash != nil {
		n.cfg.OnCrash()
		return
	}
	n.stopOnce.Do(func() { close(n.stopc) })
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
	if addr, ok := n.cfg.Peers[id]; ok {
		return id, addr
	}
	// A member added after this node started: its address came from the
	// configuration change.
	return id, n.trans.Addr(id)
}

// Write implements kv.Backend.
func (n *Node) Write(ctx context.Context, cmd []byte) (res kv.Result, hdr kv.Header, err error) {
	if n.evs.Subscribed() {
		what := kv.DescribeCommand(cmd)
		n.evs.Emit(events.Event{Type: events.ClientRequest, Detail: what})
		defer func() {
			n.evs.Emit(events.Event{Type: events.ClientResponse, Detail: what, Index: hdr.Index, Term: hdr.Term, Reject: err != nil})
		}()
	}
	return n.write(ctx, &proposal{data: cmd, done: make(chan writeResult, 1)})
}

// write submits a proposal and waits for its outcome.
func (n *Node) write(ctx context.Context, p *proposal) (kv.Result, kv.Header, error) {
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
func (n *Node) Read(ctx context.Context, linearizable bool, fn func(*kv.StateMachine)) (hdr kv.Header, err error) {
	if n.evs.Subscribed() {
		what := "stale read"
		if linearizable {
			what = "linearizable read"
		}
		n.evs.Emit(events.Event{Type: events.ClientRequest, Detail: what})
		defer func() {
			n.evs.Emit(events.Event{Type: events.ClientResponse, Detail: what, Index: hdr.Index, Term: hdr.Term, Reject: err != nil})
		}()
	}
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
func (n *Node) Status() (Status, error) { return n.StatusWithLog(0) }

// StatusWithLog returns the node's status with up to tail of the last log
// entries.
func (n *Node) StatusWithLog(tail int) (Status, error) {
	ch := make(chan Status, 1)
	if err := n.exec(context.Background(), func() { ch <- n.status(tail) }); err != nil {
		return Status{}, err
	}
	return <-ch, nil
}

// tick returns the current length of a tick.
func (n *Node) tick() time.Duration { return n.cfg.TickInterval * time.Duration(n.dilation) }

func (n *Node) run() {
	defer n.shutdown()
	n.ticker = time.NewTicker(n.tick())
	defer n.ticker.Stop()
	for {
		select {
		case <-n.ticker.C:
			n.core.Tick()
		case m := <-n.recvc:
			n.step(m)
		case p := <-n.propc:
			n.queueProposal(p)
		case rr := <-n.readc:
			n.read(rr)
		case f := <-n.ctlc:
			n.flushProposals()
			f()
		case <-n.stopc:
			return
		}
		// Take everything else that is already waiting, so that one Ready
		// (and one fsync) covers it all: group commit.
	drain:
		for range n.cfg.InputsPerReady - 1 {
			select {
			case m := <-n.recvc:
				n.step(m)
			case p := <-n.propc:
				n.queueProposal(p)
			case rr := <-n.readc:
				n.read(rr)
			case f := <-n.ctlc:
				n.flushProposals()
				f()
			default:
				break drain
			}
		}
		n.flushProposals()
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
	if m.Type == raft.MsgApp {
		n.hbFrom[m.From] = m.IsHeartbeat()
	}
	if err := n.core.Step(m); err != nil {
		n.log.Debug("dropped message", "msg", m.String(), "err", err)
	}
}

// queueProposal takes a write. Writes are batched: those taken in one loop
// iteration become consecutive entries, appended and sent to the followers
// together by flushProposals. A configuration change goes on its own, after
// the writes taken before it.
func (n *Node) queueProposal(p *proposal) {
	if p.cc != nil || n.cfg.NoProposalBatching {
		n.flushProposals()
		n.propose(p)
		return
	}
	n.batch = append(n.batch, p)
}

// flushProposals proposes the batched writes as one append.
func (n *Node) flushProposals() {
	if len(n.batch) == 0 {
		return
	}
	data := make([][]byte, len(n.batch))
	for i, p := range n.batch {
		data[i] = p.data
	}
	first, term, err := n.core.ProposeBatch(data)
	for i, p := range n.batch {
		if err != nil {
			p.done <- writeResult{err: proposeError(err)}
		} else {
			n.wait(p, first+uint64(i), term)
		}
		n.batch[i] = nil
	}
	n.batch = n.batch[:0]
}

func (n *Node) propose(p *proposal) {
	var index, term uint64
	var err error
	if p.cc != nil {
		index, term, err = n.core.ProposeConfChange(*p.cc)
	} else {
		index, term, err = n.core.Propose(p.data)
	}
	if err != nil {
		p.done <- writeResult{err: proposeError(err)}
		return
	}
	n.wait(p, index, term)
}

func proposeError(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return kv.ErrNotLeader
	case errors.Is(err, raft.ErrTransferring):
		return kv.ErrBusy
	}
	return err
}

// wait registers a proposed write to be answered once index applies.
func (n *Node) wait(p *proposal, index, term uint64) {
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
	if n.evs.Subscribed() {
		n.emitReady(rd)
	}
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
	for _, e := range rd.Entries {
		n.learnAddress(e)
	}
	// 2. Send.
	n.readies++
	for _, m := range rd.Messages {
		if m.Type == raft.MsgApp && len(m.Entries) > 0 {
			n.appends++
		}
	}
	n.trans.Send(rd.Messages)
	// 3. Apply.
	if s := rd.Snapshot; s != nil {
		if err := n.sm.Restore(s.Data); err != nil {
			return fmt.Errorf("restore snapshot %d: %w", s.Meta.Index, err)
		}
		n.applied, n.snapIndex = s.Meta.Index, s.Meta.Index
		n.snapsGot++
		for id, addr := range n.sm.Members() {
			n.addPeer(id, addr)
		}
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
		switch {
		case e.Type == raft.EntryConfChange:
			n.applyConfChange(e)
			res.Index = e.Index
		case e.Data != nil:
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

// applyConfChange applies a committed configuration change to the
// address book, and stops sending to a removed server that was not in the
// static peer list.
func (n *Node) applyConfChange(e raft.Entry) {
	cc, err := raft.UnmarshalConfChange(e.Data)
	if err != nil {
		n.log.Error("bad configuration change in the log", "index", e.Index, "err", err)
		return
	}
	if err := n.sm.ApplyConfChange(cc); err != nil {
		n.log.Error("bad configuration change in the log", "index", e.Index, "err", err)
		return
	}
	switch cc.Type {
	case raft.ConfRemoveNode:
		if _, static := n.cfg.Peers[cc.NodeID]; !static && cc.NodeID != n.cfg.ID {
			n.trans.RemovePeer(cc.NodeID)
		}
	case raft.ConfBootstrap:
	default:
		n.learnAddress(e)
	}
	n.log.Info("configuration changed", "change", cc.Type.String(), "peer", cc.NodeID.String(), "index", e.Index,
		"voters", fmt.Sprint(n.core.Conf().Voters), "learners", fmt.Sprint(n.core.Conf().Learners))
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

func (n *Node) status(tail int) Status {
	s := Status{
		Status:             n.core.Status(),
		Addr:               n.addr,
		SnapshotIndex:      n.snapIndex,
		Keys:               n.sm.Len(),
		SnapshotsTaken:     n.snapsTook,
		SnapshotsInstalled: n.snapsGot,
		TimeDilation:       n.dilation,
		TickInterval:       n.cfg.TickInterval,
		Members:            n.sm.Members(),
		LinkRules:          n.trans.Rules(),
		EventsDropped:      n.evs.Dropped(),
		Readies:            n.readies,
		Fsyncs:             n.store.Syncs(),
		AppendsSent:        n.appends,
	}
	for _, d := range n.trans.Dropped() {
		s.MessagesDropped += d
	}
	if tail > 0 {
		last := n.core.LastIndex()
		lo := max(s.FirstIndex, last-min(last, uint64(tail))+1)
		if ents, err := n.core.Entries(lo, last+1); err == nil {
			s.LogTail = ents
		}
	}
	return s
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
