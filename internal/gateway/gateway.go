// Package gateway is the HTTP and WebSocket front of a RaftScope cluster,
// for the dashboard: it follows every node's status and events, injects
// faults, runs KV requests, scenarios and benchmarks, and records sessions.
// docs/API.md describes the API.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
)

// Options configures a gateway.
type Options struct {
	Procs Processes
	// RecordingsDir is where sessions are recorded ("" records nothing).
	RecordingsDir string
	// MaxRecordingBytes caps one recording (default 256 MiB).
	MaxRecordingBytes int64
	// Scenarios holds the scenario files (*.json).
	Scenarios fs.FS
	// UI serves the dashboard; nil serves a placeholder page.
	UI     http.Handler
	Logger *slog.Logger
	// ScenarioHoldScale scales the pauses between scenario steps (default
	// 1; tests use a small value to play scenarios fast).
	ScenarioHoldScale float64
}

// Gateway is the HTTP and WebSocket server in front of a cluster.
type Gateway struct {
	opts  Options
	procs Processes
	log   *slog.Logger
	hub   *hub
	rec   *recorder
	mux   *http.ServeMux

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	watchers map[raft.NodeID]*watcher
	network  Network
	// config holds the settings changed through the gateway, applied again
	// to every node that restarts.
	config ConfigUpdate
	kvc    *kv.Client
	kvIDs  []raft.NodeID

	scenarios *scenarioRunner
	bench     *benchRunner

	// pushMu orders the settings sent to nodes: a node that comes back
	// while they change must not get the old ones after the new.
	pushMu sync.Mutex
}

// New starts a gateway: it begins following the nodes at once.
func New(opts Options) (*Gateway, error) {
	if opts.Procs == nil {
		return nil, errors.New("gateway: no processes")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.MaxRecordingBytes <= 0 {
		opts.MaxRecordingBytes = 256 << 20
	}
	g := &Gateway{opts: opts, procs: opts.Procs, log: opts.Logger, watchers: map[raft.NodeID]*watcher{}}
	g.ctx, g.cancel = context.WithCancel(context.Background())
	if opts.RecordingsDir != "" {
		g.rec = newRecorder(opts.RecordingsDir, opts.MaxRecordingBytes, g.hello)
	}
	g.hub = newHub(g.rec)
	if r, ok := opts.Procs.(*remote); ok {
		r.dial = func(id raft.NodeID) adminv1.AdminServiceClient {
			if w := g.watcher(id); w != nil {
				return w.admin
			}
			return nil
		}
	}
	scen, err := newScenarioRunner(g, opts.Scenarios)
	if err != nil {
		return nil, err
	}
	g.scenarios = scen
	g.bench = &benchRunner{g: g}
	if err := g.syncWatchers(); err != nil {
		return nil, err
	}
	if g.rec != nil {
		if _, err := g.rec.start(); err != nil {
			g.Close()
			return nil, err
		}
	}
	g.wg.Go(g.loop)
	g.routes()
	return g, nil
}

// Close stops everything the gateway runs; it leaves the nodes alone.
func (g *Gateway) Close() {
	g.scenarios.stop()
	g.bench.stop()
	g.cancel()
	g.wg.Wait()
	g.mu.Lock()
	ws := slices.Collect(maps.Values(g.watchers))
	g.watchers = map[raft.NodeID]*watcher{}
	if g.kvc != nil {
		g.kvc.Close()
	}
	g.mu.Unlock()
	for _, w := range ws {
		w.stop()
	}
	if g.rec != nil {
		g.rec.close()
	}
}

// Handler is the gateway's HTTP handler: the API under /api, the
// WebSocket at /ws and the dashboard everywhere else.
func (g *Gateway) Handler() http.Handler { return g.mux }

// loop flushes events and sends status snapshots.
func (g *Gateway) loop() {
	flush := time.NewTicker(flushEvery)
	defer flush.Stop()
	st := time.NewTicker(statusEvery)
	defer st.Stop()
	for {
		select {
		case <-g.ctx.Done():
			g.hub.flush()
			return
		case <-flush.C:
			g.hub.flush()
		case <-st.C:
			g.hub.broadcast(Message{Type: MsgStatus, Cluster: g.view()})
		}
	}
}

// syncWatchers follows the nodes the processes list, and stops following
// those it no longer lists.
func (g *Gateway) syncWatchers() error {
	ids := g.procs.IDs()
	var added []*watcher
	var removed []*watcher
	g.mu.Lock()
	for _, id := range ids {
		if _, ok := g.watchers[id]; ok {
			continue
		}
		w, err := newWatcher(id, g.procs.Addr(id))
		if err != nil {
			g.mu.Unlock()
			return err
		}
		g.watchers[id] = w
		added = append(added, w)
	}
	for id, w := range g.watchers {
		if !slices.Contains(ids, id) {
			delete(g.watchers, id)
			removed = append(removed, w)
		}
	}
	g.mu.Unlock()
	for _, w := range added {
		w.start(g.hub.addEvents, g.nodeUp, g.nodeDown)
	}
	for _, w := range removed {
		w.stop()
	}
	return nil
}

func (g *Gateway) watcher(id raft.NodeID) *watcher {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.watchers[id]
}

// nodeUp runs when a node answers again, after a restart: it gets the
// gateway's network rules and settings back.
func (g *Gateway) nodeUp(id raft.NodeID) {
	g.wg.Go(func() {
		if err := g.applyNode(g.ctx, id); err != nil {
			g.log.Warn("could not restore a node's rules", "node", id.String(), "err", err)
		}
	})
}

func (g *Gateway) nodeDown(raft.NodeID) {}

func (g *Gateway) applyNode(ctx context.Context, id raft.NodeID) error {
	w := g.watcher(id)
	if w == nil {
		return nil
	}
	g.pushMu.Lock()
	defer g.pushMu.Unlock()
	g.mu.Lock()
	rules := g.rulesFor(id)
	cfg := g.config
	g.mu.Unlock()
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := w.admin.SetLinkRules(cctx, &adminv1.SetLinkRulesRequest{Rules: rules}); err != nil {
		return err
	}
	if cfg != (ConfigUpdate{}) {
		if _, err := w.admin.SetConfig(cctx, configRequest(cfg)); err != nil {
			return err
		}
	}
	return nil
}

// dilationOf is the time dilation c sets, 1 if it sets none.
func dilationOf(c ConfigUpdate) uint32 {
	if c.TimeDilation == nil {
		return 1
	}
	return *c.TimeDilation
}

func configRequest(c ConfigUpdate) *adminv1.SetConfigRequest {
	return &adminv1.SetConfigRequest{TimeDilation: c.TimeDilation, PreVote: c.PreVote, CheckQuorum: c.CheckQuorum}
}

// hello is the first message to a subscriber, and the first line of a
// recording.
func (g *Gateway) hello() Message {
	m := Message{Type: MsgHello, Version: FormatVersion, Cluster: g.view(), Scenario: g.scenarios.state()}
	if g.rec != nil {
		m.Recording = g.rec.current()
	}
	return m
}

// view assembles the current state of the cluster.
func (g *Gateway) view() *ClusterView {
	cv := &ClusterView{Managed: g.procs.Managed(), Nodes: []NodeView{}}
	g.mu.Lock()
	cv.Network = copyNetwork(g.network)
	want := g.config
	g.mu.Unlock()
	var any *NodeStatus
	for _, id := range g.procs.IDs() {
		nv := NodeView{ID: uint64(id), Addr: g.procs.Addr(id), PID: g.procs.PID(id)}
		nv.Running = nv.PID != 0
		if w := g.watcher(id); w != nil {
			st, at, ok := w.view()
			nv.Reachable = ok
			if !cv.Managed {
				nv.Running = ok
			}
			if st != nil {
				nv.Status = statusFromProto(st)
				nv.StatusAge = float64(time.Since(at).Microseconds()) / 1000
				if ok {
					if any == nil || nv.Status.Role == "leader" {
						any = nv.Status
					}
					if nv.Status.Role == "leader" && nv.Status.Term >= cv.Term {
						cv.Leader, cv.Term = nv.ID, nv.Status.Term
					}
				}
			}
		}
		cv.Nodes = append(cv.Nodes, nv)
	}
	cv.Config = Config{TimeDilation: 1, PreVote: true, CheckQuorum: true}
	if any != nil {
		cv.Config = Config{TimeDilation: any.TimeDilation, PreVote: any.PreVote, CheckQuorum: any.CheckQuorum}
	}
	if want.TimeDilation != nil {
		cv.Config.TimeDilation = *want.TimeDilation
	}
	if want.PreVote != nil {
		cv.Config.PreVote = *want.PreVote
	}
	if want.CheckQuorum != nil {
		cv.Config.CheckQuorum = *want.CheckQuorum
	}
	return cv
}

func copyNetwork(n Network) Network {
	out := Network{Links: slices.Clone(n.Links)}
	for _, g := range n.Groups {
		out.Groups = append(out.Groups, slices.Clone(g))
	}
	return out
}

// rulesFor computes a node's link rules from the network state. The
// caller holds g.mu.
func (g *Gateway) rulesFor(id raft.NodeID) []*adminv1.LinkRule {
	group := func(n uint64) int {
		for i, grp := range g.network.Groups {
			if slices.Contains(grp, n) {
				return i
			}
		}
		return len(g.network.Groups)
	}
	var out []*adminv1.LinkRule
	for _, p := range g.procs.IDs() {
		if p == id {
			continue
		}
		r := &adminv1.LinkRule{Peer: uint64(p)}
		if len(g.network.Groups) > 0 && group(uint64(id)) != group(uint64(p)) {
			r.Block, r.BlockIn = true, true
		}
		for _, l := range g.network.Links {
			if l.From == uint64(id) && l.To == uint64(p) {
				r.Block = r.Block || l.Block
				r.DropPercent, r.DuplicatePercent, r.ReorderPercent = l.DropPercent, l.DuplicatePercent, l.ReorderPercent
				r.DelayMs, r.JitterMs = l.DelayMs, l.JitterMs
			}
		}
		if r.Block || r.BlockIn || r.DropPercent > 0 || r.DuplicatePercent > 0 || r.ReorderPercent > 0 || r.DelayMs > 0 || r.JitterMs > 0 {
			out = append(out, r)
		}
	}
	return out
}

// applyNetwork pushes the network state to every node that answers.
// Nodes that do not get it when they come back.
func (g *Gateway) applyNetwork(ctx context.Context) error {
	g.pushMu.Lock()
	defer g.pushMu.Unlock()
	var errs []error
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, id := range g.procs.IDs() {
		w := g.watcher(id)
		if w == nil {
			continue
		}
		if _, _, ok := w.view(); !ok {
			continue
		}
		g.mu.Lock()
		rules := g.rulesFor(id)
		g.mu.Unlock()
		wg.Go(func() {
			cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if _, err := w.admin.SetLinkRules(cctx, &adminv1.SetLinkRulesRequest{Rules: rules}); err != nil && !w.lost(err) {
				mu.Lock()
				errs = append(errs, fmt.Errorf("%v: %w", id, err))
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// act reports an action to every subscriber and the recording.
func (g *Gateway) act(source, kind string, node raft.NodeID, detail string, err error) {
	a := &Action{Kind: kind, Node: uint64(node), Detail: detail, Source: source, OK: err == nil}
	if err != nil {
		a.Error = err.Error()
	}
	g.hub.broadcast(Message{Type: MsgAction, Action: a})
}

// parseNode reads a node reference: 3, n3 or "leader".
func (g *Gateway) parseNode(s string) (raft.NodeID, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "leader" {
		if cv := g.view(); cv.Leader != 0 {
			return raft.NodeID(cv.Leader), nil
		}
		return raft.None, errNoLeader
	}
	n, err := strconv.ParseUint(strings.TrimPrefix(s, "n"), 10, 64)
	if err != nil || n == 0 {
		return raft.None, fmt.Errorf("%w: %q", errBadNode, s)
	}
	id := raft.NodeID(n)
	if !slices.Contains(g.procs.IDs(), id) {
		return raft.None, fmt.Errorf("%w: %v", errUnknownNode, id)
	}
	return id, nil
}

var (
	errNoLeader    = errors.New("no leader right now")
	errBadNode     = errors.New("bad node reference")
	errUnknownNode = errors.New("no such node")
)

// leader returns the current leader's Admin client.
func (g *Gateway) leader() (raft.NodeID, adminv1.AdminServiceClient, error) {
	cv := g.view()
	if cv.Leader == 0 {
		return raft.None, nil, errNoLeader
	}
	w := g.watcher(raft.NodeID(cv.Leader))
	if w == nil {
		return raft.None, nil, errNoLeader
	}
	return raft.NodeID(cv.Leader), w.admin, nil
}

// onLeader runs f against the leader, finding the leader again while there
// is none or f says the node it reached is not the leader.
func (g *Gateway) onLeader(ctx context.Context, f func(context.Context, adminv1.AdminServiceClient) error) error {
	var last error
	for {
		_, a, err := g.leader()
		if err == nil {
			err = f(ctx, a)
			if err == nil {
				return nil
			}
			if c := status.Code(err); c != codes.FailedPrecondition && c != codes.Unavailable {
				return err
			}
		}
		last = err
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), last)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// setConfig changes settings on every node that answers, and remembers
// them for nodes that restart.
func (g *Gateway) setConfig(ctx context.Context, u ConfigUpdate) error {
	if u.TimeDilation != nil && (*u.TimeDilation < 1 || *u.TimeDilation > 100) {
		return fmt.Errorf("%w: time dilation must be 1 to 100", errBadRequest)
	}
	g.pushMu.Lock()
	defer g.pushMu.Unlock()
	g.mu.Lock()
	oldDilation := dilationOf(g.config)
	if u.TimeDilation != nil {
		g.config.TimeDilation = u.TimeDilation
	}
	if u.PreVote != nil {
		g.config.PreVote = u.PreVote
	}
	if u.CheckQuorum != nil {
		g.config.CheckQuorum = u.CheckQuorum
	}
	cfg := g.config
	g.mu.Unlock()
	// A follower whose clock runs faster than the leader's times out
	// between heartbeats and starts an election. So the leader slows down
	// last and speeds up first.
	ids := g.procs.IDs()
	if lead, _, err := g.leader(); err == nil {
		ids = slices.DeleteFunc(ids, func(id raft.NodeID) bool { return id == lead })
		if dilationOf(cfg) > oldDilation {
			ids = append(ids, lead)
		} else {
			ids = append([]raft.NodeID{lead}, ids...)
		}
	}
	var errs []error
	for _, id := range ids {
		w := g.watcher(id)
		if w == nil {
			continue
		}
		if _, _, ok := w.view(); !ok {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := w.admin.SetConfig(cctx, configRequest(cfg))
		cancel()
		if err != nil && !w.lost(err) {
			errs = append(errs, fmt.Errorf("%v: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

var errBadRequest = errors.New("bad request")

// kill crashes a node.
func (g *Gateway) kill(id raft.NodeID) error { return g.procs.Kill(id) }

// restart starts a stopped node; it gets its rules back once it answers.
func (g *Gateway) restart(id raft.NodeID) error { return g.procs.Start(id) }

// wipe replaces a node's disk, the safe way: the node leaves the
// configuration, its data is deleted, and it joins again as a new server
// (a learner that catches up, through a snapshot if the log was
// compacted, and is then promoted to voter). Restarting a voter with an
// empty disk instead could lose committed entries: it has forgotten what
// it acknowledged and whom it voted for.
func (g *Gateway) wipe(ctx context.Context, id raft.NodeID, progress func(string)) error {
	if !g.procs.Managed() {
		return ErrNotManaged
	}
	progress(fmt.Sprintf("removing %v from the configuration", id))
	if err := g.onLeader(ctx, func(ctx context.Context, a adminv1.AdminServiceClient) error {
		_, err := a.RemoveNode(ctx, &adminv1.RemoveNodeRequest{Id: uint64(id)})
		if status.Code(err) == codes.InvalidArgument && strings.Contains(err.Error(), "not a member") {
			return nil // removed already (an earlier wipe stopped halfway)
		}
		return err
	}); err != nil {
		return fmt.Errorf("remove %v: %w", id, err)
	}
	if g.procs.PID(id) != 0 {
		if err := g.procs.Kill(id); err != nil {
			return err
		}
	}
	progress(fmt.Sprintf("deleting %v's data and starting it empty", id))
	if err := g.procs.Wipe(id); err != nil {
		return err
	}
	if err := g.procs.Start(id); err != nil {
		return err
	}
	progress(fmt.Sprintf("adding %v back: a learner until it has caught up, then a voter", id))
	return g.onLeader(ctx, func(ctx context.Context, a adminv1.AdminServiceClient) error {
		_, err := a.AddNode(ctx, &adminv1.AddNodeRequest{Id: uint64(id), Addr: g.procs.Addr(id)})
		return err
	})
}

// heal removes every network fault and restarts the stopped nodes.
func (g *Gateway) heal(ctx context.Context) error {
	g.mu.Lock()
	g.network = Network{}
	g.mu.Unlock()
	err := g.applyNetwork(ctx)
	if g.procs.Managed() {
		for _, id := range g.procs.IDs() {
			if g.procs.PID(id) == 0 {
				err = errors.Join(err, g.procs.Start(id))
			}
		}
	}
	return err
}

func (g *Gateway) setPartition(ctx context.Context, groups [][]uint64) error {
	ids := g.procs.IDs()
	seen := map[uint64]bool{}
	var clean [][]uint64
	for _, grp := range groups {
		var c []uint64
		for _, n := range grp {
			if !slices.Contains(ids, raft.NodeID(n)) {
				return fmt.Errorf("%w: %v", errUnknownNode, raft.NodeID(n))
			}
			if seen[n] {
				return fmt.Errorf("%w: %v is in two groups", errBadRequest, raft.NodeID(n))
			}
			seen[n] = true
			c = append(c, n)
		}
		if len(c) > 0 {
			clean = append(clean, c)
		}
	}
	g.mu.Lock()
	g.network.Groups = clean
	g.mu.Unlock()
	return g.applyNetwork(ctx)
}

func (g *Gateway) setLinks(ctx context.Context, links []LinkRule, replace bool) error {
	ids := g.procs.IDs()
	for _, l := range links {
		if l.From == l.To || !slices.Contains(ids, raft.NodeID(l.From)) || !slices.Contains(ids, raft.NodeID(l.To)) {
			return fmt.Errorf("%w: link %d→%d", errBadRequest, l.From, l.To)
		}
		if l.BlockIn {
			return fmt.Errorf("%w: block_in is not a link rule; block the opposite link instead", errBadRequest)
		}
	}
	g.mu.Lock()
	if replace {
		g.network.Links = nil
	}
	for _, l := range links {
		g.network.Links = slices.DeleteFunc(g.network.Links, func(o LinkRule) bool { return o.From == l.From && o.To == l.To })
		if !l.zero() {
			g.network.Links = append(g.network.Links, l)
		}
	}
	slices.SortFunc(g.network.Links, func(a, b LinkRule) int {
		if a.From != b.From {
			return int(a.From) - int(b.From)
		}
		return int(a.To) - int(b.To)
	})
	g.mu.Unlock()
	return g.applyNetwork(ctx)
}

// transfer hands the leadership to target and waits until it leads. A
// transfer the leader abandons (the target did not take over in time, as
// on a busy machine) is tried again until ctx ends.
func (g *Gateway) transfer(ctx context.Context, target raft.NodeID) error {
	for {
		err := g.onLeader(ctx, func(ctx context.Context, a adminv1.AdminServiceClient) error {
			if lead, _, _ := g.leader(); lead == target {
				return nil
			}
			_, err := a.TransferLeadership(ctx, &adminv1.TransferLeadershipRequest{Target: uint64(target)})
			return err
		})
		if status.Code(err) != codes.Aborted {
			return err
		}
		if !sleepCtx(ctx, 100*time.Millisecond) {
			return err
		}
	}
}

// addNode starts a new server and adds it to the configuration.
func (g *Gateway) addNode(ctx context.Context) (raft.NodeID, error) {
	id, addr, err := g.procs.Allocate()
	if err != nil {
		return raft.None, err
	}
	if err := g.syncWatchers(); err != nil {
		return id, err
	}
	if err := g.procs.Start(id); err != nil {
		return id, err
	}
	err = g.onLeader(ctx, func(ctx context.Context, a adminv1.AdminServiceClient) error {
		_, err := a.AddNode(ctx, &adminv1.AddNodeRequest{Id: uint64(id), Addr: addr})
		return err
	})
	return id, err
}

// removeNode takes a server out of the configuration and stops it.
func (g *Gateway) removeNode(ctx context.Context, id raft.NodeID) error {
	if err := g.onLeader(ctx, func(ctx context.Context, a adminv1.AdminServiceClient) error {
		_, err := a.RemoveNode(ctx, &adminv1.RemoveNodeRequest{Id: uint64(id)})
		return err
	}); err != nil {
		return err
	}
	if err := g.procs.Kill(id); err != nil && g.procs.Managed() && g.procs.PID(id) != 0 {
		return err
	}
	g.mu.Lock()
	g.network.Links = slices.DeleteFunc(g.network.Links, func(l LinkRule) bool { return l.From == uint64(id) || l.To == uint64(id) })
	for i, grp := range g.network.Groups {
		g.network.Groups[i] = slices.DeleteFunc(grp, func(n uint64) bool { return n == uint64(id) })
	}
	g.mu.Unlock()
	if err := g.procs.Forget(id); err != nil {
		return err
	}
	return g.syncWatchers()
}
