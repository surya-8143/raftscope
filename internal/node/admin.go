package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/events"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/transport"
)

// admin implements adminv1.AdminServiceServer for a node.
type admin struct {
	adminv1.UnimplementedAdminServiceServer
	n *Node
}

// defaultWait bounds calls that wait for the cluster when the client set
// no deadline, in election timeouts.
const defaultWait = 50

func (a *admin) withDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	n := a.n
	et := n.cfg.ElectionTick
	if et <= 0 {
		et = raft.DefaultElectionTick
	}
	return context.WithTimeout(ctx, defaultWait*time.Duration(et)*n.tick())
}

// notLeader is the error for a call only the leader can serve.
func (a *admin) notLeader() error {
	id, addr := a.n.Leader()
	if id == raft.None {
		return status.Error(codes.Unavailable, "no leader known yet")
	}
	st := status.New(codes.FailedPrecondition, fmt.Sprintf("not the leader; the leader is %v at %s", id, addr))
	if d, err := st.WithDetails(protoadapt.MessageV1Of(&kvv1.NotLeader{LeaderId: uint64(id), LeaderAddr: addr})); err == nil {
		st = d
	}
	return st.Err()
}

func (a *admin) toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, kv.ErrNotLeader), errors.Is(err, raft.ErrNotLeader):
		return a.notLeader()
	case errors.Is(err, raft.ErrInvalidConfChange):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, kv.ErrStopped), errors.Is(err, kv.ErrUnknownOutcome), errors.Is(err, kv.ErrBusy),
		errors.Is(err, raft.ErrConfChangePending):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}

func (a *admin) GetStatus(ctx context.Context, req *adminv1.GetStatusRequest) (*adminv1.GetStatusResponse, error) {
	tail := int(req.LogTail)
	if tail == 0 {
		tail = 16
	}
	s, err := a.n.StatusWithLog(min(tail, 256))
	if err != nil {
		return nil, a.toStatus(err)
	}
	return &adminv1.GetStatusResponse{Status: statusToProto(s)}, nil
}

func (a *admin) StreamEvents(_ *adminv1.StreamEventsRequest, stream adminv1.AdminService_StreamEventsServer) error {
	sub := a.n.evs.Subscribe(8192)
	defer sub.Close()
	batch := make([]*adminv1.Event, 0, 256)
	for {
		select {
		case ev := <-sub.C():
			batch = append(batch[:0], eventToProto(ev))
		case <-stream.Context().Done():
			return nil
		case <-a.n.done:
			return status.Error(codes.Unavailable, "node stopped")
		}
	more:
		for len(batch) < cap(batch) {
			select {
			case ev := <-sub.C():
				batch = append(batch, eventToProto(ev))
			default:
				break more
			}
		}
		if lost := sub.TakeDropped(); lost > 0 {
			ov := &adminv1.Event{Node: uint64(a.n.cfg.ID), Type: adminv1.EventType_EVENT_TYPE_OVERFLOW,
				UnixNanos: time.Now().UnixNano(), Count: uint32(min(lost, 1<<32-1))}
			batch = append([]*adminv1.Event{ov}, batch...)
		}
		if err := stream.Send(&adminv1.StreamEventsResponse{Events: batch}); err != nil {
			return err
		}
	}
}

func (a *admin) SetLinkRules(ctx context.Context, req *adminv1.SetLinkRulesRequest) (*adminv1.SetLinkRulesResponse, error) {
	rules := map[raft.NodeID]transport.LinkRule{}
	for _, r := range req.Rules {
		if r.Peer == 0 || r.Peer == uint64(a.n.cfg.ID) {
			return nil, status.Errorf(codes.InvalidArgument, "bad peer %d", r.Peer)
		}
		for _, pct := range []float64{r.DropPercent, r.DuplicatePercent, r.ReorderPercent} {
			if pct < 0 || pct > 100 {
				return nil, status.Errorf(codes.InvalidArgument, "percentage %v out of range", pct)
			}
		}
		rules[raft.NodeID(r.Peer)] = linkRuleFromProto(r)
	}
	a.n.trans.SetRules(rules)
	a.n.log.Info("link rules set", "rules", fmt.Sprint(rules))
	a.n.evs.Emit(events.Event{Type: events.SettingChange, Detail: describeRules(rules)})
	return &adminv1.SetLinkRulesResponse{}, nil
}

func describeRules(rules map[raft.NodeID]transport.LinkRule) string {
	if len(rules) == 0 {
		return "links healed"
	}
	s := "link rules:"
	for _, id := range slices.Sorted(maps.Keys(rules)) {
		s += fmt.Sprintf(" %v=%+v", id, rules[id])
	}
	return s
}

func (a *admin) SetConfig(ctx context.Context, req *adminv1.SetConfigRequest) (*adminv1.SetConfigResponse, error) {
	if req.TimeDilation != nil && (*req.TimeDilation < 1 || *req.TimeDilation > MaxTimeDilation) {
		return nil, status.Errorf(codes.InvalidArgument, "time dilation must be 1 to %d", MaxTimeDilation)
	}
	respc := make(chan *adminv1.SetConfigResponse, 1)
	n := a.n
	err := n.exec(ctx, func() {
		var changed []string
		if req.TimeDilation != nil && int(*req.TimeDilation) != n.dilation {
			n.dilation = int(*req.TimeDilation)
			n.ticker.Reset(n.tick())
			changed = append(changed, fmt.Sprintf("time dilation %dx", n.dilation))
		}
		st := n.core.Status()
		if req.PreVote != nil && *req.PreVote != st.PreVote {
			n.core.SetPreVote(*req.PreVote)
			changed = append(changed, fmt.Sprintf("prevote %v", *req.PreVote))
		}
		if req.CheckQuorum != nil && *req.CheckQuorum != st.CheckQuorum {
			n.core.SetCheckQuorum(*req.CheckQuorum)
			changed = append(changed, fmt.Sprintf("checkquorum %v", *req.CheckQuorum))
		}
		st = n.core.Status()
		respc <- &adminv1.SetConfigResponse{TimeDilation: uint32(n.dilation), PreVote: st.PreVote, CheckQuorum: st.CheckQuorum}
		for _, c := range changed {
			n.log.Info("setting changed", "setting", c)
			n.evs.Emit(events.Event{Type: events.SettingChange, Detail: c})
		}
	})
	if err != nil {
		return nil, a.toStatus(err)
	}
	return <-respc, nil
}

func (a *admin) TransferLeadership(ctx context.Context, req *adminv1.TransferLeadershipRequest) (*adminv1.TransferLeadershipResponse, error) {
	ctx, cancel := a.withDeadline(ctx)
	defer cancel()
	n, target := a.n, raft.NodeID(req.Target)
	type started struct {
		err  error
		term uint64
	}
	ch := make(chan started, 1)
	if err := n.exec(ctx, func() { ch <- started{n.core.TransferLeadership(target), n.core.CurrentTerm()} }); err != nil {
		return nil, a.toStatus(err)
	}
	st := <-ch
	terr, term := st.err, st.term
	switch {
	case errors.Is(terr, raft.ErrNotLeader):
		return nil, a.notLeader()
	case terr != nil:
		return nil, status.Error(codes.InvalidArgument, terr.Error())
	}
	// Wait until the target leads, as far as this node can tell.
	for {
		s, err := n.Status()
		if err != nil {
			return nil, a.toStatus(err)
		}
		switch {
		case s.Lead == target && s.Term > term:
			return &adminv1.TransferLeadershipResponse{Leader: uint64(target), Term: s.Term}, nil
		case target == n.cfg.ID && s.State == raft.StateLeader:
			return &adminv1.TransferLeadershipResponse{Leader: uint64(target), Term: s.Term}, nil
		case s.State == raft.StateLeader && s.LeadTransferee == raft.None && s.Term == term:
			return nil, status.Errorf(codes.Aborted, "transfer to %v abandoned: it did not take over within an election timeout", target)
		case s.Term > term && s.Lead != raft.None && s.Lead != target:
			// The target's election did not settle it: another server
			// leads now. Without this the call would wait for ever.
			return nil, status.Errorf(codes.Aborted, "transfer to %v abandoned: %v leads in term %d", target, s.Lead, s.Term)
		}
		if err := a.sleep(ctx); err != nil {
			return nil, a.toStatus(err)
		}
	}
}

// sleep waits one tick.
func (a *admin) sleep(ctx context.Context) error {
	select {
	case <-time.After(a.n.tick()):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-a.n.done:
		return kv.ErrStopped
	}
}

// proposeConf proposes a membership change and waits until it is applied,
// retrying while another change is in progress.
func (a *admin) proposeConf(ctx context.Context, cc raft.ConfChange) error {
	for {
		p := &proposal{cc: &cc, done: make(chan writeResult, 1)}
		_, _, err := a.n.write(ctx, p)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, raft.ErrConfChangePending), errors.Is(err, kv.ErrBusy):
			if err := a.sleep(ctx); err != nil {
				return err
			}
		default:
			return err
		}
	}
}

func (a *admin) confResponse() (voters, learners []uint64) {
	if s, err := a.n.Status(); err == nil {
		for _, v := range s.Conf.Voters {
			voters = append(voters, uint64(v))
		}
		for _, l := range s.Conf.Learners {
			learners = append(learners, uint64(l))
		}
	}
	return voters, learners
}

func (a *admin) AddNode(ctx context.Context, req *adminv1.AddNodeRequest) (*adminv1.AddNodeResponse, error) {
	ctx, cancel := a.withDeadline(ctx)
	defer cancel()
	n, id := a.n, raft.NodeID(req.Id)
	if id == raft.None || req.Addr == "" {
		return nil, status.Error(codes.InvalidArgument, "need an ID and an address")
	}
	s, err := n.Status()
	if err != nil {
		return nil, a.toStatus(err)
	}
	if s.State != raft.StateLeader {
		return nil, a.notLeader()
	}
	isVoter, isLearner := slices.Contains(s.Conf.Voters, id), slices.Contains(s.Conf.Learners, id)
	if !isVoter && !isLearner {
		// Reach it first, so the leader can replicate as soon as the
		// change is in its log.
		if err := n.exec(ctx, func() { n.addPeer(id, req.Addr) }); err != nil {
			return nil, a.toStatus(err)
		}
		if err := a.proposeConf(ctx, raft.ConfChange{Type: raft.ConfAddLearner, NodeID: id, Context: []byte(req.Addr)}); err != nil {
			return nil, a.toStatus(err)
		}
		n.log.Info("added learner", "peer", id.String(), "addr", req.Addr)
	}
	if !isVoter && !req.LearnerOnly {
		if err := a.waitCaughtUp(ctx, id); err != nil {
			return nil, a.toStatus(err)
		}
		if err := a.proposeConf(ctx, raft.ConfChange{Type: raft.ConfAddVoter, NodeID: id}); err != nil {
			return nil, a.toStatus(err)
		}
		n.log.Info("promoted learner to voter", "peer", id.String())
	}
	voters, learners := a.confResponse()
	return &adminv1.AddNodeResponse{Voters: voters, Learners: learners}, nil
}

// waitCaughtUp waits until a learner holds everything that was committed
// when the wait began, so that promoting it does not stall commits.
func (a *admin) waitCaughtUp(ctx context.Context, id raft.NodeID) error {
	s, err := a.n.Status()
	if err != nil {
		return err
	}
	target := s.Commit
	for {
		s, err := a.n.Status()
		if err != nil {
			return err
		}
		if s.State != raft.StateLeader {
			return kv.ErrNotLeader
		}
		for _, p := range s.Progress {
			if p.ID == id && p.Match >= target {
				return nil
			}
		}
		if err := a.sleep(ctx); err != nil {
			return fmt.Errorf("%v did not catch up to index %d: %w", id, target, err)
		}
	}
}

func (a *admin) RemoveNode(ctx context.Context, req *adminv1.RemoveNodeRequest) (*adminv1.RemoveNodeResponse, error) {
	ctx, cancel := a.withDeadline(ctx)
	defer cancel()
	id := raft.NodeID(req.Id)
	if err := a.proposeConf(ctx, raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: id}); err != nil {
		return nil, a.toStatus(err)
	}
	a.n.log.Info("removed member", "peer", id.String())
	voters, learners := a.confResponse()
	return &adminv1.RemoveNodeResponse{Voters: voters, Learners: learners}, nil
}

func (a *admin) Crash(ctx context.Context, _ *adminv1.CrashRequest) (*adminv1.CrashResponse, error) {
	// Answer first; the crash follows right after.
	go func() {
		time.Sleep(20 * time.Millisecond)
		a.n.crash()
	}()
	return &adminv1.CrashResponse{}, nil
}

// --- conversions ---

func (a *admin) ListKeys(ctx context.Context, req *adminv1.ListKeysRequest) (*adminv1.ListKeysResponse, error) {
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = 100
	}
	kvs, more, applied, total, err := a.n.ListKeys(ctx, req.GetPrefix(), min(limit, 10000))
	if err != nil {
		return nil, a.toStatus(err)
	}
	resp := &adminv1.ListKeysResponse{Truncated: more, Applied: applied, Keys: uint64(total)}
	for _, e := range kvs {
		resp.Entries = append(resp.Entries, &adminv1.KeyValue{Key: e.Key, Value: e.Value})
	}
	return resp, nil
}

func roleToProto(s raft.StateType) adminv1.Role {
	switch s {
	case raft.StateFollower:
		return adminv1.Role_ROLE_FOLLOWER
	case raft.StateCandidate:
		return adminv1.Role_ROLE_CANDIDATE
	case raft.StateLeader:
		return adminv1.Role_ROLE_LEADER
	case raft.StatePreCandidate:
		return adminv1.Role_ROLE_PRE_CANDIDATE
	}
	return adminv1.Role_ROLE_UNSPECIFIED
}

func progressToProto(s raft.ProgressState) adminv1.ProgressState {
	switch s {
	case raft.ProgressProbe:
		return adminv1.ProgressState_PROGRESS_STATE_PROBE
	case raft.ProgressReplicate:
		return adminv1.ProgressState_PROGRESS_STATE_REPLICATE
	case raft.ProgressSnapshot:
		return adminv1.ProgressState_PROGRESS_STATE_SNAPSHOT
	}
	return adminv1.ProgressState_PROGRESS_STATE_UNSPECIFIED
}

func ids(in []raft.NodeID) []uint64 {
	out := make([]uint64, len(in))
	for i, id := range in {
		out[i] = uint64(id)
	}
	return out
}

func statusToProto(s Status) *adminv1.NodeStatus {
	ps := &adminv1.NodeStatus{
		Id: uint64(s.ID), Addr: s.Addr, Role: roleToProto(s.State),
		Term: s.Term, Vote: uint64(s.Vote), Leader: uint64(s.Lead),
		Commit: s.Commit, Applied: s.Applied,
		FirstIndex: s.FirstIndex, LastIndex: s.LastIndex, LastTerm: s.LastTerm, SnapshotIndex: s.SnapshotIndex,
		Voters: ids(s.Conf.Voters), Learners: ids(s.Conf.Learners),
		PreVote: s.PreVote, CheckQuorum: s.CheckQuorum, LeadTransferee: uint64(s.LeadTransferee),
		TimeDilation:     uint32(s.TimeDilation),
		ElectionElapsed:  uint32(max(s.ElectionElapsed, 0)),
		ElectionTimeout:  uint32(max(s.RandomizedElectionTimeout, 0)),
		HeartbeatElapsed: uint32(max(s.HeartbeatElapsed, 0)),
		Keys:             uint64(s.Keys), SnapshotsTaken: uint64(s.SnapshotsTaken), SnapshotsInstalled: uint64(s.SnapshotsInstalled),
		EventsDropped: s.EventsDropped, MessagesDropped: s.MessagesDropped,
		Members:    map[uint64]string{},
		TickMicros: uint32(s.TickInterval.Microseconds()),
	}
	for _, p := range s.Progress {
		ps.Progress = append(ps.Progress, &adminv1.PeerProgress{
			Id: uint64(p.ID), Match: p.Match, Next: p.Next, State: progressToProto(p.State),
			Inflight: uint32(p.Inflight), Learner: p.Learner, RecentActive: p.RecentActive,
			PendingSnapshot: p.PendingSnapshot, SnapshotSent: p.SnapshotSent,
		})
	}
	for _, e := range s.LogTail {
		le := &adminv1.LogEntry{Index: e.Index, Term: e.Term, Conf: e.Type == raft.EntryConfChange}
		if le.Conf {
			le.Summary = describeConf(e.Data)
		} else {
			le.Summary = kv.DescribeCommand(e.Data)
		}
		ps.LogTail = append(ps.LogTail, le)
	}
	for id, addr := range s.Members {
		ps.Members[uint64(id)] = addr
	}
	for _, id := range slices.Sorted(maps.Keys(s.LinkRules)) {
		ps.LinkRules = append(ps.LinkRules, linkRuleToProto(id, s.LinkRules[id]))
	}
	return ps
}

func describeConf(data []byte) string {
	cc, err := raft.UnmarshalConfChange(data)
	if err != nil {
		return "malformed configuration change"
	}
	if cc.Type == raft.ConfBootstrap {
		return fmt.Sprintf("bootstrap %v", cc.Voters)
	}
	return fmt.Sprintf("%v %v", cc.Type, cc.NodeID)
}

func linkRuleFromProto(r *adminv1.LinkRule) transport.LinkRule {
	return transport.LinkRule{
		Block: r.Block, BlockIn: r.BlockIn,
		DropRate: r.DropPercent / 100, DupRate: r.DuplicatePercent / 100, ReorderRate: r.ReorderPercent / 100,
		Delay: time.Duration(r.DelayMs) * time.Millisecond, Jitter: time.Duration(r.JitterMs) * time.Millisecond,
	}
}

func linkRuleToProto(id raft.NodeID, r transport.LinkRule) *adminv1.LinkRule {
	return &adminv1.LinkRule{
		Peer: uint64(id), Block: r.Block, BlockIn: r.BlockIn,
		DropPercent: r.DropRate * 100, DuplicatePercent: r.DupRate * 100, ReorderPercent: r.ReorderRate * 100,
		DelayMs: uint32(r.Delay.Milliseconds()), JitterMs: uint32(r.Jitter.Milliseconds()),
	}
}

func eventToProto(ev events.Event) *adminv1.Event {
	pe := &adminv1.Event{
		Seq: ev.Seq, UnixNanos: ev.Time.UnixNano(), Node: uint64(ev.Node), Type: adminv1.EventType(ev.Type),
		Term: ev.Term, Leader: uint64(ev.Lead), From: uint64(ev.From), To: uint64(ev.To), Peer: uint64(ev.Peer),
		Index: ev.Index, LogTerm: ev.LogTerm, Commit: ev.Commit, Offset: ev.Offset,
		Count: uint32(max(ev.Count, 0)), Reject: ev.Reject, PreVote: ev.PreVote, Detail: ev.Detail,
	}
	if ev.Type == events.StateChange {
		pe.Role = roleToProto(ev.State)
	}
	return pe
}
