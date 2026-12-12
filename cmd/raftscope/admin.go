package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/supervisor"
)

// admins keeps one Admin client per node address.
type admins struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func (a *admins) client(addr string) (adminv1.AdminServiceClient, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.conns == nil {
		a.conns = map[string]*grpc.ClientConn{}
	}
	conn := a.conns[addr]
	if conn == nil {
		var err error
		if conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials())); err != nil {
			return nil, err
		}
		a.conns[addr] = conn
	}
	return adminv1.NewAdminServiceClient(conn), nil
}

func (a *admins) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range a.conns {
		c.Close()
	}
}

// statuses asks every running node for its status.
func (a *admins) statuses(sup *supervisor.Supervisor) map[raft.NodeID]*adminv1.NodeStatus {
	out := map[raft.NodeID]*adminv1.NodeStatus{}
	peers := sup.Peers()
	for _, id := range sup.IDs() {
		if sup.PID(id) == 0 {
			continue
		}
		cl, err := a.client(peers[id])
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		resp, err := cl.GetStatus(ctx, &adminv1.GetStatusRequest{LogTail: 1})
		cancel()
		if err == nil {
			out[id] = resp.Status
		}
	}
	return out
}

// leader returns the running node that leads the highest term.
func (a *admins) leader(sup *supervisor.Supervisor) (raft.NodeID, adminv1.AdminServiceClient, error) {
	var lead raft.NodeID
	var term uint64
	for id, s := range a.statuses(sup) {
		if s.Role == adminv1.Role_ROLE_LEADER && s.Term >= term {
			lead, term = id, s.Term
		}
	}
	if lead == raft.None {
		return raft.None, nil, errors.New("no leader right now; try again in a moment")
	}
	cl, err := a.client(sup.Peers()[lead])
	return lead, cl, err
}

// eachRunning calls f with the Admin client of every running node.
func (a *admins) eachRunning(sup *supervisor.Supervisor, f func(raft.NodeID, adminv1.AdminServiceClient) error) {
	peers := sup.Peers()
	for _, id := range sup.IDs() {
		if sup.PID(id) == 0 {
			continue
		}
		cl, err := a.client(peers[id])
		if err == nil {
			err = f(id, cl)
		}
		if err != nil {
			sup.Printf("%v: %v", id, err)
		}
	}
}

func parseID(s string) (raft.NodeID, error) {
	n, err := strconv.ParseUint(strings.TrimPrefix(strings.ToLower(s), "n"), 10, 64)
	if err != nil || n == 0 {
		return raft.None, fmt.Errorf("bad node ID %q", s)
	}
	return raft.NodeID(n), nil
}

func parseOnOff(s string) (bool, error) {
	switch strings.ToLower(s) {
	case "on", "true", "1":
		return true, nil
	case "off", "false", "0":
		return false, nil
	}
	return false, fmt.Errorf("expected on or off, got %q", s)
}

func opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 30*time.Second)
}

// adminCommand runs one of the cluster's console commands that go through
// the Admin service. It reports whether cmd was one of them.
func adminCommand(sup *supervisor.Supervisor, a *admins, fields []string) bool {
	cmd, args := strings.ToLower(fields[0]), fields[1:]
	usage := func(u string) { sup.Printf("usage: %s", u) }
	switch cmd {
	case "add":
		id, addr := sup.AddNode()
		if err := sup.Start(id); err != nil {
			sup.Printf("start %v: %v", id, err)
			return true
		}
		lead, cl, err := a.leader(sup)
		if err != nil {
			sup.Printf("%v (start was fine; add it later with: add)", err)
			return true
		}
		ctx, cancel := opCtx()
		defer cancel()
		sup.Printf("adding %v at %s through leader %v: learner first, voter once caught up", id, addr, lead)
		resp, err := cl.AddNode(ctx, &adminv1.AddNodeRequest{Id: uint64(id), Addr: addr})
		if err != nil {
			sup.Printf("add %v: %v", id, err)
			return true
		}
		sup.Printf("voters %v, learners %v", resp.Voters, resp.Learners)
	case "remove", "transfer":
		if len(args) != 1 {
			usage(cmd + " <id>")
			return true
		}
		id, err := parseID(args[0])
		if err != nil {
			sup.Printf("%v", err)
			return true
		}
		lead, cl, err := a.leader(sup)
		if err != nil {
			sup.Printf("%v", err)
			return true
		}
		ctx, cancel := opCtx()
		defer cancel()
		if cmd == "transfer" {
			resp, err := cl.TransferLeadership(ctx, &adminv1.TransferLeadershipRequest{Target: uint64(id)})
			if err != nil {
				sup.Printf("transfer %v -> %v: %v", lead, id, err)
				return true
			}
			sup.Printf("%v leads term %d", raft.NodeID(resp.Leader), resp.Term)
			return true
		}
		resp, err := cl.RemoveNode(ctx, &adminv1.RemoveNodeRequest{Id: uint64(id)})
		if err != nil {
			sup.Printf("remove %v: %v", id, err)
			return true
		}
		sup.Printf("voters %v, learners %v; stopping %v", resp.Voters, resp.Learners, id)
		if sup.PID(id) != 0 {
			sup.Kill(id)
		}
	case "prevote", "checkquorum", "slow":
		if len(args) != 1 {
			usage(cmd + map[string]string{"prevote": " on|off", "checkquorum": " on|off", "slow": " <1-100>"}[cmd])
			return true
		}
		var req adminv1.SetConfigRequest
		switch cmd {
		case "slow":
			x, err := strconv.ParseUint(strings.TrimSuffix(args[0], "x"), 10, 32)
			if err != nil {
				sup.Printf("bad factor %q", args[0])
				return true
			}
			d := uint32(x)
			req.TimeDilation = &d
		default:
			on, err := parseOnOff(args[0])
			if err != nil {
				sup.Printf("%v", err)
				return true
			}
			if cmd == "prevote" {
				req.PreVote = &on
			} else {
				req.CheckQuorum = &on
			}
		}
		a.eachRunning(sup, func(_ raft.NodeID, cl adminv1.AdminServiceClient) error {
			ctx, cancel := opCtx()
			defer cancel()
			_, err := cl.SetConfig(ctx, &req)
			return err
		})
		sup.Printf("%s %s on every running node", cmd, args[0])
	case "isolate":
		if len(args) != 1 {
			usage("isolate <id>")
			return true
		}
		id, err := parseID(args[0])
		if err != nil {
			sup.Printf("%v", err)
			return true
		}
		var rules []*adminv1.LinkRule
		for _, peer := range sup.IDs() {
			if peer != id {
				rules = append(rules, &adminv1.LinkRule{Peer: uint64(peer), Block: true, BlockIn: true})
			}
		}
		cl, err := a.client(sup.Peers()[id])
		if err == nil {
			ctx, cancel := opCtx()
			_, err = cl.SetLinkRules(ctx, &adminv1.SetLinkRulesRequest{Rules: rules})
			cancel()
		}
		if err != nil {
			sup.Printf("isolate %v: %v", id, err)
			return true
		}
		sup.Printf("%v is cut off from every other node (heal to undo)", id)
	case "heal":
		a.eachRunning(sup, func(_ raft.NodeID, cl adminv1.AdminServiceClient) error {
			ctx, cancel := opCtx()
			defer cancel()
			_, err := cl.SetLinkRules(ctx, &adminv1.SetLinkRulesRequest{})
			return err
		})
		sup.Printf("all links healed")
	default:
		return false
	}
	return true
}
