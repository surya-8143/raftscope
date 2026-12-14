package gateway

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
)

const (
	statusEvery   = 200 * time.Millisecond
	statusTimeout = 500 * time.Millisecond
	// logTail is how many log entries each status carries, for the log
	// strips in the dashboard.
	logTail = 48
)

// watcher follows one node: it polls its status and keeps an event stream
// open, reconnecting whenever the node restarts.
type watcher struct {
	id     raft.NodeID
	addr   string
	conn   *grpc.ClientConn
	admin  adminv1.AdminServiceClient
	cancel context.CancelFunc
	done   sync.WaitGroup

	mu        sync.Mutex
	status    *adminv1.NodeStatus
	statusAt  time.Time
	reachable bool
}

func newWatcher(id raft.NodeID, addr string) (*watcher, error) {
	conn, err := grpc.NewClient(addr, kv.DialOptions()...)
	if err != nil {
		return nil, err
	}
	return &watcher{id: id, addr: addr, conn: conn, admin: adminv1.NewAdminServiceClient(conn)}, nil
}

// start runs the watcher until stop. onEvents receives each batch of
// events; onUp is called when the node answers after not answering (or
// for the first time), and onDown when it stops answering.
func (w *watcher) start(onEvents func([]Event), onUp, onDown func(raft.NodeID)) {
	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel
	w.done.Go(func() { w.pollStatus(ctx, onUp, onDown) })
	w.done.Go(func() { w.streamEvents(ctx, onEvents) })
}

func (w *watcher) stop() {
	if w.cancel != nil {
		w.cancel()
	}
	w.done.Wait()
	w.conn.Close()
}

func (w *watcher) pollStatus(ctx context.Context, onUp, onDown func(raft.NodeID)) {
	t := time.NewTicker(statusEvery)
	defer t.Stop()
	for {
		sctx, cancel := context.WithTimeout(ctx, statusTimeout)
		resp, err := w.admin.GetStatus(sctx, &adminv1.GetStatusRequest{LogTail: logTail})
		cancel()
		if ctx.Err() != nil {
			return
		}
		w.mu.Lock()
		was := w.reachable
		w.reachable = err == nil
		if err == nil {
			w.status, w.statusAt = resp.GetStatus(), time.Now()
		}
		w.mu.Unlock()
		switch {
		case err == nil && !was:
			onUp(w.id)
		case err != nil && was:
			onDown(w.id)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (w *watcher) streamEvents(ctx context.Context, onEvents func([]Event)) {
	for ctx.Err() == nil {
		stream, err := w.admin.StreamEvents(ctx, &adminv1.StreamEventsRequest{})
		if err == nil {
			for {
				resp, err := stream.Recv()
				if err != nil {
					break
				}
				evs := make([]Event, 0, len(resp.GetEvents()))
				for _, e := range resp.GetEvents() {
					evs = append(evs, eventFromProto(e))
				}
				onEvents(evs)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// view returns the node's last status and whether it answered last time.
func (w *watcher) view() (*adminv1.NodeStatus, time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.status, w.statusAt, w.reachable
}

// lost reports whether err says the node is gone (its process died before
// the polling noticed). It then counts as down, so that the gateway's rules
// and settings go to it again once it answers: callers can ignore err.
func (w *watcher) lost(err error) bool {
	if status.Code(err) != codes.Unavailable {
		return false
	}
	w.mu.Lock()
	w.reachable = false
	w.mu.Unlock()
	return true
}

// refresh fetches the status now, instead of waiting for the next poll.
func (w *watcher) refresh(ctx context.Context) (*adminv1.NodeStatus, error) {
	sctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	resp, err := w.admin.GetStatus(sctx, &adminv1.GetStatusRequest{LogTail: logTail})
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	w.status, w.statusAt = resp.GetStatus(), time.Now()
	w.mu.Unlock()
	return resp.GetStatus(), nil
}
