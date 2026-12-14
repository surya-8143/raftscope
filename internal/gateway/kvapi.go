package gateway

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/status"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/raft"
)

const (
	// kvTimeout bounds a request through the cluster client, which follows
	// the leader and retries.
	kvTimeout = 5 * time.Second
	// pinnedTimeout is the default bound of a request sent to one node
	// only, with no retries and no redirects.
	pinnedTimeout = 2 * time.Second
)

// KVResult is the answer to a KV request.
type KVResult struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Found bool   `json:"found"`
	// Value is the value read (get), or the value before (cas).
	Value   *string `json:"value,omitempty"`
	Deleted bool    `json:"deleted,omitempty"`
	Swapped bool    `json:"swapped,omitempty"`
	// Node served the request, at this term and log index.
	Node  uint64 `json:"node"`
	Term  uint64 `json:"term"`
	Index uint64 `json:"index"`
	// Consistency of a read: linearizable or stale.
	Consistency string  `json:"consistency,omitempty"`
	LatencyMs   float64 `json:"latency_ms"`
	// Pinned: the request went to one node only (?node=), with no retry.
	Pinned bool `json:"pinned,omitempty"`
}

// kvClient returns the cluster client, made again when the membership
// changes.
func (g *Gateway) kvClient() (*kv.Client, error) {
	ids := g.procs.IDs()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.kvc != nil && slices.Equal(ids, g.kvIDs) {
		return g.kvc, nil
	}
	var eps []string
	for _, id := range ids {
		eps = append(eps, g.procs.Addr(id))
	}
	c, err := kv.NewClient(eps, kv.ClientOptions{AttemptTimeout: time.Second})
	if err != nil {
		return nil, err
	}
	if g.kvc != nil {
		g.kvc.Close()
	}
	g.kvc, g.kvIDs = c, ids
	return c, nil
}

// kvTarget is where a request goes: the cluster (pinned false) or one node.
type kvTarget struct {
	pinned  bool
	node    raft.NodeID
	client  kvv1.KVServiceClient
	timeout time.Duration
}

func (g *Gateway) target(r *http.Request) (kvTarget, error) {
	t := kvTarget{timeout: kvTimeout}
	if ms := r.URL.Query().Get("timeout_ms"); ms != "" {
		n, err := strconv.Atoi(ms)
		if err != nil || n <= 0 || n > 60000 {
			return t, fmt.Errorf("%w: timeout_ms must be 1 to 60000", errBadRequest)
		}
		t.timeout = time.Duration(n) * time.Millisecond
	} else if r.URL.Query().Get("node") != "" {
		t.timeout = pinnedTimeout
	}
	if s := r.URL.Query().Get("node"); s != "" {
		id, err := g.parseNode(s)
		if err != nil {
			return t, err
		}
		w := g.watcher(id)
		if w == nil {
			return t, fmt.Errorf("%w: %v", errUnknownNode, id)
		}
		t.pinned, t.node, t.client = true, id, kvv1.NewKVServiceClient(w.conn)
	}
	return t, nil
}

// session is a fresh one-write session for a pinned write (exactly-once
// needs retries, which a pinned write never makes).
func session() *kvv1.Session {
	for {
		if id := rand.Uint64(); id != 0 {
			return &kvv1.Session{ClientId: id, Seq: 1}
		}
	}
}

func fromHeader(res *KVResult, h *kvv1.ResponseHeader) {
	res.Node, res.Term, res.Index = h.GetNodeId(), h.GetTerm(), h.GetIndex()
}

func str(b []byte) *string {
	s := string(b)
	return &s
}

// kvDone reports a KV request and writes its answer.
func (g *Gateway) kvDone(w http.ResponseWriter, res *KVResult, start time.Time, err error, describe func() string) {
	res.LatencyMs = float64(time.Since(start).Microseconds()) / 1000
	where := "through the leader"
	if res.Pinned {
		where = fmt.Sprintf("on %v only", raft.NodeID(res.Node))
	}
	a := &Action{Kind: "kv", Source: "api", OK: err == nil, LatencyMs: res.LatencyMs}
	if err != nil {
		a.Detail = fmt.Sprintf("%s %s %s failed", res.Op, res.Key, where)
		a.Error = errText(err)
		a.Node = res.Node
		g.hub.broadcast(Message{Type: MsgAction, Action: a})
		fail(w, err)
		return
	}
	a.Node = res.Node
	a.Detail = fmt.Sprintf("%s → served by %v at index %d (term %d)", describe(), raft.NodeID(res.Node), res.Index, res.Term)
	g.hub.broadcast(Message{Type: MsgAction, Action: a})
	writeJSON(w, http.StatusOK, res)
}

func errText(err error) string {
	if st, ok := status.FromError(err); ok {
		return st.Message()
	}
	return err.Error()
}

func showValue(found bool, v *string) string {
	if !found || v == nil {
		return "(none)"
	}
	return strconv.Quote(*v)
}

func (g *Gateway) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	t, err := g.target(r)
	if err != nil {
		fail(w, err)
		return
	}
	cons := r.URL.Query().Get("consistency")
	if cons == "" {
		cons = "linearizable"
	}
	if cons != "linearizable" && cons != "stale" {
		fail(w, fmt.Errorf("%w: consistency must be linearizable or stale", errBadRequest))
		return
	}
	res := &KVResult{Op: "get", Key: key, Consistency: cons, Pinned: t.pinned, Node: uint64(t.node)}
	ctx, cancel := context.WithTimeout(r.Context(), t.timeout)
	defer cancel()
	start := time.Now()
	var resp *kvv1.GetResponse
	switch {
	case t.pinned:
		c := kvv1.Consistency_CONSISTENCY_LINEARIZABLE
		if cons == "stale" {
			c = kvv1.Consistency_CONSISTENCY_STALE
		}
		resp, err = t.client.Get(ctx, &kvv1.GetRequest{Key: key, Consistency: c})
	case cons == "stale":
		// A stale read without a node goes to the leader's local state.
		var cl *kv.Client
		if cl, err = g.kvClient(); err == nil {
			lead := g.view().Leader
			if lead == 0 {
				err = errNoLeader
			} else {
				resp, err = cl.GetStale(ctx, g.procs.Addr(raft.NodeID(lead)), key)
			}
		}
	default:
		var cl *kv.Client
		if cl, err = g.kvClient(); err == nil {
			resp, err = cl.Get(ctx, key)
		}
	}
	if err == nil {
		fromHeader(res, resp.GetHeader())
		res.Found = resp.GetFound()
		if res.Found {
			res.Value = str(resp.GetValue())
		}
	}
	g.kvDone(w, res, start, err, func() string {
		return fmt.Sprintf("%s get %s = %s", cons, key, showValue(res.Found, res.Value))
	})
}

func (g *Gateway) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	t, err := g.target(r)
	if err != nil {
		fail(w, err)
		return
	}
	value, err := readBody(r)
	if err != nil {
		fail(w, err)
		return
	}
	res := &KVResult{Op: "put", Key: key, Pinned: t.pinned, Node: uint64(t.node)}
	ctx, cancel := context.WithTimeout(r.Context(), t.timeout)
	defer cancel()
	start := time.Now()
	var resp *kvv1.PutResponse
	if t.pinned {
		resp, err = t.client.Put(ctx, &kvv1.PutRequest{Session: session(), Key: key, Value: value})
	} else {
		var cl *kv.Client
		if cl, err = g.kvClient(); err == nil {
			resp, err = cl.Put(ctx, key, value)
		}
	}
	if err == nil {
		fromHeader(res, resp.GetHeader())
	}
	g.kvDone(w, res, start, err, func() string { return fmt.Sprintf("put %s = %q", key, value) })
}

func (g *Gateway) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	t, err := g.target(r)
	if err != nil {
		fail(w, err)
		return
	}
	res := &KVResult{Op: "delete", Key: key, Pinned: t.pinned, Node: uint64(t.node)}
	ctx, cancel := context.WithTimeout(r.Context(), t.timeout)
	defer cancel()
	start := time.Now()
	var resp *kvv1.DeleteResponse
	if t.pinned {
		resp, err = t.client.Delete(ctx, &kvv1.DeleteRequest{Session: session(), Key: key})
	} else {
		var cl *kv.Client
		if cl, err = g.kvClient(); err == nil {
			resp, err = cl.Delete(ctx, key)
		}
	}
	if err == nil {
		fromHeader(res, resp.GetHeader())
		res.Deleted = resp.GetDeleted()
		res.Found = res.Deleted
	}
	g.kvDone(w, res, start, err, func() string { return fmt.Sprintf("delete %s (existed: %v)", key, res.Deleted) })
}

// casRequest is the body of POST /api/kv/{key}.
type casRequest struct {
	Op           string  `json:"op"`
	Expected     *string `json:"expected"`
	ExpectAbsent bool    `json:"expect_absent"`
	Value        string  `json:"value"`
}

func (g *Gateway) handleCAS(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	var req casRequest
	if err := readJSON(r, &req); err != nil {
		fail(w, err)
		return
	}
	if req.Op != "cas" {
		fail(w, fmt.Errorf(`%w: the body must be {"op":"cas", ...}`, errBadRequest))
		return
	}
	if req.ExpectAbsent == (req.Expected != nil) {
		fail(w, fmt.Errorf("%w: give either expected or expect_absent", errBadRequest))
		return
	}
	t, err := g.target(r)
	if err != nil {
		fail(w, err)
		return
	}
	res := &KVResult{Op: "cas", Key: key, Pinned: t.pinned, Node: uint64(t.node)}
	ctx, cancel := context.WithTimeout(r.Context(), t.timeout)
	defer cancel()
	start := time.Now()
	var expected []byte
	if req.Expected != nil {
		expected = []byte(*req.Expected)
	}
	var resp *kvv1.CompareAndSwapResponse
	if t.pinned {
		resp, err = t.client.CompareAndSwap(ctx, &kvv1.CompareAndSwapRequest{
			Session: session(), Key: key, Expected: expected, ExpectAbsent: req.ExpectAbsent, Value: []byte(req.Value)})
	} else {
		var cl *kv.Client
		if cl, err = g.kvClient(); err == nil {
			resp, err = cl.CompareAndSwap(ctx, key, expected, []byte(req.Value))
		}
	}
	if err == nil {
		fromHeader(res, resp.GetHeader())
		res.Swapped, res.Found = resp.GetSwapped(), resp.GetFound()
		if res.Found {
			res.Value = str(resp.GetCurrent())
		}
	}
	g.kvDone(w, res, start, err, func() string {
		return fmt.Sprintf("cas %s → %q: swapped %v (was %s)", key, req.Value, res.Swapped, showValue(res.Found, res.Value))
	})
}

func readBody(r *http.Request) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r.Body, kv.MaxValueSize+1))
	if err != nil {
		return nil, err
	}
	if len(b) > kv.MaxValueSize {
		return nil, fmt.Errorf("%w: value longer than %d bytes", errBadRequest, kv.MaxValueSize)
	}
	return b, nil
}

// notLeaderHint is the leader a NotLeader error names, or 0.
func notLeaderHint(st *status.Status) uint64 {
	for _, d := range st.Details() {
		if nl, ok := d.(*kvv1.NotLeader); ok {
			return nl.GetLeaderId()
		}
	}
	return 0
}

// NodeKeys is one node's own copy of the keys.
type NodeKeys struct {
	Node      uint64     `json:"node"`
	Applied   uint64     `json:"applied"`
	Keys      uint64     `json:"keys"`
	Truncated bool       `json:"truncated"`
	Entries   []KeyValue `json:"entries"`
	Error     string     `json:"error,omitempty"`
}

// KeyValue is one key and its value.
type KeyValue struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// handleListKeys serves GET /api/kv: every node's (or one node's) own copy
// of the keys, which differ while some nodes are behind.
func (g *Gateway) handleListKeys(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 || n > 10000 {
			fail(w, fmt.Errorf("%w: limit must be 1 to 10000", errBadRequest))
			return
		}
		limit = n
	}
	ids := g.procs.IDs()
	if s := q.Get("node"); s != "" {
		id, err := g.parseNode(s)
		if err != nil {
			fail(w, err)
			return
		}
		ids = []raft.NodeID{id}
	}
	out := make([]NodeKeys, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			nk := NodeKeys{Node: uint64(id), Entries: []KeyValue{}}
			defer func() { out[i] = nk }()
			wt := g.watcher(id)
			if wt == nil {
				nk.Error = "unknown node"
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			resp, err := wt.admin.ListKeys(ctx, &adminv1.ListKeysRequest{Prefix: q.Get("prefix"), Limit: uint32(limit)})
			if err != nil {
				nk.Error = errText(err)
				return
			}
			nk.Applied, nk.Keys, nk.Truncated = resp.GetApplied(), resp.GetKeys(), resp.GetTruncated()
			for _, e := range resp.GetEntries() {
				nk.Entries = append(nk.Entries, KeyValue{Key: e.GetKey(), Value: string(e.GetValue())})
			}
		})
	}
	wg.Wait()
	writeJSON(w, http.StatusOK, map[string]any{"nodes": out})
}
