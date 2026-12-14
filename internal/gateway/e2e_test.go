package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/surya-8143/raftscope/internal/supervisor"
	"github.com/surya-8143/raftscope/internal/testbin"
	"github.com/surya-8143/raftscope/scenarios"
)

func TestMain(m *testing.M) {
	code := m.Run()
	testbin.Cleanup()
	os.Exit(code)
}

// env is a cluster of real node processes behind a gateway, served by an
// httptest server.
type env struct {
	t   *testing.T
	sup *supervisor.Supervisor
	g   *Gateway
	url string
	out *testbin.Output
}

func startEnv(t *testing.T, nodes int, holdScale float64) *env {
	t.Helper()
	if testing.Short() {
		t.Skip("starts real node processes")
	}
	exe := testbin.Raftscope(t)
	dir := t.TempDir()
	out := testbin.NewOutput(t, filepath.Join(dir, "nodes.log"))
	t.Cleanup(func() {
		for _, a := range out.Alarms() {
			t.Errorf("node output: %s", a)
		}
		if t.Failed() {
			t.Logf("last node output:\n%s", strings.Join(out.Tail(60), "\n"))
		}
	})
	sup, err := supervisor.New(supervisor.Options{
		Nodes:    nodes,
		BasePort: testbin.ReservePorts(t, nodes+3), // room for added nodes
		DataDir:  filepath.Join(dir, "data"),
		Exe:      exe,
		// A longer tick than the default 10 ms: under -race on a busy CI
		// machine, a pause of 150 ms would otherwise start an election in
		// the middle of a check that needs a steady leader.
		NodeArgs: []string{"--tick", "25ms", "--snapshot-every", "1000", "--log-level", "warn"},
		Out:      out,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sup.StopAll(0) })
	for _, id := range sup.IDs() {
		if err := sup.Start(id); err != nil {
			t.Fatal(err)
		}
	}
	g, err := New(Options{
		Procs:             Supervised(sup),
		RecordingsDir:     filepath.Join(dir, "recordings"),
		Scenarios:         scenarios.FS,
		ScenarioHoldScale: holdScale,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(g.Close) // first: it ends the WebSocket connections
	e := &env{t: t, sup: sup, g: g, url: srv.URL, out: out}
	e.waitFor("a leader and every node answering", 30*time.Second, func(cv *ClusterView) bool {
		return cv.Leader != 0 && allReachable(cv)
	})
	return e
}

// with is e for a subtest: its failures are the subtest's.
func (e *env) with(t *testing.T) *env {
	c := *e
	c.t = t
	return &c
}

func allReachable(cv *ClusterView) bool {
	for _, n := range cv.Nodes {
		if !n.Reachable {
			return false
		}
	}
	return true
}

// call sends a request; body is JSON-encoded unless it is a string, which
// is sent as it is.
func (e *env) call(method, path string, body any) (int, []byte) {
	e.t.Helper()
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		rd = strings.NewReader(b)
	default:
		data, err := json.Marshal(b)
		if err != nil {
			e.t.Fatal(err)
		}
		rd = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, e.url+path, rd)
	if err != nil {
		e.t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp.StatusCode, data
}

// want sends a request, checks its status code and decodes the answer
// into out (if not nil).
func (e *env) want(code int, method, path string, body, out any) {
	e.t.Helper()
	got, data := e.call(method, path, body)
	if got != code {
		e.t.Fatalf("%s %s: status %d, want %d: %s", method, path, got, code, data)
	}
	if out != nil {
		// Fields the answer leaves out must not keep an earlier value.
		reflect.ValueOf(out).Elem().SetZero()
		if err := json.Unmarshal(data, out); err != nil {
			e.t.Fatalf("%s %s: %v in %s", method, path, err, data)
		}
	}
}

func (e *env) cluster() *ClusterView {
	e.t.Helper()
	var cv ClusterView
	e.want(200, "GET", "/api/cluster", nil, &cv)
	return &cv
}

// steady waits for a view with a leader and a follower.
func (e *env) steady() *ClusterView {
	e.t.Helper()
	return e.waitFor("a leader and a follower", 10*time.Second, func(cv *ClusterView) bool {
		return cv.Leader != 0 && follower(cv) != 0
	})
}

func (e *env) waitFor(what string, timeout time.Duration, cond func(*ClusterView) bool) *ClusterView {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		cv := e.cluster()
		if cond(cv) {
			return cv
		}
		if time.Now().After(deadline) {
			data, _ := json.MarshalIndent(summary(cv), "", "  ")
			e.t.Fatalf("timed out after %v waiting for %s; cluster: %s", timeout, what, data)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// summary is a short form of a cluster view for failure messages.
func summary(cv *ClusterView) []string {
	var out []string
	for _, n := range cv.Nodes {
		s := fmt.Sprintf("n%d running=%v reachable=%v", n.ID, n.Running, n.Reachable)
		if st := n.Status; st != nil {
			s += fmt.Sprintf(" %s term %d commit %d applied %d voters %v learners %v", st.Role, st.Term, st.Commit, st.Applied, st.Voters, st.Learners)
		}
		out = append(out, s)
	}
	return append(out, fmt.Sprintf("leader n%d term %d network %+v", cv.Leader, cv.Term, cv.Network))
}

func node(cv *ClusterView, id uint64) *NodeView {
	for i := range cv.Nodes {
		if cv.Nodes[i].ID == id {
			return &cv.Nodes[i]
		}
	}
	return nil
}

// follower is the lowest-numbered running follower.
func follower(cv *ClusterView) uint64 {
	for _, n := range cv.Nodes {
		if n.Reachable && n.Status != nil && n.Status.Role == "follower" {
			return n.ID
		}
	}
	return 0
}

func caughtUp(cv *ClusterView, id uint64) bool {
	n, lead := node(cv, id), node(cv, cv.Leader)
	return n != nil && lead != nil && n.Reachable && n.Status != nil && lead.Status != nil && n.Status.Applied >= lead.Status.Commit
}

// wsClient reads the gateway's WebSocket stream.
type wsClient struct {
	t *testing.T
	c *websocket.Conn
}

func (e *env) dial(subscribe string) *wsClient {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(e.url, "http")+"/ws", nil)
	if err != nil {
		e.t.Fatal(err)
	}
	c.SetReadLimit(16 << 20)
	e.t.Cleanup(func() { c.CloseNow() })
	if err := c.Write(ctx, websocket.MessageText, []byte(subscribe)); err != nil {
		e.t.Fatal(err)
	}
	return &wsClient{t: e.t, c: c}
}

func (w *wsClient) with(t *testing.T) *wsClient { return &wsClient{t: t, c: w.c} }

func (w *wsClient) read(timeout time.Duration) Message {
	w.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, data, err := w.c.Read(ctx)
	if err != nil {
		w.t.Fatalf("websocket read: %v", err)
	}
	var m Message
	if err := json.Unmarshal(data, &m); err != nil {
		w.t.Fatalf("websocket message %s: %v", data, err)
	}
	return m
}

// until reads messages until one satisfies f.
func (w *wsClient) until(what string, timeout time.Duration, f func(Message) bool) Message {
	w.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		left := time.Until(deadline)
		if left <= 0 {
			w.t.Fatalf("no %s within %v", what, timeout)
		}
		if m := w.read(left); f(m) {
			return m
		}
	}
}

func TestGatewayAPI(t *testing.T) {
	t.Parallel()
	e := startEnv(t, 3, 1)

	t.Run("cluster", func(t *testing.T) {
		e := e.with(t)
		cv := e.cluster()
		if !cv.Managed || len(cv.Nodes) != 3 || cv.Leader == 0 || cv.Term == 0 {
			t.Fatalf("cluster %+v", summary(cv))
		}
		for _, n := range cv.Nodes {
			if !n.Running || n.PID == 0 || n.Addr == "" || n.Status == nil || len(n.Status.Voters) != 3 {
				t.Fatalf("node %+v", n)
			}
		}
		if cv.Config != (Config{TimeDilation: 1, PreVote: true, CheckQuorum: true}) {
			t.Fatalf("config %+v", cv.Config)
		}
	})

	t.Run("websocket", func(t *testing.T) {
		e := e.with(t)
		ws := e.dial(`{"type":"subscribe"}`)
		hello := ws.read(5 * time.Second)
		if hello.Type != MsgHello || hello.Version != FormatVersion || hello.Cluster == nil || len(hello.Cluster.Nodes) != 3 ||
			hello.Scenario == nil || hello.Recording == "" {
			t.Fatalf("hello %+v", hello)
		}
		e.want(200, "PUT", "/api/kv/ws-key", "v", nil)
		ws.until("kv action", 5*time.Second, func(m Message) bool {
			return m.Type == MsgAction && m.Action.Kind == "kv" && m.Action.OK && strings.Contains(m.Action.Detail, "ws-key")
		})
		ws.until("status snapshot", 5*time.Second, func(m Message) bool { return m.Type == MsgStatus && m.Cluster != nil })
		ev := ws.until("events", 5*time.Second, func(m Message) bool { return m.Type == MsgEvents && len(m.Events) > 0 })
		if ev.Events[0].Type == "" || ev.Events[0].Node == 0 {
			t.Fatalf("event %+v", ev.Events[0])
		}

		// Garbage gets an error; the stream goes on.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ws.c.Write(ctx, websocket.MessageText, []byte(`{"type":"dance"}`))
		ws.until("error", 5*time.Second, func(m Message) bool { return m.Type == MsgError && strings.Contains(m.Error, "dance") })

		// A subscribe with a speed sets the time dilation.
		ws2 := e.dial(`{"type":"subscribe","speed":4}`)
		if m := ws2.read(5 * time.Second); m.Type != MsgHello || m.Cluster.Config.TimeDilation != 4 {
			t.Fatalf("hello after speed 4: %+v", m.Cluster.Config)
		}
		e.waitFor("dilation 4 on every node", 5*time.Second, func(cv *ClusterView) bool {
			for _, n := range cv.Nodes {
				if n.Status == nil || n.Status.TimeDilation != 4 {
					return false
				}
			}
			return true
		})
		e.want(200, "PUT", "/api/config", map[string]any{"time_dilation": 1}, nil)
		e.waitFor("dilation 1 on every node", 5*time.Second, func(cv *ClusterView) bool {
			for _, n := range cv.Nodes {
				if n.Status == nil || n.Status.TimeDilation != 1 {
					return false
				}
			}
			return true
		})
	})

	t.Run("kv", func(t *testing.T) {
		e := e.with(t)
		var res KVResult
		e.want(200, "PUT", "/api/kv/color", "blue", &res)
		// The view is polled: after an election (the time dilation just
		// changed) it may not show the leader that took the write yet.
		cv := e.waitFor("the leader that took the write", 5*time.Second, func(cv *ClusterView) bool {
			return cv.Leader == res.Node
		})
		if res.Op != "put" || res.Node != cv.Leader || res.Index == 0 || res.Term == 0 || res.Pinned {
			t.Fatalf("put %+v (leader %d)", res, cv.Leader)
		}
		e.want(200, "GET", "/api/kv/color", nil, &res)
		if !res.Found || *res.Value != "blue" || res.Consistency != "linearizable" {
			t.Fatalf("get %+v", res)
		}
		for _, n := range cv.Nodes {
			deadline := time.Now().Add(5 * time.Second)
			for {
				e.want(200, "GET", fmt.Sprintf("/api/kv/color?consistency=stale&node=n%d", n.ID), nil, &res)
				if res.Found && *res.Value == "blue" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("stale read on n%d: %+v", n.ID, res)
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !res.Pinned || res.Node != n.ID {
				t.Fatalf("pinned read %+v", res)
			}
		}

		e.want(200, "POST", "/api/kv/color", map[string]any{"op": "cas", "expected": "blue", "value": "green"}, &res)
		if !res.Swapped || *res.Value != "blue" {
			t.Fatalf("cas %+v", res)
		}
		e.want(200, "POST", "/api/kv/color", map[string]any{"op": "cas", "expected": "blue", "value": "red"}, &res)
		if res.Swapped || *res.Value != "green" {
			t.Fatalf("cas with a stale expectation %+v", res)
		}
		e.want(200, "POST", "/api/kv/shape", map[string]any{"op": "cas", "expect_absent": true, "value": "round"}, &res)
		if !res.Swapped || res.Found {
			t.Fatalf("cas on an absent key %+v", res)
		}
		e.want(400, "POST", "/api/kv/shape", map[string]any{"op": "cas", "value": "x"}, nil)
		e.want(400, "POST", "/api/kv/shape", map[string]any{"op": "swap"}, nil)

		e.want(200, "DELETE", "/api/kv/color", nil, &res)
		if !res.Deleted {
			t.Fatalf("delete %+v", res)
		}
		e.want(200, "GET", "/api/kv/color", nil, &res)
		if res.Found || res.Value != nil {
			t.Fatalf("get after delete %+v", res)
		}

		// Keys may hold slashes; every node lists its own copy.
		e.want(200, "PUT", "/api/kv/dir/a", "1", nil)
		e.want(200, "PUT", "/api/kv/dir/b", "2", nil)
		deadline := time.Now().Add(5 * time.Second)
		for {
			var list struct{ Nodes []NodeKeys }
			e.want(200, "GET", "/api/kv?prefix=dir/", nil, &list)
			ok := len(list.Nodes) == 3
			for _, nk := range list.Nodes {
				ok = ok && nk.Error == "" && len(nk.Entries) == 2 && nk.Entries[0] == (KeyValue{"dir/a", "1"}) && nk.Entries[1] == (KeyValue{"dir/b", "2"})
			}
			if ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("key lists %+v", list)
			}
			time.Sleep(20 * time.Millisecond)
		}
		var one struct{ Nodes []NodeKeys }
		e.want(200, "GET", "/api/kv?limit=1&node=leader", nil, &one)
		if len(one.Nodes) != 1 || len(one.Nodes[0].Entries) != 1 || !one.Nodes[0].Truncated || one.Nodes[0].Keys < 4 {
			t.Fatalf("limited list %+v", one)
		}

		// A write pinned to a follower is refused, naming the leader.
		var apiErr apiError
		cv = e.steady()
		e.want(409, "PUT", fmt.Sprintf("/api/kv/x?node=%d", follower(cv)), "v", &apiErr)
		if apiErr.Leader != cv.Leader {
			t.Fatalf("not-leader error %+v, leader %d", apiErr, cv.Leader)
		}
		e.want(404, "GET", "/api/kv/x?node=99", nil, nil)
		e.want(400, "GET", "/api/kv/x?node=abc", nil, nil)
		e.want(400, "GET", "/api/kv/x?consistency=eventual", nil, nil)
		e.want(400, "GET", "/api/kv/x?timeout_ms=0", nil, nil)
		e.want(400, "PUT", "/api/kv/big", strings.Repeat("x", 512<<10+1), nil)
	})

	t.Run("config", func(t *testing.T) {
		e := e.with(t)
		var c Config
		e.want(200, "PUT", "/api/config", map[string]any{"pre_vote": false, "check_quorum": false, "time_dilation": 3}, &c)
		if c != (Config{TimeDilation: 3, PreVote: false, CheckQuorum: false}) {
			t.Fatalf("config %+v", c)
		}
		e.waitFor("the settings on every node", 5*time.Second, func(cv *ClusterView) bool {
			for _, n := range cv.Nodes {
				if s := n.Status; s == nil || s.PreVote || s.CheckQuorum || s.TimeDilation != 3 {
					return false
				}
			}
			return true
		})
		e.want(400, "PUT", "/api/config", map[string]any{"time_dilation": 0}, nil)
		e.want(400, "PUT", "/api/config", "{", nil)
		e.want(200, "PUT", "/api/config", map[string]any{"pre_vote": true, "check_quorum": true, "time_dilation": 1}, &c)
		e.want(200, "GET", "/api/config", nil, &c)
		if c != (Config{TimeDilation: 1, PreVote: true, CheckQuorum: true}) {
			t.Fatalf("config %+v", c)
		}
		// Later subtests assume the defaults are back on every node.
		e.waitFor("the defaults on every node", 5*time.Second, func(cv *ClusterView) bool {
			for _, n := range cv.Nodes {
				if s := n.Status; s == nil || !s.PreVote || !s.CheckQuorum || s.TimeDilation != 1 {
					return false
				}
			}
			return true
		})
	})

	t.Run("transfer", func(t *testing.T) {
		e := e.with(t)
		target := follower(e.steady())
		var ok OK
		e.want(200, "POST", "/api/cluster/transfer", map[string]any{"to": fmt.Sprintf("n%d", target)}, &ok)
		if !ok.OK || ok.Node != target {
			t.Fatalf("transfer %+v", ok)
		}
		e.waitFor("the new leader", 5*time.Second, func(cv *ClusterView) bool { return cv.Leader == target })
		e.want(200, "POST", "/api/cluster/transfer", map[string]any{"to": "leader"}, nil) // already leads
		e.want(404, "POST", "/api/cluster/transfer", map[string]any{"to": "7"}, nil)
	})

	t.Run("kill and restart", func(t *testing.T) {
		e := e.with(t)
		old := e.cluster().Leader
		e.want(200, "POST", fmt.Sprintf("/api/chaos/kill/%d", old), nil, nil)
		e.waitFor("a new leader", 15*time.Second, func(cv *ClusterView) bool {
			n := node(cv, old)
			return cv.Leader != 0 && cv.Leader != old && !n.Running && n.PID == 0 && !n.Reachable
		})
		e.want(200, "PUT", "/api/kv/after-kill", "ok", nil)
		e.want(200, "POST", fmt.Sprintf("/api/chaos/restart/n%d", old), nil, nil)
		e.waitFor("the old leader to catch up", 15*time.Second, func(cv *ClusterView) bool {
			return caughtUp(cv, old) && node(cv, old).Status.Role == "follower"
		})
	})

	t.Run("partition and heal", func(t *testing.T) {
		e := e.with(t)
		old := e.cluster().Leader
		e.want(200, "POST", "/api/chaos/partition", map[string]any{"groups": [][]uint64{{old}}}, nil)
		cv := e.waitFor("a leader on the majority side", 15*time.Second, func(cv *ClusterView) bool {
			return cv.Leader != 0 && cv.Leader != old
		})
		if len(cv.Network.Groups) != 1 || !slices.Equal(cv.Network.Groups[0], []uint64{old}) {
			t.Fatalf("network %+v", cv.Network)
		}
		// The isolated old leader cannot serve a linearizable read: it
		// cannot confirm its leadership (503), or it has stepped down (409).
		if code, data := e.call("GET", fmt.Sprintf("/api/kv/after-kill?node=%d&timeout_ms=500", old), nil); code != 503 && code != 409 {
			t.Fatalf("linearizable read on the isolated node: %d %s", code, data)
		}
		e.want(400, "POST", "/api/chaos/partition", map[string]any{"groups": [][]uint64{{1}, {1, 2}}}, nil)
		e.want(404, "POST", "/api/chaos/partition", map[string]any{"groups": [][]uint64{{9}}}, nil)

		e.want(200, "POST", "/api/chaos/heal", nil, nil)
		cv = e.waitFor("one leader that everyone follows", 15*time.Second, func(cv *ClusterView) bool {
			if cv.Leader == 0 || !allReachable(cv) {
				return false
			}
			for _, n := range cv.Nodes {
				if n.Status.Term != cv.Term || n.Status.Leader != cv.Leader {
					return false
				}
			}
			return true
		})
		if len(cv.Network.Groups) != 0 || len(cv.Network.Links) != 0 {
			t.Fatalf("network after heal %+v", cv.Network)
		}
	})

	t.Run("links", func(t *testing.T) {
		e := e.with(t)
		links := func() []LinkRule { return e.cluster().Network.Links }
		e.want(200, "PUT", "/api/chaos/links", map[string]any{"rules": []LinkRule{{From: 1, To: 2, DelayMs: 30}}}, nil)
		e.want(200, "POST", "/api/chaos/links", map[string]any{"rules": []LinkRule{{From: 1, To: 3, DropPercent: 10}}}, nil)
		if l := links(); len(l) != 2 || l[0].DelayMs != 30 || l[1].DropPercent != 10 {
			t.Fatalf("links %+v", l)
		}
		e.waitFor("the rules on n1", 5*time.Second, func(cv *ClusterView) bool {
			s := node(cv, 1).Status
			return s != nil && len(s.LinkRules) == 2
		})
		e.want(200, "POST", "/api/chaos/links", map[string]any{"rules": []LinkRule{{From: 1, To: 2}}}, nil) // no fault: removed
		if l := links(); len(l) != 1 || l[0].To != 3 {
			t.Fatalf("links %+v", l)
		}
		e.want(400, "PUT", "/api/chaos/links", map[string]any{"rules": []LinkRule{{From: 2, To: 2, Block: true}}}, nil)
		e.want(400, "PUT", "/api/chaos/links", map[string]any{"rules": []LinkRule{{From: 2, To: 3, BlockIn: true}}}, nil)
		e.want(200, "PUT", "/api/chaos/links", map[string]any{"rules": []LinkRule{}}, nil)
		if l := links(); len(l) != 0 {
			t.Fatalf("links %+v", l)
		}
		e.waitFor("no rules on n1", 5*time.Second, func(cv *ClusterView) bool {
			s := node(cv, 1).Status
			return s != nil && len(s.LinkRules) == 0
		})
	})

	t.Run("add and remove a node", func(t *testing.T) {
		e := e.with(t)
		var ok OK
		e.want(200, "POST", "/api/cluster/nodes", nil, &ok)
		if ok.Node != 4 {
			t.Fatalf("added %+v", ok)
		}
		e.waitFor("n4 a voter", 30*time.Second, func(cv *ClusterView) bool {
			lead := node(cv, cv.Leader)
			return len(cv.Nodes) == 4 && lead != nil && slices.Contains(lead.Status.Voters, 4) && caughtUp(cv, 4)
		})
		e.want(200, "DELETE", "/api/cluster/nodes/4", nil, nil)
		cv := e.cluster()
		if len(cv.Nodes) != 3 || node(cv, 4) != nil {
			t.Fatalf("after remove %+v", summary(cv))
		}
		e.waitFor("three voters", 10*time.Second, func(cv *ClusterView) bool {
			lead := node(cv, cv.Leader)
			return lead != nil && len(lead.Status.Voters) == 3
		})
		e.want(404, "DELETE", "/api/cluster/nodes/4", nil, nil)
	})

	t.Run("wipe", func(t *testing.T) {
		e := e.with(t)
		cv := e.cluster()
		f := follower(cv)
		e.want(200, "POST", fmt.Sprintf("/api/chaos/wipe/%d", f), nil, nil)
		e.waitFor("the wiped node a voter again", 30*time.Second, func(cv *ClusterView) bool {
			lead := node(cv, cv.Leader)
			return lead != nil && slices.Contains(lead.Status.Voters, f) && caughtUp(cv, f)
		})
		var res KVResult
		e.want(200, "GET", fmt.Sprintf("/api/kv/after-kill?consistency=stale&node=%d", f), nil, &res)
		if !res.Found || *res.Value != "ok" {
			t.Fatalf("read on the wiped node %+v", res)
		}
	})

	t.Run("bench", func(t *testing.T) {
		e := e.with(t)
		var st BenchState
		e.want(200, "GET", "/api/bench", nil, &st)
		if st.State != "idle" {
			t.Fatalf("bench before %+v", st)
		}
		e.want(400, "POST", "/api/bench/start", map[string]any{"read_ratio": 2}, nil)
		e.want(200, "POST", "/api/bench/start", map[string]any{"clients": 4, "duration_s": 2, "keys": 50}, &st)
		if st.State != "running" {
			t.Fatalf("bench %+v", st)
		}
		e.want(503, "POST", "/api/bench/start", map[string]any{"duration_s": 2}, nil)
		deadline := time.Now().Add(20 * time.Second)
		for st.State == "running" {
			if time.Now().After(deadline) {
				t.Fatal("the benchmark did not end")
			}
			time.Sleep(100 * time.Millisecond)
			e.want(200, "GET", "/api/bench", nil, &st)
		}
		if st.State != "done" || st.Result == nil || st.Result.Ops == 0 || st.Result.Errors != 0 || len(st.Samples) < 2 || st.Result.All.P50 <= 0 {
			t.Fatalf("bench %+v", st)
		}
		t.Logf("bench: %.0f ops/s, p50 %.2f ms, p99 %.2f ms (test cluster)", st.Result.Throughput, st.Result.All.P50, st.Result.All.P99)
		e.want(200, "POST", "/api/bench/start", map[string]any{"clients": 2, "duration_s": 30}, nil)
		time.Sleep(300 * time.Millisecond)
		e.want(200, "POST", "/api/bench/stop", nil, &st)
		if st.State != "stopped" {
			t.Fatalf("bench after stop %+v", st.BenchUpdate)
		}
	})

	t.Run("recordings", func(t *testing.T) {
		e := e.with(t)
		var list []RecordingInfo
		e.want(200, "GET", "/api/recordings", nil, &list)
		if len(list) != 1 || !list[0].Current || list[0].Bytes == 0 {
			t.Fatalf("recordings %+v", list)
		}
		old := list[0].Name
		var ok OK
		e.want(200, "POST", "/api/recordings", nil, &ok)
		e.want(200, "GET", "/api/recordings", nil, &list)
		if len(list) != 2 || list[0].Name == old || !list[0].Current || list[1].Current {
			t.Fatalf("recordings %+v", list)
		}

		// The old recording holds the session so far.
		code, data := e.call("GET", "/api/recordings/"+old, nil)
		if code != 200 {
			t.Fatalf("download: %d %s", code, data)
		}
		counts := map[string]int{}
		kinds := map[string]bool{}
		var first Message
		sc := bufio.NewScanner(bytes.NewReader(data))
		sc.Buffer(make([]byte, 1<<20), 16<<20)
		for i := 0; sc.Scan(); i++ {
			var m Message
			if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
				t.Fatalf("line %d: %v", i+1, err)
			}
			if i == 0 {
				first = m
			}
			counts[m.Type]++
			if m.Action != nil {
				kinds[m.Action.Kind] = true
			}
		}
		if first.Type != MsgHello || first.Version != FormatVersion || first.Recording != old || first.Cluster == nil {
			t.Fatalf("first line %+v", first)
		}
		for _, typ := range []string{MsgStatus, MsgEvents, MsgAction, MsgBench} {
			if counts[typ] == 0 {
				t.Errorf("no %s lines in the recording: %v", typ, counts)
			}
		}
		for _, k := range []string{"kv", "kill", "restart", "partition", "heal", "links", "transfer", "add", "remove", "wipe", "config", "bench"} {
			if !kinds[k] {
				t.Errorf("no %s action in the recording", k)
			}
		}
		e.want(400, "DELETE", "/api/recordings/"+list[0].Name, nil, nil) // the current one
		e.want(200, "DELETE", "/api/recordings/"+old, nil, nil)
		e.want(404, "GET", "/api/recordings/"+old, nil, nil)
		e.want(404, "GET", "/api/recordings/..%2Fsecret.ndjson", nil, nil)
	})

	t.Run("errors and pages", func(t *testing.T) {
		e := e.with(t)
		var apiErr apiError
		e.want(404, "GET", "/api/nothing", nil, &apiErr)
		if !strings.Contains(apiErr.Error, "/api/nothing") {
			t.Fatalf("error %+v", apiErr)
		}
		e.want(404, "POST", "/api/chaos/kill/99", nil, nil)
		e.want(400, "POST", "/api/chaos/kill/abc", nil, nil)
		e.want(404, "GET", "/api/scenarios/nothing", nil, nil)
		e.want(404, "POST", "/api/scenarios/nothing/play", nil, nil)
		e.want(400, "POST", "/api/scenario/pause", nil, nil) // nothing playing
		e.want(400, "POST", "/api/scenario/jump", nil, nil)
		code, page := e.call("GET", "/", nil)
		if code != 200 || !strings.Contains(string(page), "RaftScope") {
			t.Fatalf("GET /: %d %s", code, page)
		}
	})
}

// TestScenarios plays every shipped scenario, one after another on the
// same cluster as in the dashboard, with short pauses: each must finish
// with every expectation met.
func TestScenarios(t *testing.T) {
	t.Parallel()
	e := startEnv(t, 5, 0.05)

	var list []ScenarioInfo
	e.want(200, "GET", "/api/scenarios", nil, &list)
	if len(list) != 5 {
		t.Fatalf("scenarios %+v", list)
	}
	var s Scenario
	e.want(200, "GET", "/api/scenarios/"+list[0].Name, nil, &s)
	if s.Name != list[0].Name || len(s.Steps) != list[0].Steps {
		t.Fatalf("scenario %+v", s)
	}

	ws := e.dial(`{"type":"subscribe"}`)
	ws.read(5 * time.Second)

	t.Run("controls", func(t *testing.T) {
		e, ws := e.with(t), ws.with(t)
		var st ScenarioState
		e.want(200, "POST", "/api/scenarios/4-prevote/play", nil, &st)
		if st.Status != "playing" || st.Name != "4-prevote" {
			t.Fatalf("play %+v", st)
		}
		e.want(200, "POST", "/api/scenario/pause", nil, nil)
		st = e.scenarioUntil(10*time.Second, func(st ScenarioState) bool { return st.Status == "paused" })
		step := len(st.Log)
		e.want(200, "POST", "/api/scenario/step", nil, nil)
		st = e.scenarioUntil(30*time.Second, func(st ScenarioState) bool { return len(st.Log) > step })
		if st.Status != "paused" {
			t.Fatalf("after a step: %+v", st)
		}
		e.want(200, "POST", "/api/scenario/resume", nil, nil)
		e.scenarioUntil(10*time.Second, func(st ScenarioState) bool { return st.Status == "playing" })
		e.want(200, "POST", "/api/scenario/stop", nil, nil)
		e.want(200, "GET", "/api/scenario", nil, &st)
		if st.Status != "stopped" {
			t.Fatalf("after stop: %+v", st)
		}
		ws.until("scenario update", 5*time.Second, func(m Message) bool { return m.Type == MsgScenario && m.Scenario.Name == "4-prevote" })
	})

	for _, info := range list {
		t.Run(info.Name, func(t *testing.T) {
			e := e.with(t)
			start := time.Now()
			e.want(200, "POST", "/api/scenarios/"+info.Name+"/play", nil, nil)
			st := e.scenarioUntil(5*time.Minute, func(st ScenarioState) bool { return st.Status != "playing" && st.Status != "paused" })
			for _, l := range st.Log {
				mark := "ok  "
				if !l.OK {
					mark = "FAIL"
				}
				t.Logf("%s %2d %-9s %s", mark, l.Step+1, l.Action, l.Detail)
			}
			if st.Status != "done" || len(st.Failures) > 0 || len(st.Log) != info.Steps {
				t.Fatalf("%s ended %s after %d of %d steps; failures: %v", info.Name, st.Status, len(st.Log), info.Steps, st.Failures)
			}
			t.Logf("%s played in %.1f s", info.Name, time.Since(start).Seconds())
		})
	}
}

func (e *env) scenarioUntil(timeout time.Duration, f func(ScenarioState) bool) ScenarioState {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var st ScenarioState
		e.want(200, "GET", "/api/scenario", nil, &st)
		if f(st) {
			return st
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("scenario state %+v after %v", st, timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
