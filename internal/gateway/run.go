package gateway

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/bench"
	"github.com/surya-8143/raftscope/internal/raft"
)

// scenarioPut writes through the leader, or to node only.
func (g *Gateway) scenarioPut(ctx context.Context, node raft.NodeID, key, value string) error {
	if node != raft.None {
		w := g.watcher(node)
		if w == nil {
			return fmt.Errorf("%w: %v", errUnknownNode, node)
		}
		_, err := kvv1.NewKVServiceClient(w.conn).Put(ctx, &kvv1.PutRequest{Session: session(), Key: key, Value: []byte(value)})
		return err
	}
	cl, err := g.kvClient()
	if err != nil {
		return err
	}
	_, err = cl.Put(ctx, key, []byte(value))
	return err
}

// scenarioGet reads through the leader, or from node only.
func (g *Gateway) scenarioGet(ctx context.Context, node raft.NodeID, key, consistency string) (bool, string, error) {
	c := kvv1.Consistency_CONSISTENCY_LINEARIZABLE
	if consistency == "stale" {
		c = kvv1.Consistency_CONSISTENCY_STALE
	}
	var resp *kvv1.GetResponse
	var err error
	if node != raft.None {
		w := g.watcher(node)
		if w == nil {
			return false, "", fmt.Errorf("%w: %v", errUnknownNode, node)
		}
		resp, err = kvv1.NewKVServiceClient(w.conn).Get(ctx, &kvv1.GetRequest{Key: key, Consistency: c})
	} else {
		cl, cerr := g.kvClient()
		if cerr != nil {
			return false, "", cerr
		}
		resp, err = cl.Get(ctx, key)
	}
	if err != nil {
		return false, "", err
	}
	return resp.GetFound(), string(resp.GetValue()), nil
}

func (g *Gateway) handleScenarios(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.scenarios.list())
}

func (g *Gateway) handleScenario(w http.ResponseWriter, r *http.Request) {
	s, ok := g.scenarios.scenarios[r.PathValue("name")]
	if !ok {
		fail(w, fmt.Errorf("%w: %s", errNoScenario, r.PathValue("name")))
		return
	}
	writeJSON(w, http.StatusOK, s)
}

func (g *Gateway) handlePlay(w http.ResponseWriter, r *http.Request) {
	if err := g.scenarios.play(r.PathValue("name")); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g.scenarios.state())
}

func (g *Gateway) handleScenarioState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.scenarios.state())
}

func (g *Gateway) handleScenarioControl(w http.ResponseWriter, r *http.Request) {
	if err := g.scenarios.control(r.PathValue("command")); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g.scenarios.state())
}

// BenchRequest starts a benchmark. Zero fields take the defaults.
type BenchRequest struct {
	Clients   int      `json:"clients"`
	ReadRatio *float64 `json:"read_ratio"`
	ValueSize int      `json:"value_size"`
	Keys      int      `json:"keys"`
	// DurationS is how long to run, in seconds (default 30, at most 600).
	DurationS float64 `json:"duration_s"`
}

// BenchUpdate is a benchmark's progress, sent after every sample.
type BenchUpdate struct {
	// State is running, done, stopped or failed.
	State     string        `json:"state"`
	Config    bench.Config  `json:"config"`
	DurationS float64       `json:"duration_s"`
	Started   float64       `json:"started"`
	Sample    *bench.Sample `json:"sample,omitempty"`
	Result    *bench.Result `json:"result,omitempty"`
	Error     string        `json:"error,omitempty"`
}

// BenchState is the last benchmark, with every sample so far.
type BenchState struct {
	BenchUpdate
	Samples []bench.Sample `json:"samples"`
}

// benchRunner runs one benchmark at a time.
type benchRunner struct {
	g      *Gateway
	mu     sync.Mutex
	st     BenchState
	cancel context.CancelFunc
	done   chan struct{}
}

func (b *benchRunner) state() BenchState {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.st
	st.Samples = append([]bench.Sample{}, st.Samples...)
	if st.State == "" {
		st.State = "idle"
	}
	return st
}

func (b *benchRunner) start(req BenchRequest) (BenchState, error) {
	cfg := bench.Config{Clients: req.Clients, ValueSize: req.ValueSize, Keys: req.Keys, ReadRatio: 0.5}
	if req.ReadRatio != nil {
		cfg.ReadRatio = *req.ReadRatio
	}
	if cfg.ReadRatio < 0 || cfg.ReadRatio > 1 {
		return BenchState{}, fmt.Errorf("%w: read_ratio must be 0 to 1", errBadRequest)
	}
	if cfg.Clients > 256 || cfg.ValueSize > 64<<10 || cfg.Keys > 1_000_000 {
		return BenchState{}, fmt.Errorf("%w: at most 256 clients, 64 KiB values and a million keys", errBadRequest)
	}
	dur := req.DurationS
	if dur <= 0 {
		dur = 30
	}
	if dur > 600 {
		return BenchState{}, fmt.Errorf("%w: duration_s must be at most 600", errBadRequest)
	}
	for _, id := range b.g.procs.IDs() {
		cfg.Endpoints = append(cfg.Endpoints, b.g.procs.Addr(id))
	}
	cfg.Duration = time.Duration(dur * float64(time.Second))

	b.mu.Lock()
	if b.cancel != nil {
		b.mu.Unlock()
		return BenchState{}, fmt.Errorf("%w: a benchmark is running; stop it first", errBusy)
	}
	ctx, cancel := context.WithCancel(b.g.ctx)
	done := make(chan struct{})
	b.cancel, b.done = cancel, done
	shown := cfg
	shown.Endpoints = nil
	b.st = BenchState{BenchUpdate: BenchUpdate{State: "running", Config: shown, DurationS: dur, Started: unixMilli(time.Now())}, Samples: []bench.Sample{}}
	upd := b.st.BenchUpdate
	b.mu.Unlock()
	b.g.act("api", "bench", 0, fmt.Sprintf("benchmark started: %d clients, %.0f%% reads, %.0f s", max(cfg.Clients, 16), cfg.ReadRatio*100, dur), nil)
	b.g.hub.broadcast(Message{Type: MsgBench, Bench: &upd})

	go func() {
		defer close(done)
		res, err := bench.Run(ctx, cfg, func(s bench.Sample) {
			b.mu.Lock()
			b.st.Samples = append(b.st.Samples, s)
			u := b.st.BenchUpdate
			b.mu.Unlock()
			u.Sample = &s
			b.g.hub.broadcast(Message{Type: MsgBench, Bench: &u})
		})
		b.mu.Lock()
		switch {
		case err != nil:
			b.st.State, b.st.Error = "failed", err.Error()
		case ctx.Err() != nil && res.Seconds < dur*0.99:
			b.st.State = "stopped"
		default:
			b.st.State = "done"
		}
		if err == nil {
			res.Config.Endpoints = nil
			res.Samples = nil // already in the state
			b.st.Result = &res
		}
		b.cancel, b.done = nil, nil
		u := b.st.BenchUpdate
		b.mu.Unlock()
		cancel()
		b.g.hub.broadcast(Message{Type: MsgBench, Bench: &u})
		detail := fmt.Sprintf("benchmark %s", u.State)
		if u.Result != nil {
			detail += fmt.Sprintf(": %.0f ops/s, p50 %.2f ms, p99 %.2f ms", u.Result.Throughput, u.Result.All.P50, u.Result.All.P99)
		}
		b.g.act("api", "bench", 0, detail, err)
	}()
	return b.state(), nil
}

func (b *benchRunner) stop() {
	b.mu.Lock()
	cancel, done := b.cancel, b.done
	b.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (g *Gateway) handleBenchState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.bench.state())
}

func (g *Gateway) handleBenchStart(w http.ResponseWriter, r *http.Request) {
	var req BenchRequest
	if err := readJSON(r, &req); err != nil {
		fail(w, err)
		return
	}
	st, err := g.bench.start(req)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (g *Gateway) handleBenchStop(w http.ResponseWriter, _ *http.Request) {
	g.bench.stop()
	writeJSON(w, http.StatusOK, g.bench.state())
}

// placeholderUI answers when the binary was built without the dashboard.
func placeholderUI() http.Handler {
	const page = `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>RaftScope</title>
<style>body{font:16px/1.5 system-ui,sans-serif;background:#0f172a;color:#e2e8f0;max-width:44rem;margin:3rem auto;padding:0 1rem}
code{background:#1e293b;padding:.1rem .3rem;border-radius:.25rem}a{color:#34d399}</style></head>
<body><h1>RaftScope gateway</h1>
<p>This binary was built without the dashboard. Build it with <code>.\scripts\build.ps1</code> (or <code>make build</code>),
or run the dashboard's dev server with <code>.\scripts\dev.ps1</code>.</p>
<p>The API is live: try <a href="/api/cluster">/api/cluster</a>, <a href="/api/scenarios">/api/scenarios</a>
or <a href="/api/recordings">/api/recordings</a>. docs/API.md describes every endpoint.</p></body></html>`
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && !strings.HasPrefix(r.URL.Path, "/index") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(page))
	})
}
