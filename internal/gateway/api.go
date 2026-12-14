package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/surya-8143/raftscope/internal/raft"
)

// apiTimeout bounds one API call that changes the cluster. Adding a node
// or wiping one waits for it to catch up, which can take a while.
const apiTimeout = 60 * time.Second

func (g *Gateway) routes() {
	m := http.NewServeMux()
	m.HandleFunc("GET /ws", g.handleWS)

	m.HandleFunc("GET /api/cluster", g.handleCluster)
	m.HandleFunc("POST /api/cluster/transfer", g.handleTransfer)
	m.HandleFunc("POST /api/cluster/nodes", g.handleAddNode)
	m.HandleFunc("DELETE /api/cluster/nodes/{id}", g.handleRemoveNode)

	m.HandleFunc("GET /api/kv", g.handleListKeys)
	m.HandleFunc("GET /api/kv/{key...}", g.handleGet)
	m.HandleFunc("PUT /api/kv/{key...}", g.handlePut)
	m.HandleFunc("DELETE /api/kv/{key...}", g.handleDelete)
	m.HandleFunc("POST /api/kv/{key...}", g.handleCAS)

	m.HandleFunc("POST /api/chaos/kill/{id}", g.handleKill)
	m.HandleFunc("POST /api/chaos/restart/{id}", g.handleRestart)
	m.HandleFunc("POST /api/chaos/wipe/{id}", g.handleWipe)
	m.HandleFunc("POST /api/chaos/partition", g.handlePartition)
	m.HandleFunc("PUT /api/chaos/links", g.handleLinks)
	m.HandleFunc("POST /api/chaos/links", g.handleLinks)
	m.HandleFunc("POST /api/chaos/heal", g.handleHeal)

	m.HandleFunc("GET /api/config", g.handleGetConfig)
	m.HandleFunc("PUT /api/config", g.handleSetConfig)

	m.HandleFunc("GET /api/scenarios", g.handleScenarios)
	m.HandleFunc("GET /api/scenarios/{name}", g.handleScenario)
	m.HandleFunc("POST /api/scenarios/{name}/play", g.handlePlay)
	m.HandleFunc("GET /api/scenario", g.handleScenarioState)
	m.HandleFunc("POST /api/scenario/{command}", g.handleScenarioControl)

	m.HandleFunc("GET /api/bench", g.handleBenchState)
	m.HandleFunc("POST /api/bench/start", g.handleBenchStart)
	m.HandleFunc("POST /api/bench/stop", g.handleBenchStop)

	m.HandleFunc("GET /api/recordings", g.handleRecordings)
	m.HandleFunc("POST /api/recordings", g.handleNewRecording)
	m.HandleFunc("GET /api/recordings/{name}", g.handleRecording)
	m.HandleFunc("DELETE /api/recordings/{name}", g.handleDeleteRecording)

	m.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, fmt.Errorf("no API endpoint %s %s", r.Method, r.URL.Path))
	})
	ui := g.opts.UI
	if ui == nil {
		ui = placeholderUI()
	}
	m.Handle("/", ui)
	g.mux = m
}

// apiError is the body of every error response.
type apiError struct {
	Error string `json:"error"`
	// Leader is the leader's ID, when the request went to a node that is
	// not the leader.
	Leader uint64 `json:"leader,omitempty"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, apiError{Error: err.Error()})
}

// fail maps an error to an HTTP status.
func fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	body := apiError{Error: err.Error()}
	switch {
	case errors.Is(err, errBadRequest), errors.Is(err, errBadNode):
		code = http.StatusBadRequest
	case errors.Is(err, errUnknownNode), errors.Is(err, errBadRecording), errors.Is(err, errNoScenario):
		code = http.StatusNotFound
	case errors.Is(err, ErrNotManaged):
		code = http.StatusNotImplemented
	case errors.Is(err, errNoLeader), errors.Is(err, context.DeadlineExceeded), errors.Is(err, errBusy):
		code = http.StatusServiceUnavailable
	default:
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.FailedPrecondition:
				code = http.StatusConflict
				body.Leader = notLeaderHint(st)
			case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
				code = http.StatusServiceUnavailable
			case codes.InvalidArgument:
				code = http.StatusBadRequest
			case codes.Aborted:
				code = http.StatusConflict
			}
		}
	}
	writeJSON(w, code, body)
}

var errBusy = errors.New("busy")

func readJSON(r *http.Request, v any) error {
	data, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("%w: %v", errBadRequest, err)
	}
	return nil
}

func apiCtx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), apiTimeout)
}

// OK is the body of a successful action.
type OK struct {
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
	Node   uint64 `json:"node,omitempty"`
}

// do runs an action, reports it to subscribers, and answers the request.
func (g *Gateway) do(w http.ResponseWriter, kind string, node raft.NodeID, detail string, err error) {
	g.act("api", kind, node, detail, err)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, OK{OK: true, Detail: detail, Node: uint64(node)})
}

func (g *Gateway) handleCluster(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.view())
}

func (g *Gateway) nodeParam(w http.ResponseWriter, r *http.Request) (raft.NodeID, bool) {
	id, err := g.parseNode(r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return raft.None, false
	}
	return id, true
}

func (g *Gateway) handleKill(w http.ResponseWriter, r *http.Request) {
	if id, ok := g.nodeParam(w, r); ok {
		g.do(w, "kill", id, fmt.Sprintf("killed %v", id), g.kill(id))
	}
}

func (g *Gateway) handleRestart(w http.ResponseWriter, r *http.Request) {
	if id, ok := g.nodeParam(w, r); ok {
		g.do(w, "restart", id, fmt.Sprintf("restarted %v", id), g.restart(id))
	}
}

func (g *Gateway) handleWipe(w http.ResponseWriter, r *http.Request) {
	id, ok := g.nodeParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := apiCtx(r)
	defer cancel()
	err := g.wipe(ctx, id, func(step string) { g.act("api", "wipe", id, step, nil) })
	g.do(w, "wipe", id, fmt.Sprintf("%v wiped and back as a voter", id), err)
}

type partitionRequest struct {
	Groups [][]uint64 `json:"groups"`
}

func (g *Gateway) handlePartition(w http.ResponseWriter, r *http.Request) {
	var req partitionRequest
	if err := readJSON(r, &req); err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := apiCtx(r)
	defer cancel()
	err := g.setPartition(ctx, req.Groups)
	g.do(w, "partition", 0, describeGroups(g.view().Network.Groups), err)
}

func describeGroups(groups [][]uint64) string {
	if len(groups) == 0 {
		return "partition removed"
	}
	var parts []string
	for _, grp := range groups {
		var ns []string
		for _, n := range grp {
			ns = append(ns, raft.NodeID(n).String())
		}
		parts = append(parts, "{"+strings.Join(ns, ",")+"}")
	}
	return "partition " + strings.Join(parts, " | ") + " (unlisted nodes form one more group)"
}

type linksRequest struct {
	Rules []LinkRule `json:"rules"`
}

// handleLinks sets rules on directed links: PUT replaces them all, POST
// changes only the links it names (a rule with no fault removes it).
func (g *Gateway) handleLinks(w http.ResponseWriter, r *http.Request) {
	var req linksRequest
	if err := readJSON(r, &req); err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := apiCtx(r)
	defer cancel()
	err := g.setLinks(ctx, req.Rules, r.Method == http.MethodPut)
	g.do(w, "links", 0, describeLinks(g.view().Network.Links), err)
}

func describeLinks(links []LinkRule) string {
	if len(links) == 0 {
		return "no link faults"
	}
	var parts []string
	for _, l := range links {
		var f []string
		if l.Block {
			f = append(f, "blocked")
		}
		if l.DropPercent > 0 {
			f = append(f, fmt.Sprintf("drop %.0f%%", l.DropPercent))
		}
		if l.DuplicatePercent > 0 {
			f = append(f, fmt.Sprintf("duplicate %.0f%%", l.DuplicatePercent))
		}
		if l.DelayMs+l.JitterMs > 0 {
			f = append(f, fmt.Sprintf("delay %d+%dms", l.DelayMs, l.JitterMs))
		}
		if l.ReorderPercent > 0 {
			f = append(f, fmt.Sprintf("reorder %.0f%%", l.ReorderPercent))
		}
		parts = append(parts, fmt.Sprintf("%v→%v %s", raft.NodeID(l.From), raft.NodeID(l.To), strings.Join(f, ", ")))
	}
	return strings.Join(parts, "; ")
}

func (g *Gateway) handleHeal(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := apiCtx(r)
	defer cancel()
	g.do(w, "heal", 0, "healed: no partition, no link faults, every node running", g.heal(ctx))
}

func (g *Gateway) handleGetConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.view().Config)
}

func (g *Gateway) handleSetConfig(w http.ResponseWriter, r *http.Request) {
	var u ConfigUpdate
	if err := readJSON(r, &u); err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := apiCtx(r)
	defer cancel()
	err := g.setConfig(ctx, u)
	g.act("api", "config", 0, describeUpdate(u), err)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g.view().Config)
}

func describeUpdate(u ConfigUpdate) string {
	var parts []string
	if u.TimeDilation != nil {
		parts = append(parts, fmt.Sprintf("clock %dx slower", *u.TimeDilation))
	}
	onOff := map[bool]string{true: "on", false: "off"}
	if u.PreVote != nil {
		parts = append(parts, "PreVote "+onOff[*u.PreVote])
	}
	if u.CheckQuorum != nil {
		parts = append(parts, "CheckQuorum "+onOff[*u.CheckQuorum])
	}
	if len(parts) == 0 {
		return "no change"
	}
	return strings.Join(parts, ", ")
}

type transferRequest struct {
	To string `json:"to"`
}

func (g *Gateway) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var req transferRequest
	if err := readJSON(r, &req); err != nil {
		fail(w, err)
		return
	}
	id, err := g.parseNode(req.To)
	if err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := apiCtx(r)
	defer cancel()
	g.do(w, "transfer", id, fmt.Sprintf("leadership transferred to %v", id), g.transfer(ctx, id))
}

func (g *Gateway) handleAddNode(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := apiCtx(r)
	defer cancel()
	id, err := g.addNode(ctx)
	g.do(w, "add", id, fmt.Sprintf("%v added: a learner first, a voter once caught up", id), err)
}

func (g *Gateway) handleRemoveNode(w http.ResponseWriter, r *http.Request) {
	id, ok := g.nodeParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := apiCtx(r)
	defer cancel()
	g.do(w, "remove", id, fmt.Sprintf("%v removed from the configuration and stopped", id), g.removeNode(ctx, id))
}

func (g *Gateway) handleRecordings(w http.ResponseWriter, _ *http.Request) {
	if g.rec == nil {
		writeJSON(w, http.StatusOK, []RecordingInfo{})
		return
	}
	list, err := g.rec.list()
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (g *Gateway) handleNewRecording(w http.ResponseWriter, _ *http.Request) {
	if g.rec == nil {
		fail(w, fmt.Errorf("%w: recording is off (the gateway has no recordings directory)", ErrNotManaged))
		return
	}
	name, err := g.rec.start()
	g.do(w, "recording", 0, "recording "+name, err)
}

func (g *Gateway) handleRecording(w http.ResponseWriter, r *http.Request) {
	if g.rec == nil {
		fail(w, errBadRecording)
		return
	}
	g.rec.flush()
	p, err := g.rec.path(r.PathValue("name"))
	if err != nil {
		fail(w, err)
		return
	}
	f, err := os.Open(p)
	if err != nil {
		fail(w, errBadRecording)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", r.PathValue("name")))
	io.Copy(w, f)
}

func (g *Gateway) handleDeleteRecording(w http.ResponseWriter, r *http.Request) {
	if g.rec == nil {
		fail(w, errBadRecording)
		return
	}
	name := r.PathValue("name")
	if err := g.rec.remove(name); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, OK{OK: true, Detail: "deleted " + name})
}
