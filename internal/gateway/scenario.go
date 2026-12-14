package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/surya-8143/raftscope/internal/raft"
)

// A Scenario is a guided demo: a list of steps, each an action with
// narration, followed by a pause for the viewer.
type Scenario struct {
	Name        string `json:"name"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Steps       []Step `json:"steps"`
}

// A Step does one action. Node fields take a node reference: n3 (or 3),
// "leader" (the current leader), "follower" (the lowest-numbered running
// follower) or "$name" (a node an earlier step bound with "as").
type Step struct {
	// Say is the narration shown while the step runs.
	Say string `json:"say,omitempty"`
	// Action is what the step does (default "say": nothing).
	Action string `json:"action,omitempty"`
	// Hold is how long to pause after the action, in seconds (default 2).
	Hold *float64 `json:"hold,omitempty"`

	Node   string   `json:"node,omitempty"`
	As     string   `json:"as,omitempty"`
	Among  []string `json:"among,omitempty"`
	Except []string `json:"except,omitempty"`
	// Groups partitions the cluster; "others" stands for every node not
	// named in the other groups.
	Groups [][]string     `json:"groups,omitempty"`
	Rules  []ScenarioRule `json:"rules,omitempty"`
	Config *ConfigUpdate  `json:"config,omitempty"`

	Key         string  `json:"key,omitempty"`
	Value       string  `json:"value,omitempty"`
	Consistency string  `json:"consistency,omitempty"`
	Expect      string  `json:"expect,omitempty"`
	ExpectValue *string `json:"expect_value,omitempty"`

	Until   string  `json:"until,omitempty"`
	Mark    string  `json:"mark,omitempty"`
	By      uint64  `json:"by,omitempty"`
	Timeout float64 `json:"timeout,omitempty"`
	Seconds float64 `json:"seconds,omitempty"`
	Rate    float64 `json:"rate,omitempty"`
	Count   int     `json:"count,omitempty"`

	LeaderChanged     *bool  `json:"leader_changed,omitempty"`
	TermChanged       *bool  `json:"term_changed,omitempty"`
	SnapshotInstalled *bool  `json:"snapshot_installed,omitempty"`
	Role              string `json:"role,omitempty"`
	Leader            string `json:"leader,omitempty"`
}

// ScenarioRule is a link rule between node references; "*" stands for
// every other node.
type ScenarioRule struct {
	From             string  `json:"from"`
	To               string  `json:"to"`
	Block            bool    `json:"block,omitempty"`
	DropPercent      float64 `json:"drop_percent,omitempty"`
	DuplicatePercent float64 `json:"duplicate_percent,omitempty"`
	DelayMs          uint32  `json:"delay_ms,omitempty"`
	JitterMs         uint32  `json:"jitter_ms,omitempty"`
	ReorderPercent   float64 `json:"reorder_percent,omitempty"`
}

var stepActions = map[string]bool{
	"say": true, "reset": true, "config": true, "kill": true, "restart": true, "wipe": true,
	"partition": true, "isolate": true, "links": true, "heal": true, "transfer": true,
	"put": true, "get": true, "load": true, "fill": true, "wait": true, "pick": true,
	"mark": true, "expect": true,
}

var waitConditions = map[string]bool{"leader": true, "caught_up": true, "term_above": true, "snapshot": true, "role": true}

// ScenarioInfo describes a scenario in the list.
type ScenarioInfo struct {
	Name        string `json:"name"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Steps       int    `json:"steps"`
}

// ScenarioState is what the scenario runner is doing.
type ScenarioState struct {
	Name  string `json:"name,omitempty"`
	Title string `json:"title,omitempty"`
	// Status is idle, playing, paused, done or stopped.
	Status string `json:"status"`
	// Step is the index of the current (or last) step; Steps the total.
	Step  int    `json:"step"`
	Steps int    `json:"steps"`
	Say   string `json:"say,omitempty"`
	// Log has one line per step done; Failures the expectations that did
	// not hold.
	Log      []StepLog `json:"log"`
	Failures []string  `json:"failures"`
	Started  float64   `json:"started,omitempty"`
}

// StepLog is the outcome of one step.
type StepLog struct {
	Step   int    `json:"step"`
	Action string `json:"action"`
	Say    string `json:"say,omitempty"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

var errNoScenario = errors.New("no such scenario")

// loadScenarios reads every *.json file in fsys and checks it.
func loadScenarios(fsys fs.FS) (map[string]*Scenario, error) {
	out := map[string]*Scenario{}
	if fsys == nil {
		return out, nil
	}
	files, err := fs.Glob(fsys, "*.json")
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		data, err := fs.ReadFile(fsys, f)
		if err != nil {
			return nil, err
		}
		var s Scenario
		dec := json.NewDecoder(strings.NewReader(string(data)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&s); err != nil {
			return nil, fmt.Errorf("scenario %s: %w", f, err)
		}
		s.Name = strings.TrimSuffix(path.Base(f), ".json")
		if err := s.check(); err != nil {
			return nil, fmt.Errorf("scenario %s: %w", f, err)
		}
		out[s.Name] = &s
	}
	return out, nil
}

// check validates the steps without running them: known actions and
// conditions, and node bindings used only after a step made them.
func (s *Scenario) check() error {
	if s.Title == "" || len(s.Steps) == 0 {
		return errors.New("needs a title and steps")
	}
	bound := map[string]bool{}
	marks := map[string]bool{}
	ref := func(i int, r string) error {
		switch {
		case r == "":
			return nil
		case strings.HasPrefix(r, "$"):
			if !bound[r[1:]] {
				return fmt.Errorf("step %d: %s is used before a step binds it", i+1, r)
			}
		case r == "leader", r == "follower", r == "others", r == "*":
		default:
			if _, err := parseID(r); err != nil {
				return fmt.Errorf("step %d: %w", i+1, err)
			}
		}
		return nil
	}
	for i, st := range s.Steps {
		a := st.Action
		if a == "" {
			a = "say"
		}
		if !stepActions[a] {
			return fmt.Errorf("step %d: unknown action %q", i+1, st.Action)
		}
		if a == "wait" && !waitConditions[st.Until] {
			return fmt.Errorf("step %d: unknown wait condition %q", i+1, st.Until)
		}
		if (a == "put" || a == "get") && st.Key == "" {
			return fmt.Errorf("step %d: %s needs a key", i+1, a)
		}
		if st.Mark != "" && !marks[st.Mark] {
			return fmt.Errorf("step %d: mark %q is used before a step makes it", i+1, st.Mark)
		}
		refs := append([]string{st.Node, st.Leader}, st.Among...)
		refs = append(refs, st.Except...)
		for _, grp := range st.Groups {
			refs = append(refs, grp...)
		}
		for _, r := range st.Rules {
			refs = append(refs, r.From, r.To)
		}
		for _, r := range refs {
			if err := ref(i, r); err != nil {
				return err
			}
		}
		if st.As != "" {
			if a == "mark" {
				marks[st.As] = true
			} else {
				bound[st.As] = true
			}
		}
	}
	return nil
}

func parseID(s string) (raft.NodeID, error) {
	var n uint64
	if _, err := fmt.Sscanf(strings.TrimPrefix(s, "n"), "%d", &n); err != nil || n == 0 {
		return raft.None, fmt.Errorf("%w: %q", errBadNode, s)
	}
	return raft.NodeID(n), nil
}

// scenarioRunner plays one scenario at a time.
type scenarioRunner struct {
	g         *Gateway
	scenarios map[string]*Scenario
	holdScale float64

	mu     sync.Mutex
	st     ScenarioState
	cancel context.CancelFunc
	done   chan struct{}
	ctl    chan string
}

func newScenarioRunner(g *Gateway, fsys fs.FS) (*scenarioRunner, error) {
	sc, err := loadScenarios(fsys)
	if err != nil {
		return nil, err
	}
	scale := g.opts.ScenarioHoldScale
	if scale <= 0 {
		scale = 1
	}
	return &scenarioRunner{g: g, scenarios: sc, holdScale: scale,
		st: ScenarioState{Status: "idle", Log: []StepLog{}, Failures: []string{}}}, nil
}

func (sr *scenarioRunner) list() []ScenarioInfo {
	out := []ScenarioInfo{}
	for _, s := range sr.scenarios {
		out = append(out, ScenarioInfo{Name: s.Name, Title: s.Title, Description: s.Description, Steps: len(s.Steps)})
	}
	slices.SortFunc(out, func(a, b ScenarioInfo) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func (sr *scenarioRunner) state() *ScenarioState {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	st := sr.st
	st.Log = slices.Clone(st.Log)
	st.Failures = slices.Clone(st.Failures)
	return &st
}

func (sr *scenarioRunner) update(f func(*ScenarioState)) {
	sr.mu.Lock()
	f(&sr.st)
	sr.mu.Unlock()
	sr.g.hub.broadcast(Message{Type: MsgScenario, Scenario: sr.state()})
}

// play starts a scenario, stopping the one playing.
func (sr *scenarioRunner) play(name string) error {
	s, ok := sr.scenarios[name]
	if !ok {
		return fmt.Errorf("%w: %s", errNoScenario, name)
	}
	sr.stop()
	ctx, cancel := context.WithCancel(sr.g.ctx)
	done := make(chan struct{})
	ctl := make(chan string, 16)
	sr.mu.Lock()
	sr.cancel, sr.done, sr.ctl = cancel, done, ctl
	sr.mu.Unlock()
	sr.update(func(st *ScenarioState) {
		*st = ScenarioState{Name: s.Name, Title: s.Title, Status: "playing", Steps: len(s.Steps),
			Log: []StepLog{}, Failures: []string{}, Started: unixMilli(time.Now())}
	})
	go func() {
		defer close(done)
		run := &scenarioRun{sr: sr, s: s, ctl: ctl, bound: map[string]raft.NodeID{}, marks: map[string]mark{}}
		run.play(ctx)
	}()
	return nil
}

// control pauses, resumes, steps or stops the scenario playing.
func (sr *scenarioRunner) control(cmd string) error {
	if cmd == "stop" {
		sr.stop()
		return nil
	}
	if cmd != "pause" && cmd != "resume" && cmd != "step" {
		return fmt.Errorf("%w: unknown command %q (pause, resume, step or stop)", errBadRequest, cmd)
	}
	sr.mu.Lock()
	ctl, playing := sr.ctl, sr.st.Status == "playing" || sr.st.Status == "paused"
	sr.mu.Unlock()
	if !playing || ctl == nil {
		return fmt.Errorf("%w: no scenario is playing", errBadRequest)
	}
	select {
	case ctl <- cmd:
		return nil
	default:
		return errBusy
	}
}

func (sr *scenarioRunner) stop() {
	sr.mu.Lock()
	cancel, done := sr.cancel, sr.done
	sr.cancel, sr.done, sr.ctl = nil, nil, nil
	sr.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
}

// wait blocks until the scenario playing (if any) ends.
func (sr *scenarioRunner) wait() {
	sr.mu.Lock()
	done := sr.done
	sr.mu.Unlock()
	if done != nil {
		<-done
	}
}

type mark struct {
	leader raft.NodeID
	term   uint64
	terms  map[raft.NodeID]uint64
}

// scenarioRun is one playing of a scenario.
type scenarioRun struct {
	sr     *scenarioRunner
	s      *Scenario
	ctl    chan string
	paused bool
	bound  map[string]raft.NodeID
	marks  map[string]mark
	load   context.CancelFunc
	loadWg sync.WaitGroup
}

func (r *scenarioRun) g() *Gateway { return r.sr.g }

func (r *scenarioRun) play(ctx context.Context) {
	defer r.stopLoad()
	for i, st := range r.s.Steps {
		if !r.waitIfPaused(ctx) {
			r.finish("stopped")
			return
		}
		action := st.Action
		if action == "" {
			action = "say"
		}
		r.sr.update(func(s *ScenarioState) { s.Step, s.Say = i, st.Say })
		detail, err := r.do(ctx, st, action)
		if ctx.Err() != nil {
			r.finish("stopped")
			return
		}
		ok := err == nil
		if err != nil {
			detail = err.Error()
		}
		r.sr.update(func(s *ScenarioState) {
			s.Log = append(s.Log, StepLog{Step: i, Action: action, Say: st.Say, OK: ok, Detail: detail})
			if !ok {
				s.Failures = append(s.Failures, fmt.Sprintf("step %d (%s): %s", i+1, action, detail))
			}
		})
		if action != "say" {
			r.g().act("scenario", action, 0, fmt.Sprintf("%s step %d: %s", r.s.Name, i+1, detail), err)
		}
		hold := 2.0
		if st.Hold != nil {
			hold = *st.Hold
		}
		if !r.hold(ctx, time.Duration(hold*r.sr.holdScale*float64(time.Second))) {
			r.finish("stopped")
			return
		}
	}
	r.finish("done")
}

func (r *scenarioRun) finish(status string) {
	r.stopLoad()
	r.sr.update(func(s *ScenarioState) { s.Status = status })
}

// waitIfPaused blocks while the scenario is paused; false means stop.
func (r *scenarioRun) waitIfPaused(ctx context.Context) bool {
	for r.paused {
		select {
		case <-ctx.Done():
			return false
		case cmd := <-r.ctl:
			switch cmd {
			case "resume":
				r.setPaused(false)
			case "step":
				return true // run one step, still paused
			}
		}
	}
	return ctx.Err() == nil
}

func (r *scenarioRun) setPaused(p bool) {
	r.paused = p
	status := "playing"
	if p {
		status = "paused"
	}
	r.sr.update(func(s *ScenarioState) { s.Status = status })
}

// hold waits d, honoring pause, step (skip the rest) and stop. Paused,
// it returns at once: the wait before the next step takes over, and a
// step command then runs exactly one step.
func (r *scenarioRun) hold(ctx context.Context, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		if r.paused {
			return ctx.Err() == nil
		}
		left := time.Until(deadline)
		if left <= 0 {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case cmd := <-r.ctl:
			switch cmd {
			case "pause":
				r.setPaused(true)
			case "step":
				return true
			}
		case <-time.After(min(left, 100*time.Millisecond)):
		}
	}
}

// resolve turns a node reference into a node.
func (r *scenarioRun) resolve(ref string) (raft.NodeID, error) {
	switch {
	case strings.HasPrefix(ref, "$"):
		id, ok := r.bound[ref[1:]]
		if !ok {
			return raft.None, fmt.Errorf("%s is not bound", ref)
		}
		return id, nil
	case ref == "leader":
		if cv := r.g().view(); cv.Leader != 0 {
			return raft.NodeID(cv.Leader), nil
		}
		return raft.None, errNoLeader
	case ref == "follower":
		for _, n := range r.g().view().Nodes {
			if n.Reachable && n.Status != nil && n.Status.Role == "follower" {
				return raft.NodeID(n.ID), nil
			}
		}
		return raft.None, errors.New("no follower is running")
	}
	id, err := parseID(ref)
	if err != nil {
		return raft.None, err
	}
	if !slices.Contains(r.g().procs.IDs(), id) {
		return raft.None, fmt.Errorf("%w: %v", errUnknownNode, id)
	}
	return id, nil
}

func (r *scenarioRun) resolveAll(refs []string) ([]raft.NodeID, error) {
	var out []raft.NodeID
	for _, ref := range refs {
		id, err := r.resolve(ref)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

func (r *scenarioRun) bind(st Step, id raft.NodeID) {
	if st.As != "" {
		r.bound[st.As] = id
	}
}

func timeout(st Step, def time.Duration) time.Duration {
	if st.Timeout > 0 {
		return time.Duration(st.Timeout * float64(time.Second))
	}
	return def
}

// do runs one step and describes what happened.
func (r *scenarioRun) do(ctx context.Context, st Step, action string) (string, error) {
	g := r.g()
	switch action {
	case "say":
		return "", nil
	case "reset":
		return r.reset(ctx, st)
	case "config":
		if st.Config == nil {
			return "", errors.New("config needs a config")
		}
		return describeUpdate(*st.Config), g.setConfig(ctx, *st.Config)
	case "kill", "restart", "wipe", "transfer", "isolate", "pick":
		id, err := r.resolve(st.Node)
		if err != nil {
			return "", err
		}
		r.bind(st, id)
		switch action {
		case "kill":
			return fmt.Sprintf("killed %v", id), g.kill(id)
		case "restart":
			return fmt.Sprintf("restarted %v", id), g.restart(id)
		case "wipe":
			wctx, cancel := context.WithTimeout(ctx, timeout(st, apiTimeout))
			defer cancel()
			return fmt.Sprintf("wiped %v; it is back as a voter", id), g.wipe(wctx, id, func(string) {})
		case "transfer":
			tctx, cancel := context.WithTimeout(ctx, timeout(st, 15*time.Second))
			defer cancel()
			return fmt.Sprintf("leadership transferred to %v", id), g.transfer(tctx, id)
		case "isolate":
			groups := [][]uint64{{uint64(id)}}
			return describeGroups(groups), g.setPartition(ctx, groups)
		default:
			return fmt.Sprintf("%s is %v", st.As, id), nil
		}
	case "partition":
		groups, err := r.groups(st.Groups)
		if err != nil {
			return "", err
		}
		return describeGroups(groups), g.setPartition(ctx, groups)
	case "links":
		rules, err := r.rules(st.Rules)
		if err != nil {
			return "", err
		}
		return describeLinks(rules), g.setLinks(ctx, rules, true)
	case "heal":
		g.mu.Lock()
		g.network = Network{}
		g.mu.Unlock()
		return "network healed", g.applyNetwork(ctx)
	case "put", "get":
		return r.kv(ctx, st, action)
	case "load":
		return r.startLoad(st), nil
	case "fill":
		return r.fill(ctx, st)
	case "wait":
		return r.wait(ctx, st)
	case "mark":
		cv := g.view()
		m := mark{leader: raft.NodeID(cv.Leader), term: cv.Term, terms: map[raft.NodeID]uint64{}}
		for _, n := range cv.Nodes {
			if n.Status != nil {
				m.terms[raft.NodeID(n.ID)] = n.Status.Term
			}
		}
		r.marks[st.As] = m
		return fmt.Sprintf("leader %v, term %d", m.leader, m.term), nil
	case "expect":
		return r.expect(st)
	}
	return "", fmt.Errorf("unknown action %q", action)
}

// reset brings the cluster to a known state: every node running, no
// faults, the default settings (or the step's), and a leader.
func (r *scenarioRun) reset(ctx context.Context, st Step) (string, error) {
	g := r.g()
	r.stopLoad()
	r.bound = map[string]raft.NodeID{}
	r.marks = map[string]mark{}
	d, on := uint32(1), true
	cfg := ConfigUpdate{TimeDilation: &d, PreVote: &on, CheckQuorum: &on}
	if c := st.Config; c != nil {
		if c.TimeDilation != nil {
			cfg.TimeDilation = c.TimeDilation
		}
		if c.PreVote != nil {
			cfg.PreVote = c.PreVote
		}
		if c.CheckQuorum != nil {
			cfg.CheckQuorum = c.CheckQuorum
		}
	}
	if err := g.heal(ctx); err != nil {
		return "", err
	}
	// Restarted nodes take the settings once they answer.
	if err := g.setConfig(ctx, cfg); err != nil {
		return "", err
	}
	wctx, cancel := context.WithTimeout(ctx, timeout(st, 30*time.Second))
	defer cancel()
	for {
		cv := g.freshView(wctx)
		up := 0
		for _, n := range cv.Nodes {
			if n.Reachable {
				up++
			}
		}
		if cv.Leader != 0 && up == len(cv.Nodes) {
			return fmt.Sprintf("%d nodes running, %v leads term %d; %s", up, raft.NodeID(cv.Leader), cv.Term, describeUpdate(cfg)), nil
		}
		if !sleepCtx(wctx, 50*time.Millisecond) {
			return "", fmt.Errorf("cluster not ready: %d of %d nodes answer, leader %v", up, len(cv.Nodes), raft.NodeID(cv.Leader))
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// freshView asks every node that answers for its status now: waits react
// faster than the regular polling. Nodes that do not answer are left to
// the polling, so a dead one cannot hold the view up.
func (g *Gateway) freshView(ctx context.Context) *ClusterView {
	var wg sync.WaitGroup
	for _, id := range g.procs.IDs() {
		if w := g.watcher(id); w != nil {
			if _, _, ok := w.view(); ok {
				wg.Go(func() { w.refresh(ctx) })
			}
		}
	}
	wg.Wait()
	return g.view()
}

func (r *scenarioRun) groups(spec [][]string) ([][]uint64, error) {
	var out [][]uint64
	named := map[raft.NodeID]bool{}
	others := -1
	for i, grp := range spec {
		var ids []uint64
		for _, ref := range grp {
			if ref == "others" {
				others = i
				continue
			}
			id, err := r.resolve(ref)
			if err != nil {
				return nil, err
			}
			named[id] = true
			ids = append(ids, uint64(id))
		}
		out = append(out, ids)
	}
	if others >= 0 {
		for _, id := range r.g().procs.IDs() {
			if !named[id] {
				out[others] = append(out[others], uint64(id))
			}
		}
	}
	return out, nil
}

func (r *scenarioRun) rules(spec []ScenarioRule) ([]LinkRule, error) {
	ends := func(ref string) ([]raft.NodeID, error) {
		if ref == "*" {
			return r.g().procs.IDs(), nil
		}
		id, err := r.resolve(ref)
		return []raft.NodeID{id}, err
	}
	var out []LinkRule
	for _, sr := range spec {
		froms, err := ends(sr.From)
		if err != nil {
			return nil, err
		}
		tos, err := ends(sr.To)
		if err != nil {
			return nil, err
		}
		for _, f := range froms {
			for _, t := range tos {
				if f == t {
					continue
				}
				out = append(out, LinkRule{From: uint64(f), To: uint64(t), Block: sr.Block,
					DropPercent: sr.DropPercent, DuplicatePercent: sr.DuplicatePercent,
					DelayMs: sr.DelayMs, JitterMs: sr.JitterMs, ReorderPercent: sr.ReorderPercent})
			}
		}
	}
	return out, nil
}

// kv runs a put or get, through the leader or pinned to one node, and
// checks the step's expectation.
func (r *scenarioRun) kv(ctx context.Context, st Step, action string) (string, error) {
	g := r.g()
	var node raft.NodeID
	if st.Node != "" {
		id, err := r.resolve(st.Node)
		if err != nil {
			return "", err
		}
		node = id
	}
	d := kvTimeout
	if node != raft.None {
		d = pinnedTimeout
	}
	kctx, cancel := context.WithTimeout(ctx, timeout(st, d))
	defer cancel()
	start := time.Now()
	var desc string
	var found bool
	var value string
	var err error
	where := "through the leader"
	if node != raft.None {
		where = fmt.Sprintf("on %v only", node)
	}
	if action == "put" {
		err = g.scenarioPut(kctx, node, st.Key, st.Value)
		desc = fmt.Sprintf("put %s=%q %s", st.Key, st.Value, where)
	} else {
		cons := st.Consistency
		if cons == "" {
			cons = "linearizable"
		}
		found, value, err = g.scenarioGet(kctx, node, st.Key, cons)
		desc = fmt.Sprintf("%s get %s %s", cons, st.Key, where)
		if err == nil {
			v := value
			desc += " = " + showValue(found, &v)
		}
	}
	ms := time.Since(start).Milliseconds()
	switch {
	case err != nil && st.Expect == "fail":
		return fmt.Sprintf("%s failed after %d ms, as expected: %s", desc, ms, errText(err)), nil
	case err != nil:
		return "", fmt.Errorf("%s failed after %d ms: %s", desc, ms, errText(err))
	case st.Expect == "fail":
		return "", fmt.Errorf("%s succeeded, but it was expected to fail", desc)
	case st.Expect == "absent" && found:
		return "", fmt.Errorf("%s: expected no value", desc)
	case st.ExpectValue != nil && (!found || value != *st.ExpectValue):
		return "", fmt.Errorf("%s: expected %q", desc, *st.ExpectValue)
	}
	return fmt.Sprintf("%s (%d ms)", desc, ms), nil
}

func (r *scenarioRun) startLoad(st Step) string {
	r.stopLoad()
	ctx, cancel := context.WithTimeout(r.sr.g.ctx, time.Duration(max(st.Seconds, 1)*float64(time.Second)))
	r.load = cancel
	rate := st.Rate
	if rate <= 0 {
		rate = 20
	}
	r.loadWg.Go(func() {
		defer cancel()
		t := time.NewTicker(time.Duration(float64(time.Second) / rate))
		defer t.Stop()
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			cl, err := r.g().kvClient()
			if err != nil {
				continue
			}
			wctx, wcancel := context.WithTimeout(ctx, 2*time.Second)
			cl.Put(wctx, fmt.Sprintf("load-%d", i%100), []byte(fmt.Sprint(i)))
			wcancel()
		}
	})
	return fmt.Sprintf("writing %.0f keys a second for %.0f s in the background", rate, max(st.Seconds, 1))
}

func (r *scenarioRun) stopLoad() {
	if r.load != nil {
		r.load()
		r.load = nil
	}
	r.loadWg.Wait()
}

// fill writes count keys as fast as eight clients can.
func (r *scenarioRun) fill(ctx context.Context, st Step) (string, error) {
	count := max(st.Count, 1)
	start := time.Now()
	var next, failed atomic.Int64
	var wg sync.WaitGroup
	cl, err := r.g().kvClient()
	if err != nil {
		return "", err
	}
	fctx, cancel := context.WithTimeout(ctx, timeout(st, 60*time.Second))
	defer cancel()
	for range 8 {
		wg.Go(func() {
			for {
				i := next.Add(1) - 1
				if i >= int64(count) || fctx.Err() != nil {
					return
				}
				if _, err := cl.Put(fctx, fmt.Sprintf("fill-%05d", i), []byte(fmt.Sprintf("value %d", i))); err != nil {
					failed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	if n := failed.Load(); n > 0 {
		return "", fmt.Errorf("%d of %d writes failed", n, count)
	}
	return fmt.Sprintf("wrote %d keys in %.1f s", count, time.Since(start).Seconds()), nil
}

// wait blocks until a condition holds.
func (r *scenarioRun) wait(ctx context.Context, st Step) (string, error) {
	wctx, cancel := context.WithTimeout(ctx, timeout(st, 30*time.Second))
	defer cancel()
	allowed := func(id raft.NodeID) (bool, error) {
		among, err := r.resolveAll(st.Among)
		if err != nil {
			return false, err
		}
		except, err := r.resolveAll(st.Except)
		if err != nil {
			return false, err
		}
		return (len(among) == 0 || slices.Contains(among, id)) && !slices.Contains(except, id), nil
	}
	var node raft.NodeID
	if st.Node != "" {
		id, err := r.resolve(st.Node)
		if err != nil {
			return "", err
		}
		node = id
	}
	statusOf := func(cv *ClusterView, id raft.NodeID) *NodeStatus {
		for _, n := range cv.Nodes {
			if raft.NodeID(n.ID) == id && n.Reachable {
				return n.Status
			}
		}
		return nil
	}
	start := time.Now()
	var last string
	for {
		cv := r.g().freshView(wctx)
		switch st.Until {
		case "leader":
			if cv.Leader != 0 {
				ok, err := allowed(raft.NodeID(cv.Leader))
				if err != nil {
					return "", err
				}
				if ok {
					r.bind(st, raft.NodeID(cv.Leader))
					return fmt.Sprintf("%v leads term %d (after %.1f s)", raft.NodeID(cv.Leader), cv.Term, time.Since(start).Seconds()), nil
				}
				last = fmt.Sprintf("%v leads, which does not count", raft.NodeID(cv.Leader))
			} else {
				last = "no leader"
			}
		case "caught_up":
			// One node, or (with no node) every node that answers.
			lead := statusOf(cv, raft.NodeID(cv.Leader))
			if lead == nil {
				last = "no leader"
				break
			}
			behind := []string{}
			for _, n := range cv.Nodes {
				if (node != raft.None && raft.NodeID(n.ID) != node) || (node == raft.None && !n.Reachable) {
					continue
				}
				if s := statusOf(cv, raft.NodeID(n.ID)); s == nil || s.Applied < lead.Commit {
					applied := "?"
					if s != nil {
						applied = fmt.Sprint(s.Applied)
					}
					behind = append(behind, fmt.Sprintf("%v applied %s of %d", raft.NodeID(n.ID), applied, lead.Commit))
				}
			}
			if len(behind) == 0 {
				who := "every running node"
				if node != raft.None {
					who = node.String()
				}
				return fmt.Sprintf("%s has applied index %d, the leader's commit index", who, lead.Commit), nil
			}
			last = strings.Join(behind, ", ")
		case "term_above":
			m, ok := r.marks[st.Mark]
			if !ok {
				return "", fmt.Errorf("no mark %q", st.Mark)
			}
			by := max(st.By, 1)
			if s := statusOf(cv, node); s != nil {
				if s.Term >= m.term+by {
					return fmt.Sprintf("%v is at term %d, %d above the cluster's term %d", node, s.Term, s.Term-m.term, m.term), nil
				}
				last = fmt.Sprintf("%v is at term %d", node, s.Term)
			}
		case "snapshot":
			target := node
			if target == raft.None {
				target = raft.NodeID(cv.Leader)
			}
			if s := statusOf(cv, target); s != nil && s.SnapshotIndex > 0 {
				return fmt.Sprintf("%v holds a snapshot up to index %d", target, s.SnapshotIndex), nil
			}
		case "role":
			if s := statusOf(cv, node); s != nil && s.Role == st.Role {
				return fmt.Sprintf("%v is %s", node, st.Role), nil
			}
		}
		if !sleepCtx(wctx, 50*time.Millisecond) {
			if last == "" {
				last = "nothing"
			}
			return "", fmt.Errorf("timed out waiting for %s (last seen: %s)", st.Until, last)
		}
	}
}

// expect checks the step's predicates against the cluster now.
func (r *scenarioRun) expect(st Step) (string, error) {
	cv := r.g().view()
	var checks, fails []string
	var node raft.NodeID
	var ns *NodeStatus
	if st.Node != "" {
		id, err := r.resolve(st.Node)
		if err != nil {
			return "", err
		}
		node = id
		for _, n := range cv.Nodes {
			if raft.NodeID(n.ID) == id {
				ns = n.Status
			}
		}
		if ns == nil {
			return "", fmt.Errorf("%v has not reported its status", id)
		}
	}
	m, hasMark := r.marks[st.Mark]
	if (st.LeaderChanged != nil || st.TermChanged != nil) && !hasMark {
		return "", fmt.Errorf("leader_changed and term_changed need a mark")
	}
	check := func(ok bool, what string) {
		if ok {
			checks = append(checks, what)
		} else {
			fails = append(fails, what)
		}
	}
	if st.LeaderChanged != nil {
		changed := raft.NodeID(cv.Leader) != m.leader
		check(changed == *st.LeaderChanged, fmt.Sprintf("leader changed: %v (was %v, now %v)", changed, m.leader, raft.NodeID(cv.Leader)))
	}
	if st.TermChanged != nil {
		term, was, who := cv.Term, m.term, "the cluster's"
		if ns != nil {
			term, was, who = ns.Term, m.terms[node], node.String()+"'s"
		}
		changed := term != was
		check(changed == *st.TermChanged, fmt.Sprintf("%s term changed: %v (was %d, now %d)", who, changed, was, term))
	}
	if st.Role != "" {
		if ns == nil {
			return "", errors.New("role needs a node")
		}
		check(ns.Role == st.Role, fmt.Sprintf("%v is %s (want %s)", node, ns.Role, st.Role))
	}
	if st.SnapshotInstalled != nil {
		if ns == nil {
			return "", errors.New("snapshot_installed needs a node")
		}
		got := ns.SnapshotsInstalled > 0
		check(got == *st.SnapshotInstalled, fmt.Sprintf("%v installed a snapshot: %v", node, got))
	}
	if st.Leader != "" {
		want, err := r.resolve(st.Leader)
		if err != nil {
			return "", err
		}
		check(raft.NodeID(cv.Leader) == want, fmt.Sprintf("%v leads (want %v)", raft.NodeID(cv.Leader), want))
	}
	if len(fails) > 0 {
		return "", errors.New(strings.Join(fails, "; "))
	}
	return strings.Join(checks, "; "), nil
}
