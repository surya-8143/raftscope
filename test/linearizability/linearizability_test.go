package linearizability

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/surya-8143/raftscope/internal/kv"
)

const (
	defaultDuration = 10 * time.Second
	// settleTimeout bounds the end of a run: healing the cluster, the
	// operations still in flight, and the final reads.
	settleTimeout = 30 * time.Second
	checkTimeout  = 2 * time.Minute
	failuresDir   = "failures"
)

// TestLinearizability runs the clients and the chaos against fresh
// clusters and checks every history.
func TestLinearizability(t *testing.T) {
	runs := numRuns()
	seed := *seedFlag
	if seed == 0 {
		seed = rand.Uint64() >> 16
	}
	par := parallelRuns()
	t.Logf("%d runs of %v: %d nodes, %d clients, %d keys, %d runs at a time, seeds %d to %d",
		runs, *durFlag, *nodesFlag, *clientsF, *keysFlag, par, seed, seed+uint64(runs)-1)
	sem := make(chan struct{}, par)
	var passed atomic.Int32
	t.Cleanup(func() { t.Logf("%d/%d runs linearizable", passed.Load(), runs) })
	for i := range runs {
		s := seed + uint64(i)
		t.Run(fmt.Sprintf("seed=%d", s), func(t *testing.T) {
			t.Parallel()
			sem <- struct{}{}
			defer func() { <-sem }()
			runOnce(t, s)
			if !t.Failed() {
				passed.Add(1)
			}
		})
	}
}

// history records the operations of a run, with times in nanoseconds
// since the run began.
type history struct {
	epoch  time.Time
	mu     sync.Mutex
	ops    []porcupine.Operation
	notes  []porcupine.Annotation
	procs  atomic.Int32
	values atomic.Int64
}

// pending is the return time of an operation whose outcome is unknown;
// operations() replaces it with a time after every other operation.
const pending = -1

func newHistory() *history { return &history{epoch: time.Now()} }

func (h *history) now() int64 { return int64(time.Since(h.epoch)) }

// newProc returns a fresh porcupine client ID. A client that gives up on
// a write continues as a new process, as in Jepsen, so that every process
// has one operation open at a time.
func (h *history) newProc() int { return int(h.procs.Add(1)) - 1 }

func (h *history) newValue() string { return fmt.Sprint(h.values.Add(1)) }

func (h *history) add(proc int, in kvInput, out kvOutput, call, ret int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, porcupine.Operation{ClientId: proc, Input: in, Call: call, Output: out, Return: ret})
}

func (h *history) annotate(a porcupine.Annotation) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.notes = append(h.notes, a)
}

func (h *history) operations() []porcupine.Operation {
	h.mu.Lock()
	defer h.mu.Unlock()
	end := int64(0)
	for _, op := range h.ops {
		end = max(end, op.Call, op.Return)
	}
	ops := slices.Clone(h.ops)
	for i := range ops {
		if ops[i].Return == pending {
			ops[i].Return = end + 1
		}
	}
	return ops
}

func (h *history) annotations() []porcupine.Annotation {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.notes)
}

// recent remembers the values recently seen for each key, so that a CAS
// often expects the right one.
type recent struct {
	mu   sync.Mutex
	vals map[string][]string
}

func (r *recent) see(key, v string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	vs := append(r.vals[key], v)
	r.vals[key] = vs[max(0, len(vs)-5):]
}

func (r *recent) expect(rng *rand.Rand, key string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	vs := r.vals[key]
	switch {
	case len(vs) == 0:
		return "0"
	case rng.IntN(10) < 7:
		return vs[len(vs)-1]
	}
	return vs[rng.IntN(len(vs))]
}

// run is one run: a cluster, its history and what was seen.
type run struct {
	t    *testing.T
	seed uint64
	desc string
	c    *cluster
	h    *history
	seen recent
	keys []string

	mu      sync.Mutex
	counts  map[string]int // operations by kind and outcome
	errs    map[string]int // errors that ended operations
	badErrs []string       // errors no correct cluster returns
}

func (r *run) count(what string) {
	r.mu.Lock()
	r.counts[what]++
	r.mu.Unlock()
}

func runOnce(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 0))
	snapEvery := []int{20, 100, 1000}[rng.IntN(3)]
	// Without CheckQuorum a cut-off leader keeps believing it leads until
	// it hears from the new one, which is the hardest case for reads.
	preVote, checkQuorum := rng.IntN(4) != 0, rng.IntN(2) == 0
	desc := fmt.Sprintf("seed %d: snapshot every %d entries, prevote %v, checkquorum %v", seed, snapEvery, preVote, checkQuorum)
	t.Log(desc)

	began := time.Now()
	c := startCluster(t, *nodesFlag, []string{
		"--snapshot-every", fmt.Sprint(snapEvery),
		fmt.Sprintf("--prevote=%v", preVote),
		fmt.Sprintf("--checkquorum=%v", checkQuorum),
	})
	r := &run{t: t, seed: seed, desc: desc, c: c, h: newHistory(),
		seen:   recent{vals: map[string][]string{}},
		counts: map[string]int{}, errs: map[string]int{}}
	for i := range *keysFlag {
		r.keys = append(r.keys, fmt.Sprintf("k%d", i))
	}

	// Clients issue operations until issueCtx ends. An operation keeps
	// retrying until opCtx ends, which leaves it time to finish once the
	// cluster is whole again.
	issueCtx, stopIssuing := context.WithTimeout(context.Background(), *durFlag)
	defer stopIssuing()
	opCtx, cancelOps := context.WithTimeout(context.Background(), *durFlag+settleTimeout)
	defer cancelOps()
	var clients sync.WaitGroup
	for w := range *clientsF {
		clients.Go(func() { r.client(issueCtx, opCtx, rand.New(rand.NewPCG(seed, uint64(1+w)))) })
	}

	ch := newChaos(c, r.h, rand.New(rand.NewPCG(seed, 1<<32)))
	if *noChaos {
		<-issueCtx.Done()
	} else {
		ch.run(issueCtx)
	}
	chaosEnd := r.h.now()
	var problems []string
	if err := ch.healAll(settleTimeout); err != nil {
		problems = append(problems, err.Error())
	}
	healed := r.h.now()
	clients.Wait()
	drained := r.h.now()
	problems = append(problems, r.converge(opCtx)...)
	converged := r.h.now()
	problems = append(problems, r.badErrs...)
	for _, a := range c.out.Alarms() {
		problems = append(problems, "node output: "+a)
	}

	ops := r.h.operations()
	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(kvModel, ops, checkTimeout)
	checked := time.Since(start)
	switch res {
	case porcupine.Illegal:
		problems = append(problems, "the history is not linearizable")
	case porcupine.Unknown:
		problems = append(problems, fmt.Sprintf("the checker gave up after %v", checkTimeout))
	}
	t.Logf("%d operations (%s), checked in %v; chaos: %s; %s", len(ops), r.describeCounts(), checked.Round(time.Millisecond), describeCounts(ch.counts), r.describeCluster())
	ms := func(ns int64) time.Duration { return time.Duration(ns).Round(time.Millisecond) }
	t.Logf("timing: started in %v, chaos %v, healed in %v, clients done %v later, converged in %v",
		r.h.epoch.Sub(began).Round(time.Millisecond), ms(chaosEnd), ms(healed-chaosEnd), ms(drained-healed), ms(converged-drained))
	if len(r.errs) > 0 {
		t.Logf("operations ended by: %s", describeCounts(r.errs))
	}
	if len(problems) > 0 {
		base := r.save(info, ch, problems)
		t.Errorf("%s\n%s\nhistory: %s.html, log: %s.log\nrerun: go test ./test/linearizability -run TestLinearizability -runs 1 -seed %d",
			desc, strings.Join(problems, "\n"), base, base, seed)
	}
}

// client issues random operations one at a time.
func (r *run) client(issueCtx, opCtx context.Context, rng *rand.Rand) {
	cl, err := kv.NewClient(r.c.endpoints(), kv.ClientOptions{AttemptTimeout: 500 * time.Millisecond})
	if err != nil {
		r.t.Error(err)
		return
	}
	defer cl.Close()
	proc := r.h.newProc()
	for issueCtx.Err() == nil {
		in := r.randomOp(rng)
		if rng.IntN(4) == 0 {
			// Send this one to whichever server is next, not to the
			// leader: a follower or a deposed leader must redirect it or
			// time out, never answer from its own, possibly stale, state.
			cl.ForgetLeader()
		}
		call := r.h.now()
		out, err := r.exec(opCtx, cl, in)
		ret := r.h.now()
		if err == nil {
			r.h.add(proc, in, out, call, ret)
			r.count(fmt.Sprintf("%v ok", in.Kind))
			continue
		}
		r.noteErr(err)
		if in.Kind == opGet {
			// A read that failed changed nothing: leave it out.
			r.count("get failed")
			continue
		}
		r.h.add(proc, in, kvOutput{Unknown: true}, call, pending)
		r.count(fmt.Sprintf("%v unknown", in.Kind))
		proc = r.h.newProc()
	}
}

func (k opKind) String() string {
	return [...]string{"get", "put", "delete", "cas"}[k]
}

func (r *run) randomOp(rng *rand.Rand) kvInput {
	key := r.keys[rng.IntN(len(r.keys))]
	switch n := rng.IntN(100); {
	case n < 40:
		return kvInput{Kind: opGet, Key: key}
	case n < 65:
		return kvInput{Kind: opPut, Key: key, Value: r.h.newValue()}
	case n < 75:
		return kvInput{Kind: opDelete, Key: key}
	case n < 80:
		return kvInput{Kind: opCAS, Key: key, ExpectAbsent: true, Value: r.h.newValue()}
	default:
		return kvInput{Kind: opCAS, Key: key, Expected: r.seen.expect(rng, key), Value: r.h.newValue()}
	}
}

func (r *run) exec(ctx context.Context, cl *kv.Client, in kvInput) (kvOutput, error) {
	switch in.Kind {
	case opGet:
		resp, err := cl.Get(ctx, in.Key)
		if err != nil {
			return kvOutput{}, err
		}
		if resp.GetFound() {
			r.seen.see(in.Key, string(resp.GetValue()))
		}
		return kvOutput{Found: resp.GetFound(), Value: string(resp.GetValue())}, nil
	case opPut:
		if _, err := cl.Put(ctx, in.Key, []byte(in.Value)); err != nil {
			return kvOutput{}, err
		}
		r.seen.see(in.Key, in.Value)
		return kvOutput{}, nil
	case opDelete:
		resp, err := cl.Delete(ctx, in.Key)
		if err != nil {
			return kvOutput{}, err
		}
		return kvOutput{Deleted: resp.GetDeleted()}, nil
	default:
		var expected []byte
		if !in.ExpectAbsent {
			expected = []byte(in.Expected)
		}
		resp, err := cl.CompareAndSwap(ctx, in.Key, expected, []byte(in.Value))
		if err != nil {
			return kvOutput{}, err
		}
		if resp.GetSwapped() {
			r.seen.see(in.Key, in.Value)
		}
		return kvOutput{Swapped: resp.GetSwapped(), Found: resp.GetFound(), Value: string(resp.GetCurrent())}, nil
	}
}

// noteErr counts an error that ended an operation. Running out of time
// is expected under chaos; anything else is a bug.
func (r *run) noteErr(err error) {
	what := "timed out"
	ok := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
	if !ok {
		st := status.Convert(err)
		what = fmt.Sprintf("%v: %s", st.Code(), st.Message())
		ok = st.Code() == codes.DeadlineExceeded
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs[what]++
	if !ok && len(r.badErrs) < 10 {
		r.badErrs = append(r.badErrs, "unexpected error: "+what)
	}
}

// converge reads every key once more with a linearizable read, recorded in
// the history, then checks that every node holds the same values once it
// has applied everything.
func (r *run) converge(ctx context.Context) []string {
	cl, err := kv.NewClient(r.c.endpoints(), kv.ClientOptions{AttemptTimeout: 500 * time.Millisecond})
	if err != nil {
		return []string{err.Error()}
	}
	defer cl.Close()
	final := map[string]kvOutput{}
	for _, key := range r.keys {
		proc := r.h.newProc()
		in := kvInput{Kind: opGet, Key: key}
		call := r.h.now()
		out, err := r.exec(ctx, cl, in)
		if err != nil {
			return []string{fmt.Sprintf("final read of %s: %v", key, err)}
		}
		r.h.add(proc, in, out, call, r.h.now())
		final[key] = out
	}

	var last string
	for ctx.Err() == nil {
		if last = r.compareReplicas(ctx, cl, final); last == "" {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return []string{"replicas did not converge: " + last}
}

// compareReplicas returns "" if every node has applied the leader's
// commit index and holds the final values, or else what is different.
func (r *run) compareReplicas(ctx context.Context, cl *kv.Client, final map[string]kvOutput) string {
	sts := r.c.statuses()
	if len(sts) < len(r.c.ids) {
		return fmt.Sprintf("only %d of %d nodes answer", len(sts), len(r.c.ids))
	}
	lead, ok := r.c.leader()
	if !ok {
		return "no leader"
	}
	commit := sts[lead].GetCommit()
	for _, id := range r.c.ids {
		if a := sts[id].GetApplied(); a != commit {
			return fmt.Sprintf("%v applied %d of %d", id, a, commit)
		}
	}
	for _, id := range r.c.ids {
		for _, key := range r.keys {
			rctx, cancel := context.WithTimeout(ctx, time.Second)
			resp, err := cl.GetStale(rctx, r.c.addrs[id], key)
			cancel()
			if err != nil {
				return fmt.Sprintf("read %s on %v: %v", key, id, err)
			}
			got := kvOutput{Found: resp.GetFound(), Value: string(resp.GetValue())}
			if got != final[key] {
				return fmt.Sprintf("%v has %s = %s, the leader %s",
					id, key, describeValue(got.Found, got.Value), describeValue(final[key].Found, final[key].Value))
			}
		}
	}
	return ""
}

func (r *run) describeCounts() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return describeCounts(r.counts)
}

func describeCounts(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%d %s", m[k], k))
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ", ")
}

// describeCluster sums what the nodes report about their last process.
func (r *run) describeCluster() string {
	var term, taken, installed uint64
	for _, s := range r.c.statuses() {
		term = max(term, s.GetTerm())
		taken += s.GetSnapshotsTaken()
		installed += s.GetSnapshotsInstalled()
	}
	return fmt.Sprintf("final term %d, %d snapshots taken and %d installed since the last restarts", term, taken, installed)
}

// save writes the visualization and a log of the run to failures/ and
// returns their path without the extension.
func (r *run) save(info porcupine.LinearizationInfo, ch *chaos, problems []string) string {
	if err := os.MkdirAll(failuresDir, 0o755); err != nil {
		r.t.Log(err)
	}
	base := filepath.Join(failuresDir, fmt.Sprintf("%s-seed%d", time.Now().Format("20060102-150405"), r.seed))
	info.AddAnnotations(r.h.annotations())
	if err := porcupine.VisualizePath(kvModel, info, base+".html"); err != nil {
		r.t.Logf("visualization: %v", err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\nproblems:\n  %s\n\noperations: %s\n", r.desc, strings.Join(problems, "\n  "), r.describeCounts())
	fmt.Fprintf(&b, "\nchaos (%s):\n  %s\n", describeCounts(ch.counts), strings.Join(ch.events, "\n  "))
	if data, err := os.ReadFile(r.c.out.Path()); err == nil {
		fmt.Fprintf(&b, "\nnode output:\n%s", data)
	}
	if err := os.WriteFile(base+".log", []byte(b.String()), 0o644); err != nil {
		r.t.Log(err)
	}
	return base
}
