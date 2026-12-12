package linearizability

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	adminv1 "github.com/surya-8143/raftscope/gen/admin/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

// linkFault degrades every message a node sends.
type linkFault struct {
	delayMs, jitterMs  uint32
	drop, dup, reorder float64
}

func (f linkFault) String() string {
	var parts []string
	if f.delayMs+f.jitterMs > 0 {
		parts = append(parts, fmt.Sprintf("delay %d+%dms", f.delayMs, f.jitterMs))
	}
	for _, p := range []struct {
		name string
		pct  float64
	}{{"drop", f.drop}, {"dup", f.dup}, {"reorder", f.reorder}} {
		if p.pct > 0 {
			parts = append(parts, fmt.Sprintf("%s %.0f%%", p.name, p.pct))
		}
	}
	return strings.Join(parts, ", ")
}

// span is a fault that is in effect from start until it is undone.
type span struct {
	start int64
	desc  string
}

// chaos injects faults into a cluster: it kills and restarts node
// processes, partitions the network, makes links slow and lossy, slows
// nodes' clocks down and moves the leadership around. It keeps the faults
// it means to be in effect, so that a restarted node gets the network
// rules again.
type chaos struct {
	c *cluster
	h *history
	r *rand.Rand

	side     map[raft.NodeID]int // partition side of each node; nil when whole
	faults   map[raft.NodeID]linkFault
	dilation map[raft.NodeID]uint32

	// Open fault spans, shown in the visualization: per node ("down",
	// "slow", "lossy") and for the network.
	spans  map[string]span
	events []string
	counts map[string]int
}

func newChaos(c *cluster, h *history, r *rand.Rand) *chaos {
	return &chaos{c: c, h: h, r: r,
		faults:   map[raft.NodeID]linkFault{},
		dilation: map[raft.NodeID]uint32{},
		spans:    map[string]span{},
		counts:   map[string]int{},
	}
}

func (ch *chaos) logf(format string, args ...any) {
	t := time.Duration(ch.h.now())
	ch.events = append(ch.events, fmt.Sprintf("%8.3fs  %s", t.Seconds(), fmt.Sprintf(format, args...)))
}

// event records a point in time in the visualization.
func (ch *chaos) event(desc string) {
	ch.logf("%s", desc)
	ch.h.annotate(porcupine.Annotation{Tag: "chaos", Start: ch.h.now(), Description: desc})
}

func (ch *chaos) open(tag, kind, desc string) {
	ch.close(tag, kind)
	ch.spans[tag+"/"+kind] = span{start: ch.h.now(), desc: desc}
	ch.logf("%s: %s", tag, desc)
}

func (ch *chaos) close(tag, kind string) {
	key := tag + "/" + kind
	s, ok := ch.spans[key]
	if !ok {
		return
	}
	delete(ch.spans, key)
	ch.h.annotate(porcupine.Annotation{Tag: tag, Start: s.start, End: ch.h.now(), Description: s.desc,
		BackgroundColor: map[string]string{"down": "#f4b6b6", "slow": "#f6e3a8", "lossy": "#d9c6f2", "partition": "#b9d7f2"}[kind]})
}

// run injects a fault every 100–700 ms until ctx ends.
func (ch *chaos) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(100+ch.r.IntN(600)) * time.Millisecond):
		}
		ch.step()
	}
}

func (ch *chaos) split() (live, dead []raft.NodeID) {
	for _, id := range ch.c.ids {
		if ch.c.running(id) {
			live = append(live, id)
		} else {
			dead = append(dead, id)
		}
	}
	return live, dead
}

func (ch *chaos) pick(ids []raft.NodeID) raft.NodeID { return ids[ch.r.IntN(len(ids))] }

func (ch *chaos) step() {
	live, dead := ch.split()
	type action struct {
		weight int
		do     func()
	}
	var actions []action
	add := func(w int, f func()) { actions = append(actions, action{w, f}) }
	// Up to three of five nodes may be down at once: the cluster then has
	// no majority and must wait.
	if len(live) > 2 {
		add(3, func() { ch.kill(ch.pick(live), "") })
		add(2, func() {
			if lead, ok := ch.c.leader(); ok {
				ch.kill(lead, " (the leader)")
			}
		})
	}
	if len(dead) > 0 {
		add(3*len(dead), func() { ch.restart(ch.pick(dead)) })
	}
	if ch.side == nil {
		add(2, ch.partition)
		add(1, ch.isolateLeader)
	} else {
		add(3, ch.healNetwork)
	}
	if len(live) > 0 {
		add(1, func() { ch.slow(ch.pick(live)) })
		add(2, func() { ch.degrade(ch.pick(live)) })
	}
	if slowed := sortedKeys(ch.dilation); len(slowed) > 0 {
		add(2, func() { ch.unslow(ch.pick(slowed)) })
	}
	if degraded := sortedKeys(ch.faults); len(degraded) > 0 {
		add(2, func() { ch.restore(ch.pick(degraded)) })
	}
	if len(live) > 1 {
		add(2, func() { ch.transfer(live) })
	}

	total := 0
	for _, a := range actions {
		total += a.weight
	}
	n := ch.r.IntN(total)
	for _, a := range actions {
		if n < a.weight {
			a.do()
			return
		}
		n -= a.weight
	}
}

func sortedKeys[V any](m map[raft.NodeID]V) []raft.NodeID {
	ids := make([]raft.NodeID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// kill stops a node process at once (SIGKILL / TerminateProcess). The
// node's link faults and clock dilation die with the process.
func (ch *chaos) kill(id raft.NodeID, note string) {
	if err := ch.c.sup.Kill(id); err != nil {
		ch.logf("kill %v: %v", id, err)
		return
	}
	ch.counts["kills"]++
	delete(ch.faults, id)
	delete(ch.dilation, id)
	ch.close(id.String(), "lossy")
	ch.close(id.String(), "slow")
	ch.open(id.String(), "down", "killed"+note)
}

func (ch *chaos) restart(id raft.NodeID) {
	if err := ch.c.start(id); err != nil {
		ch.logf("restart %v: %v", id, err)
		return
	}
	ch.close(id.String(), "down")
	ch.counts["restarts"]++
	ch.logf("%v restarted", id)
	if ch.side != nil {
		ch.applyRules(id)
	}
}

// rules are the link rules node id should have.
func (ch *chaos) rules(id raft.NodeID) []*adminv1.LinkRule {
	f := ch.faults[id]
	var out []*adminv1.LinkRule
	for _, p := range ch.c.ids {
		if p == id {
			continue
		}
		cut := ch.side != nil && ch.side[id] != ch.side[p]
		if !cut && f == (linkFault{}) {
			continue
		}
		out = append(out, &adminv1.LinkRule{
			Peer: uint64(p), Block: cut, BlockIn: cut,
			DelayMs: f.delayMs, JitterMs: f.jitterMs,
			DropPercent: f.drop, DuplicatePercent: f.dup, ReorderPercent: f.reorder,
		})
	}
	return out
}

func (ch *chaos) applyRules(id raft.NodeID) {
	if !ch.c.running(id) {
		return
	}
	if err := ch.c.setRules(id, ch.rules(id)); err != nil {
		ch.logf("set rules on %v: %v", id, err)
	}
}

func (ch *chaos) setPartition(side map[raft.NodeID]int, desc string) {
	ch.side = side
	ch.counts["partitions"]++
	ch.open("network", "partition", desc)
	for _, id := range ch.c.ids {
		ch.applyRules(id)
	}
}

func describeSides(side map[raft.NodeID]int, ids []raft.NodeID) string {
	var a, b []string
	for _, id := range ids {
		if side[id] == 1 {
			a = append(a, id.String())
		} else {
			b = append(b, id.String())
		}
	}
	return fmt.Sprintf("partition {%s} | {%s}", strings.Join(a, ","), strings.Join(b, ","))
}

// partition cuts one or two nodes off from the rest.
func (ch *chaos) partition() {
	ids := slices.Clone(ch.c.ids)
	ch.r.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	side := map[raft.NodeID]int{}
	for _, id := range ids[:1+ch.r.IntN(max(1, len(ids)/2))] {
		side[id] = 1
	}
	ch.setPartition(side, describeSides(side, ch.c.ids))
}

// isolateLeader cuts the leader off, leaving it to believe it leads until
// it notices (with CheckQuorum) or forever (without).
func (ch *chaos) isolateLeader() {
	lead, ok := ch.c.leader()
	if !ok {
		return
	}
	side := map[raft.NodeID]int{lead: 1}
	ch.setPartition(side, describeSides(side, ch.c.ids)+" (the leader alone)")
}

func (ch *chaos) healNetwork() {
	ch.side = nil
	ch.close("network", "partition")
	ch.logf("network healed")
	for _, id := range ch.c.ids {
		ch.applyRules(id)
	}
}

// slow makes a node's clock run 2–10 times slower: its election timer and
// heartbeats lag behind the others'.
func (ch *chaos) slow(id raft.NodeID) {
	d := uint32(2 + ch.r.IntN(9))
	if err := ch.c.setDilation(id, d); err != nil {
		ch.logf("slow %v: %v", id, err)
		return
	}
	ch.counts["slowdowns"]++
	ch.dilation[id] = d
	ch.open(id.String(), "slow", fmt.Sprintf("clock ×%d slower", d))
}

func (ch *chaos) unslow(id raft.NodeID) {
	delete(ch.dilation, id)
	ch.close(id.String(), "slow")
	if err := ch.c.setDilation(id, 1); err != nil {
		ch.logf("unslow %v: %v", id, err)
	}
}

// degrade makes every message a node sends slow, lossy, duplicated or
// reordered.
func (ch *chaos) degrade(id raft.NodeID) {
	f := linkFault{}
	for f == (linkFault{}) {
		if ch.r.IntN(2) == 0 {
			f.delayMs, f.jitterMs = uint32(ch.r.IntN(40)), uint32(ch.r.IntN(40))
		}
		if ch.r.IntN(2) == 0 {
			f.drop = float64(5 + ch.r.IntN(26))
		}
		if ch.r.IntN(3) == 0 {
			f.dup = float64(5 + ch.r.IntN(16))
		}
		if ch.r.IntN(3) == 0 {
			f.reorder = float64(5 + ch.r.IntN(26))
		}
	}
	ch.faults[id] = f
	ch.counts["lossy links"]++
	ch.open(id.String(), "lossy", f.String())
	ch.applyRules(id)
}

func (ch *chaos) restore(id raft.NodeID) {
	delete(ch.faults, id)
	ch.close(id.String(), "lossy")
	ch.applyRules(id)
}

func (ch *chaos) transfer(live []raft.NodeID) {
	lead, ok := ch.c.leader()
	if !ok {
		return
	}
	others := slices.DeleteFunc(slices.Clone(live), func(id raft.NodeID) bool { return id == lead })
	if len(others) == 0 {
		return
	}
	target := ch.pick(others)
	ch.counts["transfers"]++
	ch.event(fmt.Sprintf("transfer %v → %v", lead, target))
	if err := ch.c.transfer(lead, target); err != nil {
		ch.logf("transfer: %v", err)
	}
}

// healAll undoes every fault: it restarts the dead nodes and clears every
// node's link rules and clock dilation, retrying until each node has
// acknowledged.
func (ch *chaos) healAll(timeout time.Duration) error {
	ch.side = nil
	clear(ch.faults)
	clear(ch.dilation)
	ch.logf("healing everything")
	deadline := time.Now().Add(timeout)
	for _, id := range ch.c.ids {
		for {
			err := ch.c.start(id)
			if err == nil {
				err = ch.c.setRules(id, nil)
			}
			if err == nil {
				err = ch.c.setDilation(id, 1)
			}
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("heal %v: %w", id, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	keys := make([]string, 0, len(ch.spans))
	for k := range ch.spans {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, cmp.Compare)
	for _, k := range keys {
		tag, kind, _ := strings.Cut(k, "/")
		ch.close(tag, kind)
	}
	ch.logf("healed")
	return nil
}
