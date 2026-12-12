package sim

import (
	"bytes"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/surya-8143/raftscope/internal/raft"
)

var (
	flagSeeds = flag.Int("seeds", 100, "number of seeds TestRandomizedSim runs")
	flagSeed  = flag.Uint64("seed", 0, "run TestRandomizedSim for this seed only (replay)")
	flagTrace = flag.Bool("simtrace", false, "with -seed, log every message and state change")
	flagTicks = flag.Int("ticks", 3000, "ticks of chaos per TestRandomizedSim seed")
	flagDisk  = flag.Int("disk-every", 10, "mirror every Nth seed onto real on-disk storage (0: never)")
)

// TestRandomizedSim runs many randomized executions. Each seed picks a
// cluster size, a network fault model and a schedule of proposals, reads,
// partitions, one-way link failures, crashes and restarts, leadership
// transfers, PreVote and CheckQuorum toggles and, on half the seeds,
// membership changes (spare servers join, members are promoted and
// removed). The checker verifies safety after every step; at the end the
// faults are healed and the cluster must commit a new entry on every
// member (liveness).
//
//	go test ./internal/sim -run TestRandomizedSim -seeds=1000
//	go test ./internal/sim -run TestRandomizedSim -seed=42 -simtrace
func TestRandomizedSim(t *testing.T) {
	seeds := make([]uint64, 0, *flagSeeds)
	if *flagSeed != 0 {
		seeds = append(seeds, *flagSeed)
	} else {
		for s := 1; s <= *flagSeeds; s++ {
			seeds = append(seeds, uint64(s))
		}
	}

	var trace func(string, ...any)
	if *flagTrace && len(seeds) == 1 {
		trace = t.Logf
	}

	var (
		mu       sync.Mutex
		failures []string
		stats    runStats
		wg       sync.WaitGroup
		work     = make(chan uint64)
	)
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range work {
				dir := ""
				if *flagDisk > 0 && seed%uint64(*flagDisk) == 0 {
					var err error
					if dir, err = os.MkdirTemp("", "raftsim-"); err != nil {
						panic(err)
					}
				}
				st, err := runRandomized(seed, *flagTicks, trace, dir)
				if dir != "" {
					os.RemoveAll(dir)
				}
				mu.Lock()
				stats.add(st)
				if err != nil {
					failures = append(failures, fmt.Sprintf("%v\n  replay: go test ./internal/sim -run TestRandomizedSim -seed=%d -simtrace", err, seed))
				}
				mu.Unlock()
			}
		}()
	}
	for _, s := range seeds {
		work <- s
	}
	close(work)
	wg.Wait()

	t.Logf("%d seeds: %d ticks, %d leaders elected, %d entries committed, %d crashes (%d while persisting), %d partitions, %d snapshots taken, %d installed (%d interrupted by a crash), %d of %d reads confirmed, %d leadership transfers started, %d membership changes committed, %d runs on disk",
		len(seeds), stats.ticks, stats.leaders, stats.committed, stats.crashes, stats.midReady, stats.partitions,
		stats.snapshots, stats.installs, stats.installCrashes, stats.readsServed, stats.reads, stats.transfers, stats.confChanges, stats.disk)
	for i, f := range failures {
		if i == 5 {
			t.Errorf("... and %d more failing seeds", len(failures)-5)
			break
		}
		t.Error(f)
	}
}

type runStats struct {
	ticks, leaders, committed, crashes, midReady, partitions, disk int
	snapshots, installs, installCrashes, reads, readsServed        int
	transfers, confChanges                                         int
}

func (s *runStats) add(o runStats) {
	s.ticks += o.ticks
	s.leaders += o.leaders
	s.committed += o.committed
	s.crashes += o.crashes
	s.partitions += o.partitions
	s.midReady += o.midReady
	s.disk += o.disk
	s.snapshots += o.snapshots
	s.installs += o.installs
	s.installCrashes += o.installCrashes
	s.reads += o.reads
	s.readsServed += o.readsServed
	s.transfers += o.transfers
	s.confChanges += o.confChanges
}

// randomConfChange picks a membership change that fits cs, among total
// servers: a non-member joins as a learner, a learner is promoted (or
// dropped), a voter is removed. Voters stay between 3 and 7.
func randomConfChange(rng *rand.Rand, cs raft.ConfState, total int) (raft.ConfChange, bool) {
	id := raft.NodeID(rng.IntN(total) + 1)
	switch {
	case slices.Contains(cs.Learners, id):
		if rng.IntN(3) == 0 {
			return raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: id}, true
		}
		if len(cs.Voters) < 7 {
			return raft.ConfChange{Type: raft.ConfAddVoter, NodeID: id}, true
		}
	case slices.Contains(cs.Voters, id):
		if len(cs.Voters) > 3 {
			return raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: id}, true
		}
	default:
		return raft.ConfChange{Type: raft.ConfAddLearner, NodeID: id}, true
	}
	return raft.ConfChange{}, false
}

func randomNet(rng *rand.Rand) NetConfig {
	nc := NetConfig{
		MinDelay: rng.IntN(2),
	}
	nc.MaxDelay = nc.MinDelay + rng.IntN(6)
	if rng.IntN(3) > 0 {
		nc.DropRate = rng.Float64() * 0.2
		nc.DupRate = rng.Float64() * 0.05
	}
	// Long delays deliver messages from deposed leaders and old candidates
	// long after the fact, which is where subtle term-handling bugs show.
	if rng.IntN(2) == 0 {
		nc.LongDelayRate = rng.Float64() * 0.15
		nc.LongDelayMax = 20 + rng.IntN(150)
	}
	return nc
}

// runRandomized runs one seed. With diskDir set, every node's state is also
// written to real on-disk storage and restarts boot from it.
func runRandomized(seed uint64, ticks int, trace func(string, ...any), diskDir string) (runStats, error) {
	rng := rand.New(rand.NewPCG(seed, 0xc0ffee))
	n := []int{3, 3, 5, 5, 5, 7}[rng.IntN(6)]
	net := randomNet(rng)
	opts := Options{
		N:               n,
		Seed:            seed,
		Net:             &net,
		MaxInflightMsgs: []int{1, 1, 4, 64}[rng.IntN(4)],
		// Small messages force partial appends, which exercise more of the
		// follower logic than shipping the whole suffix at once.
		MaxSizePerMsg: []uint64{0, 24, 64, 256}[rng.IntN(4)],
		// Crashes in the middle of persisting lose unsynced writes.
		CrashMidReady: []float64{0, 0.0005, 0.002}[rng.IntN(3)],
		DiskDir:       diskDir,
		Trace:         trace,
	}
	// Most seeds compact their logs, some very often, so that lagging and
	// restarted nodes have to catch up through (chunked) snapshots.
	if every := []int{0, 5, 20, 100}[rng.IntN(4)]; every > 0 {
		opts.SnapshotEvery = every
		opts.SnapshotChunkSize = []uint64{256, 4 << 10, 0}[rng.IntN(3)]
		if opts.CrashMidReady > 0 {
			opts.CrashMidSnapshot = []float64{0.05, 0.2}[rng.IntN(2)]
		}
	}
	// Election rules and membership changes vary per seed too; the rules
	// are also toggled during the run.
	opts.PreVote = rng.IntN(2) == 0
	opts.CheckQuorum = rng.IntN(2) == 0
	membership := rng.IntN(2) == 0
	if membership {
		opts.Spares = 1 + rng.IntN(2)
	}
	total := n + opts.Spares
	c := New(opts)
	defer c.Close()
	var st runStats
	if diskDir != "" {
		st.disk = 1
	}
	randomID := func() raft.NodeID { return raft.NodeID(rng.IntN(total) + 1) }
	// randomLeader returns a node that believes it leads (deposed leaders
	// included), or None.
	randomLeader := func() raft.NodeID {
		var ls []raft.NodeID
		for _, id := range c.IDs() {
			if s, up := c.Status(id); up && s.State == raft.StateLeader {
				ls = append(ls, id)
			}
		}
		if len(ls) == 0 {
			return raft.None
		}
		return ls[rng.IntN(len(ls))]
	}
	var cmd uint64

	// Fault intensity varies per seed so that some runs are calm and some
	// are chaotic.
	chaos := 1 + rng.IntN(4)
	for i := 0; i < ticks && c.Err() == nil; i++ {
		// Proposals: every node that thinks it leads gets some.
		if rng.IntN(3) == 0 {
			for _, id := range c.IDs() {
				if s, up := c.Status(id); up && s.State == raft.StateLeader {
					for range 1 + rng.IntN(3) {
						cmd++
						c.Propose(id, Cmd(cmd))
					}
				}
			}
		}
		// Linearizable reads on every node that thinks it leads, deposed
		// leaders included; the checker validates each confirmed one.
		if rng.IntN(4) == 0 {
			for _, id := range c.IDs() {
				if s, up := c.Status(id); up && s.State == raft.StateLeader {
					for range 1 + rng.IntN(2) {
						if _, ok := c.ReadIndex(id); ok {
							st.reads++
						}
					}
				}
			}
		}
		switch a := rng.IntN(1000); {
		case a < 4*chaos:
			groups := [][]raft.NodeID{{}, {}}
			for _, id := range c.IDs() {
				g := rng.IntN(2)
				groups[g] = append(groups[g], id)
			}
			c.Partition(groups...)
			st.partitions++
		case a < 7*chaos:
			// Cut the current leader (and maybe one follower) off from the
			// rest: a new leader is elected while the old one keeps going.
			for _, id := range c.IDs() {
				if s, up := c.Status(id); up && s.State == raft.StateLeader {
					minority := []raft.NodeID{id}
					if other := randomID(); other != id && rng.IntN(2) == 0 {
						minority = append(minority, other)
					}
					c.Partition(minority)
					st.partitions++
					break
				}
			}
		case a < 10*chaos:
			c.Heal()
		case a < 13*chaos:
			id := randomID()
			if c.Up(id) {
				c.Crash(id)
				st.crashes++
			}
		case a < 17*chaos:
			c.Restart(randomID())
		case a < 18*chaos:
			c.Block(randomID(), randomID())
		case a < 19*chaos:
			c.Disconnect(randomID())
		case a < 20*chaos:
			c.Connect(randomID())
		case a < 21*chaos:
			nc := randomNet(rng)
			c.SetNet(nc)
		case a < 25*chaos:
			// A fast reboot brings a node back while the election it just
			// voted in is still running: it must remember its vote.
			id := randomID()
			if c.Up(id) {
				c.Crash(id)
				c.Restart(id)
				st.crashes++
			}
		case a < 27*chaos:
			if l := randomLeader(); l != raft.None && c.TransferLeadership(l, randomID()) == nil {
				st.transfers++
			}
		case a < 28*chaos:
			c.SetPreVote(rng.IntN(2) == 0)
		case a < 29*chaos:
			c.SetCheckQuorum(rng.IntN(2) == 0)
		case membership && a < 37*chaos:
			if l := randomLeader(); l != raft.None {
				s, _ := c.Status(l)
				if cc, ok := randomConfChange(rng, s.Conf, total); ok {
					c.ProposeConfChange(l, cc) // refused while a change is pending
				}
			}
		}
		c.Tick(1)
	}
	st.ticks = int(c.Now())
	st.midReady = c.MidReadyCrashes
	if err := c.Err(); err != nil {
		return st, err
	}

	// Liveness: once every fault is repaired, a majority must elect a
	// leader and commit a new entry promptly...
	c.Heal()
	c.SetNet(Reliable)
	c.SetCrashMidReady(0)
	// Members run. With PreVote and CheckQuorum both off, servers outside
	// the committed configuration are shut down, as an operator would
	// after removing them: a removed server that never learned of its
	// removal would otherwise depose the leader on every election timeout
	// (thesis §4.2.3). With either rule on they keep running, and must not
	// get in the way.
	shield := c.opts.PreVote || c.opts.CheckQuorum
	decommission := func() []raft.NodeID {
		cs := c.CommittedConf()
		members := append(slices.Clone(cs.Voters), cs.Learners...)
		for _, id := range c.IDs() {
			if shield || slices.Contains(members, id) {
				c.Restart(id)
			} else if c.Up(id) {
				c.Crash(id)
			}
		}
		return members
	}
	decommission()
	cmd++
	final := Cmd(cmd)
	// A new leader may first have to ship a long uncommitted suffix to a
	// majority, so the per-attempt budget grows with the longest log.
	var longest int64
	for _, id := range c.IDs() {
		if s, up := c.Status(id); up {
			longest = max(longest, int64(s.LastIndex))
		}
	}
	index, err := c.OneWithin(final, len(c.CommittedConf().Voters)/2+1, true, 1000+10*longest, 200+5*longest)
	if err != nil {
		return st, fmt.Errorf("seed %d: liveness after healing: %w:%s", seed, err, c.describe(c.IDs()))
	}
	// Any change still in the leader's log came before the final entry, so
	// it has committed too: these are the members.
	members := decommission()
	// ...and every member must eventually catch up. With tiny messages and
	// stop-and-wait replication a lagging node needs one round trip per
	// entry, so the budget scales with the log length.
	caughtUp := func() bool {
		for _, id := range members {
			if c.AppliedIndex(id) < index {
				return false
			}
		}
		return true
	}
	if !c.RunUntil(2000+10*int(index), caughtUp) {
		if err := c.Err(); err != nil {
			return st, err
		}
		return st, fmt.Errorf("seed %d: not every member caught up to index %d after healing:%s", seed, index, c.describe(members))
	}
	// A read at the leader must be answered, and reflect the final entry.
	for _, id := range members {
		if s, _ := c.Status(id); s.State != raft.StateLeader {
			continue
		}
		ctx, ok := c.ReadIndex(id)
		if !ok {
			continue
		}
		answered := func() bool { _, ok := c.ReadResult(ctx); return ok }
		if !c.RunUntil(1000, answered) {
			if err := c.Err(); err != nil {
				return st, err
			}
			return st, fmt.Errorf("seed %d: read at leader %v not answered after healing", seed, id)
		}
		if got, _ := c.ReadResult(ctx); got < index {
			return st, fmt.Errorf("seed %d: read at %v answered at index %d, before the final entry %d", seed, id, got, index)
		}
	}
	// Every member must hold the same applied log up to that index.
	for i := uint64(1); i <= index; i++ {
		var ref raft.Entry
		for j, id := range members {
			e, ok := c.Applied(id, i)
			if !ok {
				return st, fmt.Errorf("seed %d: %v did not apply index %d", seed, id, i)
			}
			if j == 0 {
				ref = e
			} else if e.Term != ref.Term || !bytes.Equal(e.Data, ref.Data) {
				return st, fmt.Errorf("seed %d: nodes disagree at applied index %d", seed, i)
			}
		}
	}
	st.leaders = len(c.Leaders())
	st.committed = int(c.CommittedIndex())
	st.snapshots, st.installs, st.installCrashes = c.SnapshotsTaken, c.SnapshotsInstalled, c.MidReadySnapshotCrashes
	st.readsServed = c.ReadsServed()
	st.confChanges = c.check.confChanges
	return st, c.Err()
}

// TestDeterminism checks that a seed fully determines a run: two runs of
// the same seed produce the same trace, line for line. Without this, a
// failing seed could not be replayed.
func TestDeterminism(t *testing.T) {
	record := func(seed uint64) []string {
		var lines []string
		trace := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
		if _, err := runRandomized(seed, 500, trace, ""); err != nil {
			t.Fatal(err)
		}
		return lines
	}
	for _, seed := range []uint64{1, 2, 3} {
		a, b := record(seed), record(seed)
		if len(a) == 0 {
			t.Fatal("empty trace")
		}
		if len(a) != len(b) {
			t.Fatalf("seed %d: traces differ in length: %d vs %d", seed, len(a), len(b))
		}
		for i := range a {
			if a[i] != b[i] {
				t.Fatalf("seed %d: traces diverge at line %d:\n  %s\n  %s", seed, i, a[i], b[i])
			}
		}
	}
}
