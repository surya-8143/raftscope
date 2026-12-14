package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/node"
	"github.com/surya-8143/raftscope/internal/raft"
)

// writeCostConfigs are the node configurations of docs/BENCHMARKS.md, the
// same as scripts/bench.ps1 sets with node flags.
var writeCostConfigs = []struct {
	name string
	tune func(*node.Config)
}{
	{"baseline", func(c *node.Config) { c.MaxInflightMsgs, c.NoProposalBatching, c.SyncCommit = 1, true, true }},
	{"batching", func(c *node.Config) { c.MaxInflightMsgs, c.SyncCommit = 1, true }},
	{"pipelining", func(c *node.Config) { c.SyncCommit = true }},
	{"lazy-commit", func(c *node.Config) {}},
	{"no-group-commit", func(c *node.Config) { c.InputsPerReady = 1 }},
}

// work sums the work counters of the running nodes.
type work struct {
	fsyncs, leaderFsyncs, leaderReadies, leaderAppends uint64
}

func (c *cluster) work(lead raft.NodeID) work {
	var w work
	for id := range c.nodes {
		s, ok := c.status(id)
		if !ok {
			continue
		}
		w.fsyncs += s.Fsyncs
		if id == lead {
			w.leaderFsyncs, w.leaderReadies, w.leaderAppends = s.Fsyncs, s.Readies, s.AppendsSent
		}
	}
	return w
}

// BenchmarkWriteCost measures the work one write costs under each
// configuration, with 64 concurrent writers on 5 in-process nodes that
// really fsync: fsyncs on all nodes, and the leader's fsyncs, Readies and
// AppendEntries sent. Unlike throughput, these counts hardly depend on
// how fast the disk happens to be at the moment. Run with a fixed count:
//
//	go test ./test/integration -run '^$' -bench WriteCost -benchtime 20000x
func BenchmarkWriteCost(b *testing.B) {
	const writers = 64
	value := make([]byte, 64)
	for _, cfg := range writeCostConfigs {
		b.Run(cfg.name, func(b *testing.B) {
			c := newCluster(b, 5, func(nc *node.Config) {
				nc.NoSync = false
				cfg.tune(nc)
			})
			lead := c.leader()
			clients := make([]*kv.Client, writers)
			for i := range clients {
				clients[i] = c.client()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			if _, err := clients[0].Put(ctx, "warmup", value); err != nil {
				b.Fatal(err)
			}
			before := c.work(lead)
			var next atomic.Int64
			var failed atomic.Int64
			var wg sync.WaitGroup
			b.ResetTimer()
			for i, cl := range clients {
				wg.Go(func() {
					for {
						n := next.Add(1)
						if n > int64(b.N) {
							return
						}
						if _, err := cl.Put(ctx, fmt.Sprintf("k%d-%d", i, n%1000), value); err != nil {
							failed.Add(1)
						}
					}
				})
			}
			wg.Wait()
			b.StopTimer()
			if failed.Load() > 0 {
				b.Fatalf("%d writes failed", failed.Load())
			}
			if l := c.leader(); l != lead {
				b.Fatalf("leadership moved from %v to %v during the run", lead, l)
			}
			after := c.work(lead)
			per := func(a, b0 uint64) float64 { return float64(a-b0) / float64(b.N) }
			b.ReportMetric(per(after.fsyncs, before.fsyncs), "fsyncs/write")
			b.ReportMetric(per(after.leaderFsyncs, before.leaderFsyncs), "leader-fsyncs/write")
			b.ReportMetric(per(after.leaderReadies, before.leaderReadies), "leader-readies/write")
			b.ReportMetric(per(after.leaderAppends, before.leaderAppends), "appends/write")
		})
	}
}
