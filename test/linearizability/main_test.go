// Package linearizability checks that RaftScope is linearizable under
// faults. Each run starts a fresh cluster of real `raftscope node`
// processes, has concurrent clients issue random Get, Put, Delete and
// CompareAndSwap requests while a chaos goroutine kills, restarts,
// partitions and slows down nodes, and then checks the recorded history
// with porcupine. A failed check leaves an HTML visualization of the
// history in failures/.
//
//	go test -race ./test/linearizability              # 3 runs
//	go test -race ./test/linearizability -long -timeout 180m   # 100 runs
package linearizability

import (
	"flag"
	"os"
	"runtime"
	"testing"

	"github.com/surya-8143/raftscope/internal/testbin"
)

var (
	long      = flag.Bool("long", false, "run the long suite: 100 runs instead of 3")
	runsFlag  = flag.Int("runs", 0, "number of runs (overrides -long)")
	seedFlag  = flag.Uint64("seed", 0, "seed of the first run; run i uses seed+i (default: random)")
	durFlag   = flag.Duration("duration", defaultDuration, "how long the clients and the chaos run in each run")
	nodesFlag = flag.Int("nodes", 5, "cluster size")
	clientsF  = flag.Int("clients", 10, "concurrent clients")
	keysFlag  = flag.Int("keys", 5, "number of keys the clients use")
	parallelF = flag.Int("parallel-runs", 0, "runs at the same time, each on its own cluster (default: 1 per 3 CPUs, at most 4)")
	noChaos   = flag.Bool("no-chaos", false, "run without faults (to compare)")
)

const (
	shortRuns = 3
	longRuns  = 100
)

func TestMain(m *testing.M) {
	flag.Parse()
	code := m.Run()
	testbin.Cleanup()
	os.Exit(code)
}

func numRuns() int {
	switch {
	case *runsFlag > 0:
		return *runsFlag
	case *long:
		return longRuns
	case testing.Short():
		return 1
	}
	return shortRuns
}

func parallelRuns() int {
	if *parallelF > 0 {
		return *parallelF
	}
	return max(1, min(4, runtime.NumCPU()/3))
}
