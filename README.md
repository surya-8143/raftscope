# RaftScope

**A replicated key-value database built on Raft consensus, written from scratch in Go, with a live visual chaos lab in the browser.**

> Status: under construction. Done so far: Phase 0 (setup), Phase 1 (the pure Raft core with leader election and log replication, plus the deterministic simulator), Phase 2 (a crash-safe write-ahead log and crash recovery) and Phase 3 (snapshots, log compaction and chunked snapshot transfer). See [docs/PLAN.md](docs/PLAN.md) for the full plan.

## What it is

- **Raft from scratch**: leader election, log replication, persistence, snapshots, PreVote, CheckQuorum, ReadIndex, leadership transfer and membership changes. No Raft library is used.
- **Pure consensus core**: the Raft state machine has no goroutines, clocks, network or disk, so it can be tested deterministically.
- **Verified**: a deterministic simulator checks Raft's safety invariants after every step, and Porcupine checks linearizability under randomized fault injection.
- **Chaos lab**: a React dashboard shows elections, replication and commits live, and lets you crash nodes, partition the network and add latency or packet loss.

## Layout

| Path | Contents |
|---|---|
| `cmd/raftscope` | single binary: `node`, `gateway`, `cluster`, `kv`, `bench` |
| `internal/raft` | the pure Raft core |
| `internal/sim` | deterministic simulator and invariant checker |
| `internal/storage` | segmented write-ahead log, atomic hard state file and snapshot files |
| `web/` | React + TypeScript dashboard |
| `docs/` | plan, design, API, testing and benchmark docs |
| `scripts/` | PowerShell helpers for Windows (`build`, `test`, `gen`, `dev`) |

## Building (work in progress)

Requirements: Go 1.27+, Node 20.19+.

```powershell
.\scripts\build.ps1      # builds the web UI and bin\raftscope.exe
.\scripts\test.ps1       # go vet + go test -race ./...
```

On Linux/macOS, use `make build` and `make test`.

## Testing the consensus core

The simulator runs whole clusters in one goroutine on a fake clock. A seed decides every message delay, drop, duplicate, partition and crash, and an invariant checker verifies Raft's safety properties after every step. Crashes can strike while a node is persisting, losing writes that were not yet fsynced. Most seeds also compact their logs into snapshots, so lagging and restarted nodes catch up through chunked snapshot transfers, and crashes can hit while a received snapshot is being saved. Every tenth seed also mirrors each node onto the real on-disk storage and checks that recovery returns exactly the state that was made durable.

```powershell
go test -race ./internal/raft/... ./internal/sim/...                    # unit and scenario tests
go test ./internal/sim -run TestRandomizedSim -seeds=1000               # 1000 randomized runs
go test ./internal/sim -run TestRandomizedSim -seed=42 -simtrace        # replay one seed with a full trace
```

## License

MIT, see [LICENSE](LICENSE).
