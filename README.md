# RaftScope

**A replicated key-value database built on Raft consensus, written from scratch in Go, with a live visual chaos lab in the browser.**

> Status: under construction. Done so far: Phase 0 (setup), Phase 1 (the pure Raft core with leader election and log replication, plus the deterministic simulator), Phase 2 (a crash-safe write-ahead log and crash recovery), Phase 3 (snapshots, log compaction and chunked snapshot transfer) and Phase 4 (the key-value service over gRPC, with linearizable ReadIndex reads, exactly-once writes and a CLI). See [docs/PLAN.md](docs/PLAN.md) for the full plan.

## What it is

- **Raft from scratch**: leader election, log replication, persistence, snapshots, PreVote, CheckQuorum, ReadIndex, leadership transfer and membership changes. No Raft library is used.
- **Pure consensus core**: the Raft state machine has no goroutines, clocks, network or disk, so it can be tested deterministically.
- **Verified**: a deterministic simulator checks Raft's safety invariants after every step, and Porcupine checks linearizability under randomized fault injection.
- **Chaos lab**: a React dashboard shows elections, replication and commits live, and lets you crash nodes, partition the network and add latency or packet loss.

## Layout

| Path | Contents |
|---|---|
| `cmd/raftscope` | single binary: `node`, `gateway`, `cluster`, `kv`, `bench` |
| `proto/`, `gen/` | protobuf definitions (Raft peer and KV services) and the generated Go code |
| `internal/raft` | the pure Raft core |
| `internal/sim` | deterministic simulator and invariant checker |
| `internal/storage` | segmented write-ahead log, atomic hard state file and snapshot files |
| `internal/node` | the driver loop: core + storage + transport + state machine |
| `internal/transport` | Raft messages over gRPC streams |
| `internal/kv` | key-value state machine with client sessions, the KV gRPC service and the client library |
| `internal/supervisor` | runs a local cluster of node processes |
| `test/integration` | multi-node tests over real gRPC |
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

## Running a cluster

```powershell
.\bin\raftscope.exe cluster --nodes 5 --fresh     # nodes n1..n5 on 127.0.0.1:9001..9005, data in .\data
```

In another terminal:

```powershell
.\bin\raftscope.exe kv put greeting hello          # OK (n3, term 1, index 2)
.\bin\raftscope.exe kv get greeting                # linearizable read on the leader
.\bin\raftscope.exe kv get greeting --stale-from 127.0.0.1:9002   # local read on one node
.\bin\raftscope.exe kv cas greeting hello hi       # compare-and-swap
.\bin\raftscope.exe kv del greeting
```

The client finds the leader by itself and retries through leader changes. To watch a failover, find the leader in the cluster's log (`role changed ... role=leader`), type `kill <id>` into the cluster window (or `Stop-Process -Id <pid>`), and write again with `-v` to see the retries; `start <id>` brings the node back and it catches up. Writes carry a client session (client ID and sequence number), so a retried write executes exactly once.

Each node can also be started by hand:

```powershell
.\bin\raftscope.exe node --id 1 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 --data-dir data\n1
```

## Testing the consensus core

The simulator runs whole clusters in one goroutine on a fake clock. A seed decides every message delay, drop, duplicate, partition and crash, and an invariant checker verifies Raft's safety properties after every step. Crashes can strike while a node is persisting, losing writes that were not yet fsynced. Linearizable reads are issued on every node that believes it leads, and each answered read is checked against everything committed before it was issued. Most seeds also compact their logs into snapshots, so lagging and restarted nodes catch up through chunked snapshot transfers, and crashes can hit while a received snapshot is being saved. Every tenth seed also mirrors each node onto the real on-disk storage and checks that recovery returns exactly the state that was made durable.

```powershell
go test -race ./internal/raft/... ./internal/sim/...                    # unit and scenario tests
go test -race ./test/integration                                       # 3- and 5-node clusters over gRPC
go test ./internal/sim -run TestRandomizedSim -seeds=1000               # 1000 randomized runs
go test ./internal/sim -run TestRandomizedSim -seed=42 -simtrace        # replay one seed with a full trace
```

## License

MIT, see [LICENSE](LICENSE).
