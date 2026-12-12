# RaftScope

**A replicated key-value database built on Raft consensus, written from scratch in Go, with a live visual chaos lab in the browser.**

> Status: under construction. Done so far: Phase 0 (setup), Phase 1 (the pure Raft core with leader election and log replication, plus the deterministic simulator), Phase 2 (a crash-safe write-ahead log and crash recovery), Phase 3 (snapshots, log compaction and chunked snapshot transfer), Phase 4 (the key-value service over gRPC, with linearizable ReadIndex reads, exactly-once writes and a CLI) and Phase 5 (PreVote, CheckQuorum, leadership transfer, single-server membership changes with learners, the Admin service with an event stream, and fault injection on every link). See [docs/PLAN.md](docs/PLAN.md) for the full plan.

## What it is

- **Raft from scratch**: leader election, log replication, persistence, snapshots, PreVote, CheckQuorum, ReadIndex, leadership transfer and membership changes. No Raft library is used.
- **Pure consensus core**: the Raft state machine has no goroutines, clocks, network or disk, so it can be tested deterministically.
- **Verified**: a deterministic simulator checks Raft's safety invariants after every step, and Porcupine checks linearizability under randomized fault injection.
- **Chaos lab**: a React dashboard shows elections, replication and commits live, and lets you crash nodes, partition the network and add latency or packet loss.

## Layout

| Path | Contents |
|---|---|
| `cmd/raftscope` | single binary: `node`, `gateway`, `cluster`, `kv`, `bench` |
| `proto/`, `gen/` | protobuf definitions (Raft peer, KV and Admin services) and the generated Go code |
| `internal/raft` | the pure Raft core |
| `internal/sim` | deterministic simulator and invariant checker |
| `internal/storage` | segmented write-ahead log, atomic hard state file and snapshot files |
| `internal/node` | the driver loop: core + storage + transport + state machine |
| `internal/transport` | Raft messages over gRPC streams, with per-link fault injection (block, one-way block, drop, delay and jitter, duplicate, reorder) |
| `internal/events` | typed node events and a non-blocking emitter that counts what slow subscribers miss |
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

The cluster window also takes commands that go through each node's Admin service:

| Command | What it does |
|---|---|
| `status` | each node's process, role, term, commit index and configuration |
| `add` | starts a new node and adds it: as a learner first, promoted to voter once it has caught up |
| `remove <id>` | removes a node from the configuration, then stops it |
| `transfer <id>` | hands leadership to another voter |
| `isolate <id>`, `heal` | cut a node off from all others with link rules, and undo it |
| `prevote on\|off`, `checkquorum on\|off` | toggle the election rules on every node at runtime |
| `slow <1-100>` | stretch every tick to watch elections in slow motion |

Each node can also be started by hand. PreVote and CheckQuorum are on by default (`--prevote=false` and `--checkquorum=false` turn them off). A node that joins a running cluster starts with `--join` and is then added through the leader's Admin service:

```powershell
.\bin\raftscope.exe node --id 1 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 --data-dir data\n1
.\bin\raftscope.exe node --id 4 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003,4=127.0.0.1:9004 --join
```

A new cluster starts from a committed first log entry that names the initial voters and their addresses, written by every initial node on its first start. A joining node has no such entry: it learns the configuration history from the leader's log or snapshot. Data directories from before Phase 5 lack this entry: such clusters still run, but to add nodes, start a new cluster with `--fresh`.

## Testing the consensus core

The simulator runs whole clusters in one goroutine on a fake clock. A seed decides every message delay, drop, duplicate, partition and crash, and an invariant checker verifies Raft's safety properties after every step. Crashes can strike while a node is persisting, losing writes that were not yet fsynced. Linearizable reads are issued on every node that believes it leads, and each answered read is checked against everything committed before it was issued. Most seeds also compact their logs into snapshots, so lagging and restarted nodes catch up through chunked snapshot transfers, and crashes can hit while a received snapshot is being saved. Every tenth seed also mirrors each node onto the real on-disk storage and checks that recovery returns exactly the state that was made durable. Seeds also switch PreVote and CheckQuorum on and off, transfer leadership, and on half of the seeds add spare servers as learners, promote them and remove members. The checker then also verifies that every leader is a voter of its own configuration and that a leader changes the configuration only one server at a time, after committing an entry of its own term. A dedicated test replays the membership bug Ongaro reported in 2015 and shows that this rule prevents it.

```powershell
go test -race ./internal/raft/... ./internal/sim/...                    # unit and scenario tests
go test -race ./test/integration                                       # 3- and 5-node clusters over gRPC, Admin service included
go test ./internal/sim -run TestRandomizedSim -seeds=1000               # 1000 randomized runs
go test ./internal/sim -run TestRandomizedSim -seed=42 -simtrace        # replay one seed with a full trace
```

## License

MIT, see [LICENSE](LICENSE).
