# RaftScope

**A replicated key-value database built on Raft consensus, written from scratch in Go, with a live visual chaos lab in the browser.**

![A five-node cluster in the dashboard: the leader is killed, the followers time out and elect a new leader, writes continue, and the old leader rejoins as a follower and catches up](docs/media/demo.gif)

*The leader is killed with clocks running 5x slower: followers time out and send vote requests, a new leader takes over, writes keep committing, and the old leader comes back as a follower and catches up.*

## What it is

- **Raft from scratch**, no consensus library: leader election, log replication, crash-safe persistence, snapshots with chunked InstallSnapshot, PreVote, CheckQuorum, linearizable ReadIndex reads, leadership transfer, and single-server membership changes with learners.
- **A pure consensus core**: the Raft state machine has no goroutines, clocks, network or disk, so a simulator can run whole clusters deterministically from a seed.
- **A key-value service** over gRPC: put, get, delete and compare-and-swap, exactly-once writes through client sessions, linearizable or stale reads.
- **Verified two ways**: a deterministic simulator checks Raft's safety invariants after every step of thousands of randomized fault schedules, and [Porcupine](https://github.com/anishathalye/porcupine) checks that histories recorded against real node processes, under crashes, partitions and message loss, are linearizable.
- **A chaos lab in the browser**: watch elections and replication message by message, crash and wipe nodes, partition the network, slow down links and clocks, run guided scenarios, benchmark under faults, and replay recorded sessions.
- **One binary**: nodes, the local cluster supervisor, the gateway with the embedded dashboard, a KV client and a benchmark tool.

## Architecture

```mermaid
flowchart LR
    ui["React dashboard"] -- "REST + WebSocket" --> gw["gateway"]
    gw -- "Admin API, event streams" --> n1
    gw -- "KV API" --> n1
    cli["raftscope kv / bench"] -- "KV API (gRPC)" --> n1
    subgraph cluster["5 raftscope node processes"]
        n1["n1"] <--> n2["n2"]
        n1 <--> n3["n3"]
        n2 <--> n3
        n4["n4"] <--> n1
        n5["n5"] <--> n1
    end
    subgraph inside["inside each node"]
        direction TB
        drv["driver loop"] -- "Tick / Step / Propose" --> core["pure Raft core"]
        core -- "Ready" --> drv
        drv -- "1. persist (fsync)" --> wal[("WAL, snapshots")]
        drv -- "2. send" --> net["gRPC transport<br/>+ fault injection"]
        drv -- "3. apply" --> sm["KV state machine"]
    end
```

The gateway talks to every node (only n1 is drawn). [docs/DESIGN.md](docs/DESIGN.md) explains the decisions behind this shape and their trade-offs.

## Quick start

With Docker:

```sh
docker compose -f deploy/docker-compose.yml up --build
```

From source (Go 1.27+, Node 20.19+), on Windows:

```powershell
.\scripts\build.ps1                       # builds the web UI and bin\raftscope.exe with the UI embedded
.\bin\raftscope.exe cluster --fresh       # 5 nodes and the dashboard
```

On Linux or macOS: `make build`, then `bin/raftscope cluster --fresh`. Either way, open <http://localhost:8080>.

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
| `internal/gateway` | HTTP/WebSocket gateway: cluster status, event stream, chaos, KV, scenarios, benchmarks, recordings ([docs/API.md](docs/API.md)) |
| `internal/bench` | closed-loop benchmark with HDR histograms |
| `scenarios/` | the guided demos the gateway plays (JSON, embedded in the binary) |
| `test/integration` | multi-node tests over real gRPC |
| `test/linearizability` | Porcupine linearizability checks of real node processes under randomized faults |
| `web/` | React + TypeScript dashboard (Vite, Tailwind; charts and the cluster view are hand-written SVG) |
| `docs/` | plan, design, API, testing and benchmark docs |
| `scripts/` | PowerShell helpers for Windows (`build`, `test`, `gen`, `dev`, `bench`) |

## Development

```powershell
.\scripts\test.ps1              # go vet + go test -race ./...
.\scripts\test.ps1 -Web         # also typecheck, lint and build the web UI
.\scripts\dev.ps1               # the cluster plus the Vite dev server with hot reload
```

On Linux/macOS: `make test`, `make web-check`, `make sim`, `make lin`. CI (`.github/workflows/ci.yml`) runs go vet, staticcheck, the race-enabled tests, 200 simulator seeds, a short linearizability run, the web checks and a Docker build with a smoke test.

## Running a cluster

```powershell
.\bin\raftscope.exe cluster --fresh     # nodes n1..n5 on 127.0.0.1:9001..9005, data in .\data, gateway on :8080
```

This starts five node processes and the gateway, which serves the dashboard and its API at <http://localhost:8080>. The API can be used directly; [docs/API.md](docs/API.md) documents every endpoint and WebSocket message:

```powershell
curl.exe -X PUT --data-binary "hello" http://localhost:8080/api/kv/greeting
curl.exe http://localhost:8080/api/cluster
curl.exe -X POST http://localhost:8080/api/chaos/kill/leader
curl.exe -X POST http://localhost:8080/api/scenarios/1-leader-crash/play
```

### The dashboard

Open <http://localhost:8080> once the cluster is up. It has five pages:

![The cluster page: five nodes on a ring with the leader in green, heartbeat dots on the edges, the chaos panel on the right and every node's log below](docs/media/cluster.png)

| Page | What it shows |
|---|---|
| Cluster | The nodes on a ring, colored by role, each with its term and an election-timer ring. Dots travel along the edges for every message (append, heartbeat, vote request, vote reply, snapshot); blocked links are dashed red and dropped messages burst. Below: each node's log, aligned by index (entries colored by term, uncommitted ones faded, entries that conflict with the leader ringed in red), and a filterable event timeline. The side panel kills, restarts, wipes, adds and removes nodes, builds partitions, changes the clock speed (up to 100x slower), toggles PreVote and CheckQuorum and transfers leadership. Click an edge to block, drop, delay, duplicate or reorder messages on one link. |
| KV console | put, get, delete and compare-and-swap, sent through the cluster or pinned to one node, with linearizable or stale reads. Each request shows the node that served it and its latency. A key browser reads every node's own state machine and outlines the values that differ, so a partitioned minority falling behind is visible. |
| Benchmark | Runs the closed-loop benchmark with chosen clients, read ratio, value size and duration, and charts throughput and p50/p95/p99 latency every 0.5 s. Faults injected during the run are marked on the charts. |
| Scenarios | The guided demos below, with narration, pause, resume and single-step. |
| Replay | Lists the session recordings (or opens a file) and replays one: a timeline slider scrubs through it and the cluster view, logs and timeline re-render that moment. |

`.\scripts\dev.ps1` runs the cluster with the Vite dev server (hot reload, proxied to the gateway) for work on the dashboard.

### Scenarios and recordings

Five guided scenarios ship with the binary: a leader crash and re-election, a minority partition that cannot commit, Figure 8 of the Raft paper, a disruptive rejoin with PreVote off and on, and a wiped node catching up through a snapshot. Every session is recorded to `recordings\` as NDJSON, for replay. `raftscope gateway --peers ...` runs the gateway alone, for nodes started some other way.

### From the terminal

In another terminal:

```powershell
.\bin\raftscope.exe kv put greeting hello          # OK (n3, term 1, index 2)
.\bin\raftscope.exe kv get greeting                # linearizable read on the leader
.\bin\raftscope.exe kv get greeting --stale-from 127.0.0.1:9002   # local read on one node
.\bin\raftscope.exe kv cas greeting hello hi       # compare-and-swap
.\bin\raftscope.exe kv del greeting
```

The client finds the leader by itself and retries through leader changes. To watch a failover from the terminal, find the leader in the cluster's log (`role changed ... role=leader`), type `kill <id>` into the cluster window (or `Stop-Process -Id <pid>`), and write again with `-v` to see the retries; `start <id>` brings the node back and it catches up. Writes carry a client session (client ID and sequence number), so a retried write executes exactly once.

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

## Benchmarking

```powershell
.\bin\raftscope.exe bench --local 5 --clients 64 --duration 20s
```

`raftscope bench` runs closed-loop clients (linearizable reads and writes through the log) against a cluster, and records latencies in HDR histograms. With `--local N` it starts a fresh N-node cluster of its own and removes it afterwards; without it, it targets `--endpoints`. Each run also measures how fast fsync is right before and after it, because on some machines that changes by itself. `.\scripts\bench.ps1` runs the full matrix of [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

On a laptop with an NVMe SSD, 5 local nodes that fsync every write served about 8,000 writes/s to 64 clients, with a p99 latency of about 15 ms, when the disk was in its fast state. The most important optimization is group commit (one fsync covers every input that is waiting); without it the same cluster served 929 writes/s. Proposal batching, pipelining and lazy commit records changed throughput by less than the spread between runs there, and lowered latency somewhat. [docs/BENCHMARKS.md](docs/BENCHMARKS.md) has the tables, the method and how to reproduce them.

## How correctness is checked

Correctness is checked at four layers: unit tests, a deterministic simulator of the Raft core, integration tests over real gRPC, and linearizability checks of real node processes. [docs/TESTING.md](docs/TESTING.md) explains each layer, the invariants, and the bugs that were planted on purpose to check that the tests catch them.

**The simulator** runs whole clusters in one goroutine on a fake clock. A seed decides every message delay, drop, duplicate, partition and crash. After every step, an invariant checker verifies Raft's safety properties:

- election safety, log matching, leader completeness and state machine safety;
- durable terms and votes;
- linearizable ReadIndex reads;
- single-server membership changes.

Seeds also vary the faults and features:

- Crashes strike while a node is persisting, losing writes that were not yet fsynced.
- Logs are compacted into snapshots and sent to lagging nodes in chunks.
- PreVote and CheckQuorum are switched on and off.
- The leadership is transferred.
- On half of the seeds, servers join and leave.

Every tenth seed also runs on the real on-disk storage. A dedicated test replays the membership bug Ongaro reported in 2015.

**The linearizability harness** starts five real `raftscope node` processes, with fsync on. For 10 seconds, ten clients issue random `Get`, `Put`, `Delete` and `CompareAndSwap` operations. Meanwhile, a chaos goroutine:

- kills and restarts nodes, the leader included;
- partitions the network;
- slows down clocks and links;
- drops, duplicates and reorders messages;
- moves the leadership around.

Then everything is healed. The harness checks that all replicas hold the same values, and [Porcupine](https://github.com/anishathalye/porcupine) checks that the recorded history is linearizable. A failed run leaves an HTML visualization of the history, with the faults on the same timeline, in `test/linearizability/failures/`.

```powershell
go test -race ./...                                                     # unit, simulator, integration and 3 linearizability runs
go test -race ./internal/sim -run TestRandomizedSim -seeds=1000         # 1000 randomized simulator runs
go test ./internal/sim -run TestRandomizedSim -seed=42 -simtrace        # replay one seed with a full trace
go test -race ./test/linearizability -long -timeout 180m                # 100 linearizability runs
```

The last full verification, on 2026-12-14: 2,000 simulator seeds passed (6 million ticks, 61,844 crashes, 73,310 partitions, 4,837 membership changes), and 100 of 100 linearizability runs were linearizable (109,001 operations under 507 process kills, 213 partitions, 252 lossy links and 186 leadership transfers).

## Documentation

| Document | What it covers |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | key decisions and their trade-offs: pure core, Ready ordering, ReadIndex vs lease reads, PreVote and CheckQuorum, membership changes, snapshots, storage, transport |
| [docs/TESTING.md](docs/TESTING.md) | the test layers, the invariants, the planted bugs, and the dashboard checklist |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | measured throughput and latency, work per write, and how to reproduce them |
| [docs/API.md](docs/API.md) | the gateway's REST and WebSocket API |
| [docs/PLAN.md](docs/PLAN.md) | the build plan, phase by phase |

## License

MIT, see [LICENSE](LICENSE).
