# RaftScope: a distributed key-value database with a live visual chaos lab

> **How to use this file:** save it as `PLAN.md` in an empty project folder (for example `D:\FSF`). Open Claude Code in that folder and say: *"Build the project described in PLAN.md, one phase at a time. Commit after each phase and tell me when it's done."* For the next phase, start a new chat and say *"Continue PLAN.md from the next unfinished phase"*.

## Context
A final-year CSE student needs a full-stack project for their resume that stands out. Most students build CRUD apps, so this project covers distributed systems, OS, networking, data structures and full stack in one.

**RaftScope** is a replicated key-value database built on the **Raft consensus algorithm, written from scratch in Go**. It comes with a **React dashboard** where you can watch the cluster live: leader elections, log replication and commits. From the same dashboard you can crash nodes, cut the network between them, add packet loss and latency, and see that the data stays consistent. Correctness is checked with **deterministic simulation testing** and **Porcupine linearizability checking**, the same techniques used for real databases.

Constraints: everything must be free and open source. There is no deadline, so build it properly. The user will **not** write code. Claude Code builds the whole project from this plan.

Environment, checked on 2026-12-11: Windows 11, project root `D:\FSF` (empty, not a git repo yet). Installed: Node v20.20.2, npm 10.8.2, git 2.52 (git user.name `surya-8143`), Docker 29.6 and WSL2. Go was missing, and a `winget install GoLang.Go` was started on 2026-12-11. Phase 0 first runs `go version` and installs Go only if it is still missing.

## Rules for the implementer (Claude Code)
- **Do not use an existing Raft library** (hashicorp/raft, etcd/raft and similar). Write consensus from scratch; that is the point of the project.
- Spec: the Raft paper (extended version, Ongaro & Ousterhout), Figure 2, which gives the exact rules. Use Ongaro's PhD thesis for PreVote, CheckQuorum, ReadIndex, leadership transfer and membership changes.
- Work **one phase at a time**. Make one git commit per phase, after its acceptance checks pass. Never push or create a GitHub repo without asking the user.
- Run every Go test with `-race`. Never put fabricated numbers in the README or resume bullets: only use results measured by the benchmark tool.
- Keep the Raft core **pure**: no goroutines, no clocks, no network and no disk inside `internal/raft`. A driver feeds it ticks and messages. This is what makes deterministic testing possible.
- Windows-first: provide PowerShell scripts in `scripts/`, and a Makefile for Linux/CI.

## Tech stack (all free and open source)
| Layer | Choice |
|---|---|
| Consensus + storage + server | Go 1.2x, stdlib `log/slog`, `google.golang.org/grpc` + protobuf (codegen with `buf`; generated code committed) |
| CLI | `github.com/spf13/cobra` |
| Browser realtime | `github.com/coder/websocket` |
| Correctness | `github.com/anishathalye/porcupine` (linearizability checker) |
| Benchmarks | `github.com/HdrHistogram/hdrhistogram-go`; optional Prometheus `/metrics` |
| Frontend | React + TypeScript + Vite, Tailwind CSS, Zustand (state), React Router, Recharts (charts), SVG + `requestAnimationFrame` for the cluster animation |
| Packaging | Built UI embedded in the Go binary via `go:embed` (one binary), multi-stage Dockerfile, docker-compose |
| CI | GitHub Actions (free for public repos) |

## Architecture
```
Browser (React) ──HTTP/WS──► Gateway (:8080) ──gRPC──► Node n1..n5 (:9001..9005)
                               │  supervisor: starts and kills node processes
                               │  aggregates event streams, recorder, scenarios, bench
Node process = gRPC server { RaftPeer, KV, Admin } + Driver + Raft core + WAL + KV state machine
```
- **Raft core** (`internal/raft`), in the style of etcd's "Ready" pattern: `Tick()`, `Step(msg)`, `Propose(cmd)`, `ReadIndex(ctx)`, `Ready()`, which returns the hard state and entries to persist, messages to send, committed entries to apply, a snapshot to install and events. Then `Advance()`.
- **Driver** (`internal/node`): a single goroutine loop that ticks, receives messages and steps the core. It handles Ready in this order: **persist (fsync) → send → apply**.
- **Timing**: tick = 10 ms, heartbeat = 5 ticks, election timeout randomized in [15, 30] ticks. A runtime **time-dilation** setting (1x to 100x slower) stretches the tick so people can watch elections in slow motion.
- **Fault-injecting transport** (`internal/transport`): per-peer link rules for block, one-way block, drop %, delay + jitter, duplicate % and reorder. Partitions are built from these rules, so no root or iptables is needed and it works on Windows.
- **Events**: the core and driver emit typed events, for example StateChange, TermChange, VoteReq/Resp, AppendSent/Resp, Heartbeat (coalesced at 1x speed), CommitAdvance, Apply, Snapshot taken/installed, MsgDropped, Crash/Restart and ClientReq/Resp. Events go through a non-blocking buffered emitter, and overflow is counted. `Admin.StreamEvents` (a gRPC server stream) exposes them. The gateway subscribes to each node, stamps a global sequence number and fans out over WebSocket. Every 250 ms the gateway also sends a full status snapshot of each node: role, term, votedFor, commit and applied index, log tail, and nextIndex/matchIndex per peer.

## Repository layout (root = `D:\FSF`)
```
cmd/raftscope/            main.go: subcommands node | gateway | cluster | kv | bench
proto/{raft,kv,admin}/v1/ .proto files;  gen/  generated Go code
internal/raft/            core: types.go, raft.go, election.go, replication.go, snapshot.go,
                          readindex.go, membership.go, transfer.go, progress.go, *_test.go
internal/sim/             deterministic simulator: seeded RNG network, fake clock, crash/restart, invariant checker
internal/storage/         segmented WAL (len|crc32|type|payload), hardstate (temp+fsync+rename), snapshot files
internal/node/            driver loop wiring core + storage + transport + state machine
internal/transport/       gRPC peer transport + fault injector
internal/kv/              state machine (map + client session dedup table), Snapshot/Restore, KV gRPC service
internal/events/          event types + emitter
internal/gateway/         REST + WS API, supervisor, aggregator, recorder (NDJSON), scenario runner, bench runner, embedded UI
internal/bench/           closed-loop load generator, HDR histograms
test/integration/         multi-node tests over real gRPC
test/linearizability/     Porcupine chaos tests (short mode for CI, -long flag for deep runs)
scenarios/*.json          guided demo scripts
web/                      React app (src/pages, src/components, src/store, src/api/types.ts)
deploy/                   Dockerfile, docker-compose.yml
docs/                     PLAN.md (copy of this plan), DESIGN.md, API.md, TESTING.md, BENCHMARKS.md, RESUME.md
scripts/                  dev.ps1, build.ps1, test.ps1, gen.ps1
.github/workflows/ci.yml, Makefile, README.md, LICENSE (MIT)
```

## Phases and acceptance criteria

### Phase 0: Setup
- Run `go version`. If Go is missing, install it with `winget install --id GoLang.Go -e`. In the current shell, add `C:\Program Files\Go\bin` and `%USERPROFILE%\go\bin` to `$env:Path`.
- `go install` buf, protoc-gen-go and protoc-gen-go-grpc (buf compiles protos without protoc).
- `git init`, `.gitignore`, MIT LICENSE. `go mod init github.com/<GitHub username>/raftscope`. Ask the user once to confirm the username (git user.name is `surya-8143`), and use plain `raftscope` if they have no GitHub account.
- Scaffold `web/` with Vite (react-ts) + Tailwind. Add a CI skeleton and a README stub. Copy this plan to `docs/PLAN.md`.
- **Accept**: `go build ./...` and `npm --prefix web run build` both succeed.

### Phase 1: Raft core: election and replication (pure, in memory)
- Implement Figure 2: terms, votedFor, RequestVote with the log up-to-date check, AppendEntries consistency check, conflict truncation, commit rule (count replicas **only for entries from the current term**; Figure 8), fast log backtracking (conflictTerm/conflictIndex), per-peer progress (nextIndex/matchIndex).
- Build `internal/sim`: N cores in one goroutine. A seeded RNG decides message delivery order, drops, delays, partitions and crash/restart. An **invariant checker** runs after every step:
  - at most one leader per term
  - Log Matching
  - Leader Completeness
  - State Machine Safety (no two nodes apply different commands at the same index)
  - commitIndex never decreases
  A failing run prints its seed so it can be replayed.
- Tests: InitialElection, ReElection, ManyElections, BasicAgree, FailAgree, FailNoAgree, ConcurrentStarts, Rejoin, Backup, RPCCount, Figure8Unreliable, plus `TestRandomizedSim` with a `-seeds` flag.
- **Accept**: `go test -race ./internal/raft/... ./internal/sim/...` passes. `TestRandomizedSim -seeds=1000` passes.

### Phase 2: Persistence and crash recovery
- WAL: segmented files with CRC32 per record and fsync on commit of each Ready. At recovery, truncate a torn tail.
- HardState: written atomically (write temp file, fsync, rename).
- The sim models crashes that lose un-fsynced data.
- Tests: Persist1/2/3, Figure8 with crashes, torn write, bad CRC, recovery after reboot.
- **Accept**: all tests pass, and the randomized sim with crashes enabled passes 1000 seeds.

### Phase 3: Snapshots and log compaction
- The state machine provides `Snapshot()` and `Restore()`. Compaction triggers on a configurable entry-count threshold. The leader sends a chunked `InstallSnapshot` when a follower's nextIndex is below the leader's first log index.
- Tests: SnapshotBasic, SnapshotInstall, SnapshotInstallCrash, SnapshotInstallUnreliable, restart from snapshot + WAL.
- **Accept**: tests pass, and the sim with snapshots enabled passes 1000 seeds.

### Phase 4: KV service over the network
- gRPC transport, `raftscope node`, and `raftscope cluster --nodes 5` (local supervisor, no UI yet).
- KV operations: Put, Get, Delete, CAS. Exactly-once semantics through client sessions (clientID + sequence number dedup table, which is included in snapshots). Leader redirect (NotLeader + leader hint). **Linearizable reads via ReadIndex**, plus an optional stale read served by a follower (for the UI demo).
- CLI client: `raftscope kv put|get|del|cas`.
- **Accept**: integration tests over 3 and 5 real gRPC nodes pass. Manual check: kill the leader process, the CLI retries, and the write succeeds on the new leader.

### Phase 5: Production features and fault injection
- **PreVote** and **CheckQuorum** (both can be toggled at runtime), **leadership transfer** (TimeoutNow), and **membership change** (one server at a time, new nodes join as non-voting learners until they catch up).
- Admin service: GetStatus, StreamEvents, SetLinkRules, SetConfig (time dilation, PreVote, CheckQuorum), TransferLeadership, AddNode, RemoveNode, Crash.
- Tests:
  - a node rejoining after a partition disrupts the leader with PreVote off, and does not with PreVote on
  - a leader cut off from the majority steps down with CheckQuorum
  - transfer completes
  - add and remove a node under load
- **Accept**: all of the above pass.

### Phase 6: Correctness verification
- Porcupine harness: about 10 concurrent clients run random Put/Get/CAS for about 10 s against a real 5-node cluster while a chaos goroutine randomly kills, restarts, partitions and slows down nodes. The harness records the history and checks linearizability. When a check fails, save a Porcupine HTML visualization to `test/linearizability/failures/`.
- Short mode (3 runs) runs in CI; `-long` mode runs 100 runs.
- Write `docs/TESTING.md`, which explains the invariants, the simulator and the linearizability checking.
- **Accept**: `-long` passes 100/100.

### Phase 7: Gateway
- REST endpoints: `/api/kv/*`, `/api/cluster` (status), `/api/chaos/*` (kill, restart, wipe, partition groups, link rules, heal all), `/api/config`, `/api/scenarios/*`, `/api/bench/*`, `/api/recordings/*`.
- WebSocket `/ws` streams events + status snapshots. The client sends `{type:"subscribe", speed}`.
- The supervisor starts and kills node processes with `os/exec`; Process.Kill works on Windows. The gateway reconnects event streams after a node restarts.
- Recorder: each session is saved as NDJSON for replay and export.
- Scenario runner: plays `scenarios/*.json`, a list of timed steps, each with an action + narration text. Ship 5 scenarios:
  1. Leader crash and re-election
  2. Minority partition cannot commit
  3. Figure 8 from the paper
  4. Disruptive rejoin with PreVote off vs on
  5. Wiped node catches up via snapshot
- `raftscope cluster` = gateway + 5 nodes + embedded UI at http://localhost:8080.
- Document every endpoint and message type in `docs/API.md`.

### Phase 8: Frontend (the showcase)
Pages and components:
1. **Cluster view** (home)
   - SVG ring of nodes, colored by role: follower = slate, candidate = amber, leader = emerald, down = red.
   - Each node shows a term badge and an **election-timer ring**.
   - **Animated message dots** travel along the edges, with a different color/shape for each message type (vote request, vote, append, heartbeat).
   - Blocked links are drawn dashed red, and dropped messages "poof".
   - Side panel: **per-node log strips** (entries colored by term, commit/applied markers, divergent entries highlighted).
   - Bottom: filterable **event timeline**.
2. **Chaos panel**
   - Kill / restart / wipe for each node.
   - Partition builder: assign nodes to groups A/B/C.
   - Click an edge to set drop %, delay or a one-way block.
   - Speed slider (time dilation), PreVote/CheckQuorum toggles, Transfer Leadership, Add/Remove node, and a "Heal all" button.
3. **KV console**: put/get/del/CAS. Shows which node served the request and its latency, and has a linearizable vs stale read toggle. A per-node key browser shows divergence during a partition.
4. **Benchmark page**
   - Configure clients, read ratio, value size and duration.
   - Live throughput + p50/p95/p99 latency charts, with chaos events marked on the chart (the gap in throughput during re-election is visible).
5. **Scenarios page**: guided demos with narration, play/pause/step.
6. **Replay page**: load a recording and scrub a timeline slider; the cluster view re-renders that moment.

Also:
- At 1x speed, coalesce heartbeats so the UI stays at 60 fps.
- Handle WebSocket reconnects.
- Dark theme, responsive down to tablet size.
- **Accept**: `npm run typecheck`, `npm run lint` and `npm run build` pass, and the manual checklist under Verification passes in the browser.

### Phase 9: Performance
- `raftscope bench` (also used by the UI): closed-loop clients with HDR histograms.
- Measure a baseline, then implement proposal **batching**, **pipelined AppendEntries** and **group fsync**, and measure again.
- Record before/after tables (with machine specs) in `docs/BENCHMARKS.md`. Optionally expose a Prometheus `/metrics` endpoint.

### Phase 10: Packaging, CI, docs
- Multi-stage Dockerfile: node build → go build with the UI embedded → small runtime image. `deploy/docker-compose.yml` runs the all-in-one cluster.
- CI:
  - `go vet`, staticcheck
  - `go test -race ./...`
  - sim with 200 seeds
  - short linearizability run
  - web typecheck/lint/build
  - docker build
- README:
  - a one-line pitch and a demo GIF (record it from the browser)
  - feature list and an architecture diagram (mermaid)
  - quick start (`raftscope cluster` or `docker compose up`)
  - how correctness is verified
  - benchmark summary
  - links to the docs
- `docs/DESIGN.md`: key decisions (pure core, Ready ordering, ReadIndex vs lease reads, PreVote/CheckQuorum, single-server membership change) and the trade-offs of each.
- `docs/RESUME.md`: 3 or 4 resume bullets plus interview talking points, filled with **measured** numbers only. Template: "Implemented Raft consensus from scratch in Go (leader election, log replication, snapshots, PreVote, ReadIndex, membership changes); verified with deterministic simulation (N seeds) and Porcupine linearizability checks under randomized fault injection; X ops/s at p99 Y ms on 5 nodes; built a React visualizer for live chaos experiments."
- Optional free hosting: one Docker container on any free host (for example the Oracle Cloud Always Free VM). The README GIF/video is the main showcase, so hosting is not required.

## Verification (end to end)
1. `go test -race ./...` passes.
2. `go test ./internal/sim -run TestRandomizedSim -seeds=2000` passes.
3. `go test ./test/linearizability -long` passes 100/100.
4. `npm --prefix web run typecheck`, `lint` and `build` pass.
5. `go run ./cmd/raftscope cluster --nodes 5`, then open http://localhost:8080 in the built-in browser and check:
   - [ ] a leader is elected within about 1 s
   - [ ] kill the leader: a new leader appears in under 1 s at 1x speed, and the animation shows the election
   - [ ] partition 2|3: writes to the minority fail or time out, and writes to the majority succeed
   - [ ] heal the partition: the logs converge in the UI
   - [ ] slow-motion (20x) makes individual vote and append messages visible
   - [ ] PreVote off vs on scenario: the difference is visible
   - [ ] after more writes than the snapshot threshold, wipe a node and restart it: it catches up through InstallSnapshot
   - [ ] a stale read on a partitioned follower returns old data, while a linearizable read does not
   - [ ] the benchmark page shows the throughput gap during leader failure
   - [ ] a recording replays correctly
6. `docker build -f deploy/Dockerfile .` and `docker compose -f deploy/docker-compose.yml up`: the same checklist passes at http://localhost:8080.
7. Take screenshots and a GIF for the README from the browser session.
