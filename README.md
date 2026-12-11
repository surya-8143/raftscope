# RaftScope

**A replicated key-value database built on Raft consensus, written from scratch in Go, with a live visual chaos lab in the browser.**

> Status: under construction. See [docs/PLAN.md](docs/PLAN.md) for the build plan and phase progress.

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

## License

MIT, see [LICENSE](LICENSE).
