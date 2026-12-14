# Benchmarks

What RaftScope's write path costs, what three optimizations changed, and how
to reproduce every number here. All numbers were measured on one machine on
2026-12-14; none are estimates.

## Summary

- **Group commit is what makes the write path fast.** The driver takes every
  message, write and read that is waiting before it handles a Ready, so one
  fsync covers all of them. Turned off, a cluster of 5 nodes does 4.99 fsyncs
  per write instead of 0.24 to 0.38, and 64 writers get 929 writes/s instead
  of about 8,050.
- **Proposal batching, pipelining and lazy commit records made little
  difference to throughput on this machine.** With a fast disk, the best and
  worst of the four configurations are within 6% of each other on every
  workload, inside the spread between runs. What they changed:
  - Pipelining lowered the median write latency with 16 clients from
    5.64 ms to 4.57 ms.
  - Lazy commit records cut the leader's fsyncs per write by 14%
    (0.086 to 0.074) and the p99 latency with 16 clients from 8.18 ms to
    7.19 ms.
  - Batching changed nothing measurable: with one AppendEntries in flight,
    writes already pile up while the leader waits for an answer.
- **The disk's speed changes by itself.** On this laptop, fsync takes about
  0.5 ms at some times and about 1.7 to 2 ms at others, and every
  configuration then loses a third to three quarters of its throughput.
  The tables below only use runs where the disk was fast throughout.

## Machine

| | |
|---|---|
| CPU | Intel Core i5-1235U (10 cores, 12 threads), laptop |
| Memory | 16 GB |
| Disk | SK hynix BC711 NVMe SSD, NTFS |
| OS | Windows 11 Home |
| Go | 1.27.4 |

Each node is its own `raftscope node` process, and the 5 nodes, the clients
and the benchmark run on the same machine and talk over loopback. Every node
fsyncs its write-ahead log before it answers.

## Method

`raftscope bench` runs closed-loop clients: each client sends a request,
waits for the answer and sends the next. Writes are puts of 64-byte values
over 1,000 keys and go through the Raft log; reads are linearizable
(ReadIndex) and served by the leader. Latencies go into HDR histograms. Each
run starts a fresh 5-node cluster (`--local 5`), runs 3 s unmeasured to wait
out the first election, then measures for 12 s. There were no errors in any
run.

Workloads:

| Name | Clients | Reads |
|---|---:|---:|
| c16-r50 | 16 | 50% |
| c64-r50 | 64 | 50% |
| c64-w100 | 64 | 0% (writes only) |

Configurations, each adding one change to the one before it, set with node
flags:

| Name | Node flags | What it adds |
|---|---|---|
| baseline | `--max-inflight=1 --batch-proposals=false --sync-commit=true` | the write path as it was before this work (checked below) |
| batching | `--max-inflight=1 --sync-commit=true` | the writes taken in one loop iteration become one append, sent in one AppendEntries per follower |
| pipelining | `--sync-commit=true` | up to 64 AppendEntries in flight per follower instead of 1 |
| lazy-commit | (none: the defaults) | a Ready that only advances the commit index writes it without an fsync; it becomes durable with the next fsync. Raft does not need the commit index to survive a crash |
| no-group-commit | `--inputs-per-ready=1` | the defaults without group commit: a Ready, and its fsync, after every single input |

Group commit has been in the driver since Phase 4; the last row takes it away
to show what it is worth.

The baseline flags reproduce the old code: runs of the binary built before
these changes and runs of the baseline flags, alternated, gave the same
throughput within the spread between runs (c64-r50: 9,547 vs 8,989 ops/s,
then 3,944 vs 3,317 and 3,296 vs 3,456 after the disk slowed down).

### The disk changes speed

Runs of the same configuration a minute apart differed by up to 3x. The
cause is the disk: fsync latency on this machine switches between two levels
on its own, probably with the SSD's power states. A probe of 200 fsyncs of
256 bytes measured, in consecutive rounds two seconds apart:

| Round | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 |
|---|---|---|---|---|---|---|---|---|
| fsync p50 (ms) | 1.96 | 1.89 | 1.89 | 0.62 | 0.52 | 0.51 | 0.51 | 0.51 |

So `raftscope bench` measures fsync latency like this right before and
right after every run and stores it with the result, and
`scripts/bench.ps1` runs the matrix interleaved (round by round, every
configuration in each round) and sorts runs by disk speed: a run counts as
"fast disk" only if both probes are under 1 ms, as "slow disk" only if both
are at least 1 ms, and is left out if the disk changed speed during it.

## Results: fast disk (fsync about 0.5 ms)

Medians of the runs where both fsync probes were under 1 ms, out of 6 runs
per cell.

| Workload | Configuration | Throughput (ops/s) | Range | p50 (ms) | p99 (ms) | Write p50 (ms) | Write p99 (ms) | Runs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| c16-r50 | baseline | 3,295 | 3,145 to 3,692 | 4.99 | 8.47 | 5.53 | 9.14 | 3 |
| c16-r50 | batching | 3,239 | 3,142 to 3,438 | 5.01 | 8.59 | 5.64 | 9.65 | 5 |
| c16-r50 | pipelining | 3,347 | 3,035 to 3,733 | 4.55 | 8.18 | 4.57 | 8.18 | 5 |
| c16-r50 | lazy-commit | 3,431 | 3,347 to 3,706 | 4.73 | 7.19 | 4.93 | 7.28 | 4 |
| c16-r50 | no-group-commit | 1,802 | 1,778 to 1,903 | 8.59 | 17.28 | 9.00 | 17.45 | 4 |
| c64-r50 | baseline | 8,066 | 7,760 to 8,606 | 7.70 | 14.54 | 8.76 | 15.83 | 5 |
| c64-r50 | batching | 7,815 | 6,757 to 8,715 | 7.91 | 14.93 | 9.28 | 15.92 | 4 |
| c64-r50 | pipelining | 8,100 | 6,213 to 8,739 | 7.59 | 14.86 | 7.54 | 14.94 | 4 |
| c64-r50 | lazy-commit | 8,214 | 8,016 to 8,818 | 7.56 | 13.65 | 7.54 | 13.49 | 4 |
| c64-r50 | no-group-commit | 1,840 | 1,819 to 1,926 | 34.61 | 61.94 | 34.50 | 55.33 | 4 |
| c64-w100 | baseline | 8,074 | 7,534 to 8,421 | 7.52 | 15.65 | 7.52 | 15.65 | 4 |
| c64-w100 | batching | 8,041 | 7,375 to 8,402 | 7.55 | 15.78 | 7.55 | 15.78 | 5 |
| c64-w100 | pipelining | 8,053 | 6,483 to 8,562 | 7.57 | 15.79 | 7.57 | 15.79 | 5 |
| c64-w100 | lazy-commit | 8,048 | 6,004 to 8,585 | 7.58 | 15.47 | 7.58 | 15.47 | 6 |
| c64-w100 | no-group-commit | 929 | 896 to 1,015 | 77.28 | 110.50 | 77.28 | 110.50 | 4 |

With the slow disk there were only 0 to 2 clean runs per cell, too few to
compare configurations. In those runs throughput was 28% to 66% of the
figures above, and in most of them between a third and a half.

## Work per write

Throughput depends on the disk's mood; the work a write causes hardly does.
`BenchmarkWriteCost` starts 5 nodes in one process, with real fsync, and has
64 writers do 20,000 writes per configuration, then reads the nodes'
counters. Medians of 3 runs:

| Configuration | fsyncs per write, all 5 nodes | leader fsyncs per write | leader Readies per write | AppendEntries with entries, per write | µs per write |
|---|---:|---:|---:|---:|---:|
| baseline | 0.24 | 0.102 | 0.106 | 0.140 | 74 |
| batching | 0.25 | 0.102 | 0.110 | 0.142 | 74 |
| pipelining | 0.38 | 0.086 | 0.087 | 0.299 | 88 |
| lazy-commit | 0.36 | 0.074 | 0.095 | 0.297 | 87 |
| no-group-commit | 4.99 | 1.000 | 2.044 | 3.992 | 1,315 |

What the counts show:

- Without group commit every write costs an fsync on every node (4.99 of 5)
  and an AppendEntries to each of the 4 followers (3.99). With it, one fsync
  covers about 10 writes on the leader (0.102 per write in the baseline).
- In the baseline the leader sends one AppendEntries per follower and waits
  for the answer; the writes that arrive meanwhile go out together in the
  next one, about 28 writes per message (0.14 messages per write across 4
  followers). Explicit batching has nothing left to add here.
- Pipelining sends twice as many, smaller AppendEntries (0.30 per write), and
  followers fsync each of them, so the cluster does more fsyncs per write
  (0.38 vs 0.25). It does not wait for an answer before sending more, which
  is where the lower latency at 16 clients comes from. In this in-process
  setup the extra work made writes about 18% slower (88 vs 74 µs); in the
  multi-process runs above, throughput with 64 clients was unchanged.
- Lazy commit records save the leader one fsync in every seven (0.086 to
  0.074 per write).

The µs per write column is the benchmark's wall time divided by the writes,
on one process; like the throughput tables it moves with the disk's speed
(one baseline run, at a moment of slow fsync, took 223 µs per write).

## Why the defaults are what they are

The defaults are the lazy-commit configuration: group commit, batching,
pipelining with 64 AppendEntries in flight, lazy commit records. On this
machine they gave the lowest or nearly the lowest latency on every workload
and throughput equal to the baseline. Pipelining matters more when the
round trip to followers is long compared to an fsync, which is not the case
on loopback; that was not measured here.

## Reproducing

```powershell
.\scripts\bench.ps1 -Runs 6 -Duration 12s          # the matrix, about 26 minutes; tables in bench-results\summary.md
go test ./test/integration -run '^$' -bench WriteCost -benchtime 20000x -count 3
.\bin\raftscope.exe bench --local 5 --clients 64 --duration 20s   # one run with the defaults
.\bin\raftscope.exe bench --local 5 --node-args "--inputs-per-ready=1"   # one run without group commit
```

`raftscope bench --json result.json` saves a run with its configuration, the
machine (OS, CPU count, Go version), both fsync probes and every 0.5 s
sample. `--node-exe` runs the nodes from another raftscope binary, to compare
builds. On Linux, `make bench` runs one benchmark with the defaults.

## Not measured

- Clusters on separate machines: every number here is over loopback.
- Docker: in Docker Desktop on this laptop, where the volume lives on a
  virtual disk, the dashboard's benchmark with 16 clients ran at 440 ops/s
  during one checklist run. That was a single observation, not a
  measurement of the matrix above.
- Larger values, more keys, or read-only workloads.
- A Prometheus `/metrics` endpoint (optional in the plan) was not built.
