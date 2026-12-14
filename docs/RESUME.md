# Resume bullets and talking points

Every number below was measured on this project and can be reproduced with
the command next to it. Where a number depends on the machine, the machine
is named: a laptop with an Intel Core i5-1235U, 16 GB RAM and an NVMe SSD,
running Windows 11, with all 5 nodes on one machine over loopback.

## Bullets

Pick 3 or 4.

- Implemented the Raft consensus algorithm from scratch in Go (about 14,000
  lines plus 8,400 lines of tests, no consensus library): leader election,
  log replication, crash-safe write-ahead log, snapshots with chunked
  InstallSnapshot, PreVote, CheckQuorum, linearizable ReadIndex reads,
  leadership transfer and single-server membership changes with learners.
- Verified safety with a deterministic simulator of the pure consensus core
  (2,000 randomized seeds: 6 million ticks, 61,844 crashes, 73,310
  partitions and 4,837 membership changes, with Raft's invariants checked
  after every step) and with Porcupine linearizability checks of real node
  processes: 100 of 100 runs linearizable, 109,001 operations, under 507
  process kills, 213 network partitions and 186 leadership transfers.
- Built a replicated key-value service on it with exactly-once writes and
  linearizable reads, serving about 8,000 fsynced writes/s at a p99 of
  15.5 ms on a 5-node cluster (64 clients, single laptop); group commit cut
  fsyncs per write from 4.99 to 0.36 across the cluster and raised write
  throughput 8.7x (929 to 8,048 writes/s).
- Built a React + TypeScript "chaos lab" that animates elections and
  replication message by message from a live event stream, injects faults
  (process kills, partitions, packet loss, delay, clock slow-down), runs
  guided scenarios such as Figure 8 of the Raft paper, benchmarks under
  faults, and replays recorded sessions; shipped as one 28 MB Docker image.

A one-line version, following the template in the plan:

> Implemented Raft consensus from scratch in Go (leader election, log
> replication, snapshots, PreVote, ReadIndex, membership changes); verified
> with deterministic simulation (2,000 seeds) and Porcupine linearizability
> checks under randomized fault injection (100/100 runs); about 8,000
> writes/s at p99 15.5 ms on 5 nodes; built a React visualizer for live
> chaos experiments.

## Where each number comes from

| Claim | Measured with | Result |
|---|---|---|
| 2,000 simulator seeds | `go test -race ./internal/sim -run TestRandomizedSim -seeds=2000` | passed; 6,000,000 ticks, 22,936 leaders elected, 1,045,757 entries committed, 61,844 crashes (3,005 while persisting), 73,310 partitions, 14,673 snapshots installed, 4,837 membership changes, 200 seeds also on real on-disk storage |
| 100/100 linearizable | `go test -race ./test/linearizability -long` | 100/100 runs linearizable; 109,001 operations; 507 kills, 368 restarts, 213 partitions, 252 lossy links, 124 slowdowns, 186 transfers |
| about 8,000 writes/s, p99 15.5 ms | `scripts/bench.ps1` (workload c64-w100, default configuration, fast-disk runs) | median 8,048 ops/s, p99 15.47 ms, 6 runs ([BENCHMARKS.md](BENCHMARKS.md)) |
| mixed reads and writes | same, workload c64-r50 | median 8,214 ops/s, p99 13.65 ms |
| group commit: 4.99 to 0.36 fsyncs per write | `BenchmarkWriteCost` | median of 3 runs |
| group commit: 929 to 8,048 writes/s | `scripts/bench.ps1`, no-group-commit vs default | medians, fast-disk runs |
| code size | `git ls-files` and `wc -l` | 13,987 lines of Go (generated code excluded), 8,445 lines of Go tests, 2,842 lines of TypeScript/CSS |
| image size | `docker images` | 27.8 MB |

Be ready to say that the throughput numbers come from one laptop, with all
nodes on loopback, and that the disk on that laptop switches between fast
and slow fsync by itself; the tables use runs where it stayed fast.

## Talking points

**Why a pure core?** The Raft state machine has no goroutines, clocks,
network or disk; a driver feeds it ticks and messages and carries out its
Ready (persist, then send, then apply). That makes every execution
reproducible from a seed: a failing simulator run replays exactly, with a
full trace. Bugs planted on purpose, such as a leader that changes the
configuration before committing an entry of its own term, are caught by
the simulator's invariant checks. The cost is a driver that must
honor the Ready contract, so the real binary is tested separately with
Porcupine.

**Why ReadIndex and not lease reads?** Lease reads assume bounded clock
drift; a paused process or a clock jump breaks them silently. ReadIndex
costs one heartbeat round per batch of reads but depends only on message
order, and both the simulator and Porcupine check it. Stale reads are
available when a client accepts old data, and the dashboard shows the
difference on a partitioned follower.

**What did the performance work teach you?** That measuring is harder than
optimizing. Group commit, one fsync for everything waiting, was the change
that mattered: without it a 5-node cluster did 4.99 fsyncs per write and 929
writes/s. Proposal batching, pipelining and lazy commit records changed
throughput by less than the run-to-run spread on this machine, because the
stop-and-wait leader already batched about 28 writes per message; they
lowered latency somewhat. Along the way the laptop's SSD turned out to
switch fsync latency between about 0.5 and 1.9 ms on its own, so the
benchmark now probes fsync before and after every run and only compares runs
made at the same disk speed. Counting work per write (fsyncs, messages)
gave numbers the disk's mood could not move.

**How do you know it is correct?** Four layers: unit tests for exact rules;
a deterministic simulator that checks election safety, log matching, leader
completeness, state machine safety, durable state and membership rules after
every step; integration tests over real gRPC; and a harness that kills,
partitions and slows real node processes while clients run, then checks the
history with Porcupine. Bugs were planted on purpose (for example, votes
without the up-to-date check, or reads without a heartbeat round) to check
that the tests catch them ([TESTING.md](TESTING.md)).

**PreVote and CheckQuorum?** Without PreVote, a node cut off by a partition
keeps raising its term and forces a healthy leader to step down when it
returns; in one run of the dashboard's scenario the term jumped from 5 to
27 with PreVote off and stayed put with it on. CheckQuorum makes a leader that lost
its majority step down, and gives PreVote's lease its meaning.

**Membership changes?** One server at a time, which keeps any two
majorities overlapping without joint consensus; a leader changes the
configuration only after committing an entry of its own term (the fix for
the bug Ongaro reported in 2015); new servers catch up as learners before
they vote. The trade-off is that replacing several servers takes several
changes in sequence.

**What would you do next?** Let the leader write to its disk in parallel
with sending to followers (thesis §10.2.1); take snapshots without pausing
the driver; run the benchmark on separate machines, where pipelining should
matter more than on loopback.
