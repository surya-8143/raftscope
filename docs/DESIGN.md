# Design

The decisions that shape RaftScope, why they were made, and what they cost.
Section numbers (§) refer to Diego Ongaro's PhD thesis, *Consensus: Bridging
Theory and Practice* (2014); "Figure 2" is the summary figure of the
extended Raft paper.

```mermaid
flowchart LR
    subgraph node["raftscope node (one process per server)"]
        direction TB
        drv["driver loop<br/>(one goroutine)"]
        core["Raft core<br/>pure: no goroutines,<br/>clock, network or disk"]
        wal[("WAL + hard state<br/>+ snapshots")]
        sm["KV state machine<br/>+ client sessions"]
        drv -- "Tick / Step / Propose / ReadIndex" --> core
        core -- "Ready" --> drv
        drv -- "1. persist (fsync)" --> wal
        drv -- "3. apply" --> sm
    end
    peers["other nodes"]
    drv -- "2. send (gRPC streams)" --> peers
    peers -- messages --> drv
    clients["KV clients<br/>(gRPC, sessions)"] --> drv
    gw["gateway<br/>REST + WebSocket"] -- "Admin API, event stream" --> drv
    ui["React dashboard"] --> gw
```

## 1. A pure consensus core

**Decision.** `internal/raft` has no goroutines, no clock, no network and no
disk. It is a state machine over inputs: `Tick` (one logical clock tick),
`Step` (a message from a peer), `Propose`, `ReadIndex` and configuration
changes. After inputs, the driver asks for a `Ready`: what to persist, what
to send and what to apply. This is the structure of etcd's raft library,
written from scratch here.

**Why.** Everything that makes distributed systems hard to test (timing,
message order, crashes) becomes an explicit input. The simulator in
`internal/sim` runs whole clusters in one goroutine on a fake clock with a
seeded random source, so a failing schedule replays exactly from its seed.
The 2,000-seed run used in verification covers 6 million ticks, 61,844
crashes and 73,310 partitions in about 90 seconds, which no test against
real processes could do.

**Cost.** The driver (`internal/node`) carries the complexity the core
leaves out: it must honor the Ready contract exactly, map log indexes back
to waiting clients, and turn wall-clock time into ticks. A bug there is
invisible to the simulator, which is why the linearizability harness tests
the real binary as well (see [TESTING.md](TESTING.md)).

## 2. Ready ordering: persist, send, apply

**Decision.** For each Ready the driver (1) writes the hard state, snapshot
and entries and fsyncs them, (2) sends the messages, (3) installs a received
snapshot and applies committed entries, then calls `Advance`.

**Why.** Figure 2 requires a server to persist its term, vote and log before
it answers anyone: a vote that is forgotten after a crash lets a server vote
twice in one term, and an acknowledged entry that is forgotten can make a
committed entry disappear. Applying only after persisting means the state
machine never runs ahead of the durable log.

The leader counts its own copy of an entry toward the commit index as soon as
it appends it, before the fsync. That is safe: the entry leaves for the
followers only in a message sent after the same Ready was persisted, so by
the time any follower acknowledges it, the leader's copy is durable.

**Cost.** Every Ready that carries entries waits for an fsync before
anything is sent. Two things keep this affordable:

- **Group commit.** The driver takes every message, proposal and read
  that is already waiting (up to 512) before it handles a Ready, so one
  fsync covers all of them. This matters more than anything else on the
  write path: without it, 5 nodes do 4.99 fsyncs per write instead of 0.24
  to 0.38, and 64 writers get 929 writes/s instead of about 8,050
  ([BENCHMARKS.md](BENCHMARKS.md)).
- **The commit index is written lazily.** Raft does not need it to survive
  a crash (it is volatile state, relearned from the leader), so a Ready
  whose only durable change is a higher commit index writes the record
  without an fsync; it becomes durable with the next one.

The leader could also write to its own disk in parallel with sending
(§10.2.1). That would need the core to learn when its entries are durable
before counting its own vote, and was not done.

## 3. Linearizable reads: ReadIndex, not leases

**Decision.** Linearizable reads use ReadIndex (§6.4): the leader records its
commit index, confirms it is still the leader with a round of heartbeats to
a majority, waits until that index is applied, then reads its state machine.
Reads that arrive between two Readies share one heartbeat round. A new
leader first commits a no-op of its own term, so its commit index is at
least that of any earlier leader. Clients can also ask any node for a stale
read from its own state.

**Why.** Lease reads (§6.4.1) skip the heartbeat round by trusting that no
other leader can be elected while the lease lasts. That trust rests on
bounded clock drift between servers, an assumption that is hard to test and
fails silently: a paused process or a clock jump can produce a stale read
that no test sees. ReadIndex depends only on message order, and the
simulator and Porcupine both check it.

**Cost.** Each batch of reads costs a heartbeat round trip to a majority, so
a read takes about as long as a write's replication round. On this
machine's loopback cluster the median latency of reads and writes is
similar (see the tables in [BENCHMARKS.md](BENCHMARKS.md)). Stale reads are
free but may return old data, which the dashboard demonstrates on a
partitioned follower.

## 4. PreVote and CheckQuorum

**Decision.** Both are implemented (§9.6 and §6.2) and on by default, and
either can be switched off at runtime through the Admin API, from the
dashboard or the cluster console.

- **PreVote**: before starting an election, a server asks whether it could
  win, without raising its term. Servers say no if they have heard from a
  leader within the minimum election timeout (the "lease"). This lease is
  honored even when CheckQuorum is off.
- **CheckQuorum**: a leader that has not heard from a majority within an
  election timeout steps down.

**Why.** Without PreVote, a server cut off by a partition keeps timing out
and raising its term; when it returns, its higher term forces a healthy
leader to step down. The "Disruptive rejoin" scenario shows this: with
PreVote off the cluster's term jumps (from 5 to 27 in one run of the
dashboard checklist), with it on the term and leader stay put. CheckQuorum
keeps a leader in a minority partition from believing it still leads
forever, and is what makes the lease in PreVote meaningful.

**Cost.** An election takes one more round trip (the pre-vote). With
CheckQuorum a leader can step down during a brief network glitch that would
otherwise have gone unnoticed.

## 5. Membership: one server at a time, with learners

**Decision.** Configuration changes add or remove a single server (§4.1),
not joint consensus (§4.3). A configuration applies as soon as its entry is
in a server's log, committed or not. A leader appends one change at a time,
and only after it has committed an entry of its own term: this is the fix
for the single-server change bug Ongaro described in 2015. New servers join
as learners, receive the log (or a snapshot), and are promoted to voters
once they have caught up. The initial configuration, with every server's
address, is the first committed entry of every log, and later addresses
travel in the change entries.

**Why.** With single-server changes, any two majorities of the old and new
configuration overlap, so no special two-phase state is needed and the
code stays small enough to check exhaustively in the simulator (4,837
committed changes in the 2,000-seed run, with a membership invariant
checked after every step). Learners keep a new, empty server from counting
toward the quorum while it copies the log, which would otherwise make the
cluster slower or unavailable right after the change.

**Cost.** Replacing several servers takes several changes, one after the
other, each committed before the next. A cluster can pass through an even
size (for example 4 voters) on the way, where it tolerates no more failures
than with one fewer server.

## 6. Snapshots and log compaction

**Decision.** Each node snapshots its own state machine every N applied
entries (10,000 by default, 1,000 in `raftscope cluster` so it shows up in
the dashboard). The snapshot file is written, then a new WAL segment starts
with a snapshot marker followed by the entries after the snapshot, and older
segments are deleted. A follower that needs entries the leader has
compacted receives the snapshot in 64 KiB chunks (InstallSnapshot), with
the leader tracking how many bytes it confirmed.

**Why.** Without compaction the log, and the time to replay it on restart,
grow forever. The marker-first ordering makes compaction crash-safe: until
the marker is durable, recovery ignores the new snapshot and replays the old
segments; after it, the marker resets the log.

**Cost.** Snapshots are taken synchronously in the driver loop, so the node
pauses while it serializes its state machine. That is fine for an in-memory
map of the sizes used here, and would need copy-on-write state or a
background writer for a large one.

## 7. Storage

**Decision.** A segmented write-ahead log (64 MiB segments, CRC-32C per
record, 64 KiB write buffer) holds entries, commit records and snapshot
markers; term and vote live in a small file replaced atomically (write a
temporary file, fsync, rename, fsync the directory). Recovery stops at the
first torn or corrupt record at the tail of the last segment and treats
corruption anywhere else as fatal.

**Why.** Term and vote change rarely and must never be torn; entries are
appended constantly and benefit from sequential writes. A torn final record
is the normal result of a crash in the middle of a write and is safe to
drop, because nothing was acknowledged for it.

**Cost.** A change of term or vote costs its own fsync, separate from the
WAL. Elections are rare, so this does not show up in the benchmarks.

## 8. Transport and fault injection

**Decision.** Raft messages travel over one gRPC client stream per peer.
`Send` never blocks: each peer has a queue (4,096 messages) drained by its
own goroutine, which packs whatever is queued into one stream message.
When the queue is full or the peer is down, messages are dropped. Fault
rules (block in or out, drop a percentage, delay with jitter, duplicate,
reorder) are applied per link at the sender.

**Why.** Raft tolerates lost, duplicated and reordered messages by design,
so the transport may drop rather than block, and the driver loop never
waits on the network. Injecting faults inside the real transport lets the
dashboard and the linearizability harness break real clusters the way a
network would, without special test builds.

**Cost.** Because rules act at the sender, a node that crashes loses the
messages it was holding back for a delay rule; a real network would still
deliver them. Faults the transport cannot express (such as a slow disk) are
covered only by the simulator.

## 9. The observable layer

**Decision.** The core emits typed events (role changes, votes, appends,
commits, snapshots); each node streams them through its Admin service, and
the gateway merges the streams, coalesces bursts into 50 ms batches for the
browser, and records every session as NDJSON for replay. Emitting never
blocks: a slow subscriber misses events and is told how many.

**Why.** The dashboard should show the real algorithm, not a model of it,
and it must never slow consensus down. Coalescing keeps the animation
smooth when a node sends thousands of heartbeats and appends per second.

**Cost.** Under heavy load the dashboard can fall behind and skip updates
(it says so). The cluster view is a picture of what the nodes reported, a
few milliseconds late, not a consistent global snapshot.
