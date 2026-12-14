# How RaftScope is tested

Raft is easy to get almost right. The bugs that remain hide in rare interleavings: a crash between two writes, a message delayed past an election, a read answered by a leader that has just been replaced. Ordinary tests rarely produce these interleavings. RaftScope therefore checks correctness at four layers, plus end-to-end tests of the gateway,, and each layer catches bugs the others cannot. Every Go test runs with the race detector.

| Layer | Where | What runs | What it is good at |
|---|---|---|---|
| Unit tests | `internal/raft`, `internal/storage`, `internal/kv`, `internal/transport`, `internal/events` | one function or one node, with exact inputs | precise rules (the vote rules, the Figure 8 commit rule, torn WAL records, exactly-once sessions) |
| Deterministic simulator | `internal/sim` | whole clusters in one goroutine on a fake clock, thousands of seeded fault schedules | rare interleavings, checked against Raft's safety invariants after every step |
| Integration tests | `test/integration` | 3- and 5-node clusters over real gRPC, in one process | the driver loop, transport, client library and Admin service |
| Linearizability | `test/linearizability` | real `raftscope node` processes that are killed, partitioned and slowed down while clients run | everything a client can observe, end to end |
| Gateway | `internal/gateway` | a real 3-node cluster behind the gateway's REST and WebSocket API, and a 5-node cluster playing every shipped scenario | the API the dashboard uses, and the claims each scenario narrates (its expectations must all hold) |
| Dashboard | `web/` | `npm run typecheck`, `npm run lint` (oxlint, warnings fail) and `npm run build` (`.\scripts\test.ps1 -Web`, `make web-check`); then the [dashboard checklist](#the-dashboard-checklist), in a browser | type errors and React mistakes; the checklist covers what the eye has to judge |

## Running the tests

```powershell
go test -race ./...                                                  # everything, with 3 linearizability runs
go test -race ./internal/sim -run TestRandomizedSim -seeds=1000      # 1000 randomized simulator runs
go test -race ./internal/sim -run TestRandomizedSim -seed=42 -simtrace   # replay one seed with a full trace
go test -race ./test/linearizability -long -timeout 180m             # 100 linearizability runs
.\scripts\test.ps1 -Seeds 1000 -Long                                 # all of the above on Windows
make test sim lin-long                                               # the same on Linux
```

## The deterministic simulator

The Raft core in `internal/raft` is pure: it has no goroutines, no clock, no network and no disk. A driver feeds it ticks and messages, and the core returns a `Ready` with three parts: what to persist, what to send and what to apply. The real node (`internal/node`) handles a Ready by fsyncing it, then sending it, then applying it. The simulator (`internal/sim`) is a second driver. It runs a whole cluster in one goroutine on a fake clock, so one seed determines everything that happens in a run, down to the order of messages. A failing seed can be replayed exactly, with a trace of every message and state change. `TestDeterminism` checks that the same seed always produces the same run.

The simulated network delays every message by a random number of ticks. Depending on the seed, it can also drop messages (up to 20%), deliver them twice (up to 5%) and hold some back for a long time so that newer ones overtake them. On top of that, each step of a run may apply one of these faults:

- partitions, at random or around the current leader, and one-way link failures;
- crashes and restarts, including a fast reboot in the middle of an election the node just voted in;
- crashes **while a node is persisting a Ready**, before the fsync completes. The term/vote file is either replaced whole or not at all, and any prefix of the unsynced WAL records survives. Crashes also hit while a received snapshot is being saved;
- leadership transfers, and PreVote and CheckQuorum switched on and off;
- on half of the seeds, membership changes: spare servers join as learners, are promoted to voters, and members are removed.

Seeds also vary the cluster size (3, 5 or 7), the message size and in-flight limits, and how often the nodes compact their logs into snapshots, so that lagging nodes must catch up through chunked snapshot transfers. Every tenth seed also mirrors each node onto the real on-disk storage of `internal/storage`. On every restart the node boots from what that storage recovers, and the run fails if this differs from what the model says was made durable.

After the faults, the simulator heals everything and checks **liveness**: the cluster must elect a leader and commit a new entry on every member within a bounded number of ticks.

### The invariants

A checker watches every node at every step. It keeps a registry of every entry ever persisted, identified by its index and term, and the sequence of entries committed so far. It fails the run when any of these breaks:

| Invariant | What is checked |
|---|---|
| Election safety | At most one leader per term. |
| Leader append-only | A leader never overwrites or deletes entries in its own log. |
| Log matching | Two entries with the same index and term have the same contents and the same previous term. Every persisted entry is checked against the registry, so every pair of logs is compared at every point in time. |
| Leader completeness | A new leader has every entry committed in earlier terms. |
| State machine safety | No two nodes commit or apply different entries at the same index. This also covers state restored from a snapshot, whose entries must match what was committed. |
| Commit order | Indexes are committed in order and never past what the cluster as a whole has committed. A committed entry is on the node's storage, and a node applies entries one by one, never past its commit index. |
| Durable state | A persisted term never goes back, a vote never changes within a term, and the commit index never decreases. |
| Snapshots | A snapshot never covers uncommitted entries, and its recorded term matches its last entry. |
| Linearizable reads | Reads are issued on every node that believes it leads. A read confirmed through ReadIndex must reflect every entry committed before the read was issued, and each read is answered at most once. |
| Membership (thesis §4.1) | Every leader is a voter of its own configuration. A leader appends a configuration change only after it has committed an entry of its own term and every earlier change has committed. Every committed change must apply to the configuration before it. |

`TestConfChangeNeedsCommitInTerm` replays the single-server membership bug that Ongaro reported in 2015. It shows that the "commit an entry of your own term first" rule prevents the bug.

## Linearizability checking

The simulator checks the Raft core. It does not check the code around the core: the node's driver loop, the gRPC transport, client sessions, the client library's retries, or the real write-ahead log under a real process crash. The linearizability harness checks all of this together. It treats the cluster as a black box and only looks at what clients see.

**Linearizability** means that every operation appears to take effect at a single instant between the moment it was called and the moment it returned, consistent with one sequential key-value store. For example, once a `Put` has returned, every `Get` that starts later must see that value or a newer one, whichever node it reaches.

### One run

1. Start a fresh cluster of five `raftscope node` processes, the same binary users run, with fsync on. The test builds the binary first, with the race detector when the test itself runs with `-race`. Each run picks at random:
   - how often the nodes take snapshots (every 20, 100 or 1000 entries), so that lagging and restarted nodes catch up through InstallSnapshot;
   - whether PreVote is on (in about three runs out of four);
   - whether CheckQuorum is on (in about half the runs). Without CheckQuorum, a leader that has been cut off keeps believing it leads, which is the hardest case for reads.
2. For 10 seconds, 10 concurrent clients issue random operations on 5 keys and record each operation's call time, return time and result:
   - 40% `Get` (linearizable);
   - 25% `Put`;
   - 10% `Delete`;
   - 25% `CompareAndSwap`, which expects a recently seen value, a random older one, or that the key is absent.

   Every written value is unique, so a read shows exactly which write it saw. The clients use the normal client library, which follows the leader and retries a write with the same session until it gets an answer. One request in four ignores the client's leader guess and goes to the next server in the list. A follower or a deposed leader must then redirect the request or time out, and must never answer from its own state.
3. At the same time, a chaos goroutine applies a fault every 100–700 ms. Its random choices come from the run's seed:
   - **kill** a random node or the leader. The process gets SIGKILL on Linux or TerminateProcess on Windows. Up to three of the five nodes may be down at once, which leaves the cluster without a majority;
   - **restart** a dead node on its old data directory;
   - **partition** the network, cutting one or two nodes off from the rest, or cutting off the leader alone. Clients can still reach every node;
   - **slow a node's clock** down 2–10 times. Its election timer and heartbeats then lag behind the others';
   - make a node's links **slow or lossy**: delay plus jitter, and dropped, duplicated or reordered messages;
   - **transfer the leadership** to another node;
   - **heal** what was done.

   The partitions, slow links and slowed clocks are applied through each node's Admin service. A restarted node gets the network rules again.
4. When the 10 seconds are over, the clients stop issuing new operations and the chaos heals everything: it restarts the dead nodes and clears every rule. Operations still in flight then finish. The clients do one final linearizable read of every key, and the harness checks that **every replica has applied everything the leader committed and holds exactly these final values**.
5. Porcupine checks the whole history against a sequential model of the store (see below).

The run fails if the history is not linearizable, if the replicas differ, if a node prints a data race or a panic, or if a client gets an error that a correct cluster never returns. Running out of time while the cluster has no majority is expected and does not fail the run.

### The model and operations with unknown outcomes

The model is a key-value map. Linearizability is *local*: a history is linearizable if and only if the operations on each key, taken separately, are. Porcupine therefore checks each key on its own, which keeps the search small. In the model:

- a `Get` must return the current value;
- a `Delete` must report whether the key existed;
- a `CompareAndSwap` must swap exactly when the current value matches, and must report the value it found.

Sometimes a client gives up on a write without knowing whether it executed, for example because its request reached a leader that crashed. The harness records such a write with an **unknown outcome**. It may have taken effect at any moment after its call, or never. To express this, the write gets a return time after every other operation, so taking effect "never" and "at the very end" look the same to everyone else. After giving up, the client continues as a new process with a new session, as Jepsen does, so that no process has two operations open at once. A failed read changed nothing, so it is left out of the history.

`TestModel` checks the model itself on small hand-written histories. It must accept linearizable ones (a read concurrent with a write may see either value; an unknown write may show up late or never). It must reject the classic anomalies: a stale read, a lost write, reads going back in time, two CAS operations swapping from the same value, and an unknown write that is seen and then disappears.

### When a run fails

The test prints the run's seed and the command to rerun it. It also writes two files to `test/linearizability/failures/`:

- `<time>-seed<seed>.html` is porcupine's interactive visualization of the history, one row per client process. For each key it shows the longest prefix of operations that can be linearized and the operation that cannot be added to it. The chaos actions appear on the same timeline: when each node was down, slowed or lossy, when the network was partitioned, and when the leadership was transferred.
- `<time>-seed<seed>.log` has the run's settings, the problems found, a timeline of the chaos and the output of every node.

The seed fixes the chaos schedule and the clients' choices, but not the timing of real processes and real networks. A rerun with the same seed applies the same faults, but it may not hit the same interleaving.

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `-long` | off | 100 runs instead of 3 |
| `-runs N` | | any number of runs |
| `-seed S` | random | seed of the first run; run *i* uses *S*+*i* |
| `-duration D` | `10s` | how long clients and chaos run |
| `-nodes`, `-clients`, `-keys` | `5`, `10`, `5` | cluster size and workload |
| `-parallel-runs N` | 1 per 3 CPUs, at most 4 | runs at the same time, each on its own cluster and ports |
| `-no-chaos` | off | the same workload without faults |

`go test -short` does a single run.

## The dashboard checklist

What a browser has to judge is checked by hand (or by a script driving a real browser) against `raftscope cluster --nodes 5` and <http://localhost:8080>:

| Check | How |
|---|---|
| A leader is elected within about 1 s | open the Cluster page on a fresh cluster |
| Killing the leader elects a new one in under 1 s at 1x, and the ring shows the election | Kill leader; watch candidates turn amber and vote dots fly |
| With a 2\|3 partition, writes to the minority fail or time out and writes to the majority succeed | put the old leader and one follower in group B; write to each side in the KV console |
| After healing, the logs converge | Heal all; the log strips line up again and no entry stays ringed |
| At 20x slower, single vote and append messages can be followed | speed chip 20x, then Kill leader |
| PreVote off vs on differs visibly | the "Disruptive rejoin" scenario: the term jumps with PreVote off, stays put with it on |
| A wiped node catches up through InstallSnapshot | write more than `--snapshot-every` keys, Wipe a follower; its node detail counts an installed snapshot |
| A stale read on a partitioned follower returns old data; a linearizable read there does not | isolate a follower, overwrite a key, read it from that follower both ways |
| The benchmark shows the throughput gap during a leader failure | start a benchmark, Kill leader while it runs |
| A recording replays | Replay page: open the session and scrub the slider |

A run of all ten on a 5-node cluster on one Windows laptop, on 2026-12-14, passed every check. In that run a new leader was seen 274 ms after the kill, the healed logs converged within 76 ms, and the lowest 0.5 s throughput sample after the kill was 1,956 ops/s, against 3,188 ops/s over the whole benchmark. These are single observations on a busy machine, not benchmarks; `raftscope bench` and docs/BENCHMARKS.md give measured numbers.

The same ten checks also passed against the Docker image (`docker compose -f deploy/docker-compose.yml up`), on the same day.

## Does it catch bugs?

A test suite that never fails proves little. To check that these tests catch real bugs, we planted bugs in the code one at a time, ran the tests, and restored the code:

| Planted bug | Caught by |
|---|---|
| Any node answers linearizable reads from its own state | integration tests; linearizability (in every run) |
| The leader answers reads without confirming its leadership with a heartbeat round | simulator (within a few seeds); linearizability, in runs without CheckQuorum |
| A new leader answers reads before it has committed an entry of its own term | simulator (within a few seeds). The window lasts a few milliseconds, too short for the black-box runs to hit reliably. |
| Client sessions do not deduplicate retried writes | unit tests; integration tests; linearizability (in every run) |
| Votes are granted without the "log at least as up to date" check | unit tests; simulator (leader completeness); linearizability, through the core's own assertions and replicas that never converge |
| A leader may change the configuration before committing an entry of its term (Ongaro's bug) | simulator: the membership check, and the replay test with only the safety invariants |
| Several configuration changes may be pending at once | simulator: the membership check, and leader-completeness violations without it |
| A truncated configuration entry stays in effect; snapshots drop learners; a new member gets no progress tracking; a removed leader stays leader | simulator |
| A node in its lease still grants votes; CheckQuorum never steps a leader down | the simulator's scenario tests |

The layers complement each other. The simulator explores thousands of seeded fault schedules, step by step and exactly reproducible, and finds timing windows that real runs almost never hit. The linearizability harness exercises the real binary, real fsync and real process kills. Both are needed.

## Limits

- Killing a process does not lose data the operating system has already accepted, even if it was not yet fsynced. The linearizability harness therefore tests process crashes, not power failures. Losing unsynced writes is covered by the simulator's crashes in the middle of persisting, and by the storage tests for torn and corrupted WAL records and interrupted snapshot writes.
- Neither layer checks clock skew. Lease-based reads would depend on bounded clock drift, which is why RaftScope serves linearizable reads with ReadIndex only.
- Porcupine checks one history at a time. A run that passes shows that this history is linearizable, not that every history is.
