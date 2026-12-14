# Gateway API

The gateway is the HTTP and WebSocket front of a RaftScope cluster. The
dashboard uses it, and so can scripts. Run it in one of two ways:

| Command | What runs | Chaos |
|---|---|---|
| `raftscope cluster` | 5 node processes, the gateway and the dashboard at <http://localhost:8080> | everything |
| `raftscope gateway --peers 1=host:port,...` | the gateway only, for nodes that are already running | `kill` only (through the node's admin API); restart, wipe and add/remove need `cluster` |

Both commands take `--http` (listen address, default `127.0.0.1:8080`),
`--recordings` (directory, default `recordings`; `""` turns recording off)
and `--scenarios` (a directory of scenario files that replaces the built-in
ones). `cluster` also takes `--nodes` (default 5), `--snapshot-every`
(default 1000), `--base-port`, `--data-dir`, `--fresh`, `--tick` and
`--log-level`. `--http ""` runs the cluster without a gateway.

- [Conventions](#conventions)
- [Cluster](#cluster)
- [Key-value](#key-value)
- [Chaos](#chaos)
- [Configuration](#configuration)
- [Scenarios](#scenarios)
- [Benchmarks](#benchmarks)
- [Recordings](#recordings)
- [WebSocket](#websocket)
- [Types](#types)
- [Scenario files](#scenario-files)

## Conventions

- Request and response bodies are JSON, except KV values. A `PUT /api/kv/{key}`
  body is the raw value, and a value is returned as a string.
- **Node references.** In paths and bodies a node is `3`, `n3` or `leader`
  (the current leader).
- **Errors** are `{"error": "...", "leader": 2}`. `leader` is only present
  when a request reached a node that is not the leader. Status codes:

  | Code | Meaning |
  |---|---|
  | 400 | bad request: malformed JSON, a bad node reference or value |
  | 404 | no such node, scenario, recording or endpoint |
  | 409 | the node is not the leader (`leader` names the leader), or a conflicting change |
  | 501 | needs managed processes (`raftscope gateway` cannot restart, wipe or add) |
  | 503 | no leader right now, a timeout, an unreachable node, or busy (one benchmark at a time) |
  | 500 | anything else |

- **Actions.** Every request that changes the cluster answers
  `{"ok": true, "detail": "killed n3", "node": 3}`. It is also broadcast as
  an [`action`](#action) message.
- Requests that change the cluster time out after 60 s. KV requests time
  out after 5 s, or 2 s when pinned to a node; `?timeout_ms=` overrides
  both (1 to 60000).

## Cluster

| Method and path | Body | Answer |
|---|---|---|
| `GET /api/cluster` | | [ClusterView](#clusterview) |
| `POST /api/cluster/transfer` | `{"to": "n2"}` | action. Hands leadership to a voter and waits until it leads. Does nothing if it already leads. |
| `POST /api/cluster/nodes` | | action with `node`. Starts a new node, adds it as a learner, and promotes it to voter once it has caught up. IDs are never reused. |
| `DELETE /api/cluster/nodes/{id}` | | action. Removes the node from the configuration and stops it. |

## Key-value

All of these return a [KVResult](#kvresult).

| Method and path | Body | Operation |
|---|---|---|
| `GET /api/kv/{key}` | | read. `?consistency=linearizable` (default, ReadIndex on the leader) or `stale` (the local state of the leader, or of the pinned node) |
| `PUT /api/kv/{key}` | the raw value (at most 512 KiB) | write |
| `DELETE /api/kv/{key}` | | delete. `deleted` says whether the key existed. |
| `POST /api/kv/{key}` | `{"op": "cas", "expected": "old", "value": "new"}` or `{"op": "cas", "expect_absent": true, "value": "new"}` | compare-and-swap. `swapped` says whether it happened; `value` is the value before. |
| `GET /api/kv` | | every node's own copy of the keys: `{"nodes": [NodeKeys...]}` |

Keys may contain slashes: `PUT /api/kv/users/42` writes the key `users/42`.

**Through the cluster or pinned to one node.** By default a request goes
through a cluster client that finds the leader and retries. Writes are
exactly-once because of client sessions. With `?node=3` the request goes to
that node only, once, with no retry or redirect. That shows what one server
does during a fault. A pinned write to a follower fails with 409 and names
the leader. A pinned linearizable read on a leader that has lost its
majority fails with 503. A pinned stale read answers from the node's own
state, however old.

`GET /api/kv` takes `?prefix=`, `?limit=` (default 100, at most 10000) and
`?node=`. It answers one `NodeKeys` for each node:

```json
{"nodes": [{"node": 1, "applied": 57, "keys": 12, "truncated": false,
            "entries": [{"key": "color", "value": "green"}], "error": ""}]}
```

During a partition the lists differ: that is the divergence the dashboard's
key browser shows.

## Chaos

| Method and path | Body | Effect |
|---|---|---|
| `POST /api/chaos/kill/{id}` | | kills the node's process (a crash: no shutdown) |
| `POST /api/chaos/restart/{id}` | | starts a stopped node. It recovers from its disk and gets the gateway's network rules and settings back once it answers. |
| `POST /api/chaos/wipe/{id}` | | replaces the node's disk, safely (see below). Answers once the node is a voter again. |
| `POST /api/chaos/partition` | `{"groups": [[1, 2], [3]]}` | partitions the network. Nodes in different groups cannot exchange messages. Nodes not listed form one more group. `{"groups": []}` removes the partition. |
| `PUT /api/chaos/links` | `{"rules": [LinkRule...]}` | replaces every link rule |
| `POST /api/chaos/links` | `{"rules": [LinkRule...]}` | changes only the links named. A rule with no fault removes that link's rule. |
| `POST /api/chaos/heal` | | removes the partition and every link rule, and restarts every stopped node |

A [LinkRule](#linkrule) acts on the messages `from` sends to `to`: block,
drop, duplicate, delay (+ jitter) and reorder. To block both directions, add
two rules. The partition and the link rules together make up the cluster
view's `network`. The gateway keeps them and applies them again to every
node that restarts.

**Wipe** does not just delete a node's data and restart it. A voter that
comes back empty has forgotten whom it voted for and which entries it
acknowledged, so it could help elect a leader that lacks a committed entry.
Instead the gateway:
1. removes the node from the configuration;
2. stops it and deletes its data;
3. starts it empty;
4. adds it back as a learner. The leader catches it up, through
   InstallSnapshot if the log was compacted, and then promotes it to voter.

Each stage is broadcast as an action.

## Configuration

| Method and path | Body | Answer |
|---|---|---|
| `GET /api/config` | | [Config](#config) |
| `PUT /api/config` | any of `{"time_dilation": 10, "pre_vote": false, "check_quorum": true}` | the new Config |

`time_dilation` (1 to 100) slows every node's clock by that factor, so
elections and heartbeats can be watched. At 1 the election timeout is 150 to
300 ms and a heartbeat goes out every 50 ms. The settings apply to every
running node, and again to every node that restarts.

## Scenarios

| Method and path | Answer |
|---|---|
| `GET /api/scenarios` | `[{"name", "title", "description", "steps"}]` |
| `GET /api/scenarios/{name}` | the [scenario](#scenario-files), with its steps |
| `POST /api/scenarios/{name}/play` | [ScenarioState](#scenariostate). Stops the scenario that is playing, if any, and starts this one. |
| `GET /api/scenario` | ScenarioState of the current (or last) scenario |
| `POST /api/scenario/pause` | pauses before the next step |
| `POST /api/scenario/resume` | |
| `POST /api/scenario/step` | runs one step and stays paused. While playing, it skips the rest of the current pause. |
| `POST /api/scenario/stop` | |

Every change of state is broadcast as a [`scenario`](#scenario) message.
Five scenarios are built in:

| Name | Shows |
|---|---|
| `1-leader-crash` | The leader is killed under load. A new one is elected in a higher term, and the old one rejoins as a follower. |
| `2-minority-partition` | A leader cut off with one follower accepts a write it can never commit. A stale read there returns old data; a linearizable read refuses. After healing, the uncommitted entry is erased. |
| `3-figure-8` | Figure 8 of the Raft paper, with real processes and the clocks slowed 30 times. An entry of an old term reaches a majority, and only an entry of the leader's own term commits it. |
| `4-prevote` | With PreVote off, an isolated follower's term runs ahead and deposes a healthy leader when it rejoins. With PreVote on, nothing happens. |
| `5-wiped-node` | Fill the store until the logs are compacted, then wipe a follower. It catches up through InstallSnapshot. |

## Benchmarks

| Method and path | Body | Answer |
|---|---|---|
| `POST /api/bench/start` | `{"clients": 16, "read_ratio": 0.5, "value_size": 64, "keys": 1000, "duration_s": 30}` (all optional; these are the defaults; at most 256 clients and 600 s) | [BenchState](#benchstate). 503 if one is running. |
| `POST /api/bench/stop` | | BenchState |
| `GET /api/bench` | | BenchState of the current (or last) run |

Closed-loop clients send linearizable gets and puts on random keys.
Latencies are recorded in HDR histograms. A sample goes out every 500 ms
as a [`bench`](#bench) message. Chaos may run at the same time: the gap in
throughput during a re-election shows on the chart.

## Recordings

The gateway records the session from the moment it starts. A recording is
an NDJSON file with one [message](#websocket) per line: the same messages
the WebSocket carries, beginning with a `hello`. Status snapshots are
thinned to one a second, since events fill in the rest. A recording stops
at 256 MiB, ending with an `error` line that says so.

| Method and path | Answer |
|---|---|
| `GET /api/recordings` | `[{"name", "bytes", "modified", "current"}]`, newest first |
| `POST /api/recordings` | action. Closes the current recording and starts a new one. |
| `GET /api/recordings/{name}` | the file (`application/x-ndjson`) |
| `DELETE /api/recordings/{name}` | `{"ok": true}`. The current recording cannot be deleted (400). |

To replay a recording, read it line by line. Apply `hello` and every
`status` as full state, and the `events` between them as changes.

## WebSocket

`GET /ws` upgrades to a WebSocket. Connections are accepted from pages on
localhost (any port, for the Vite dev server). Every message is a JSON text
frame.

**Client to server**

| Message | Effect |
|---|---|
| `{"type": "subscribe"}` | starts the stream: a `hello`, then everything below |
| `{"type": "subscribe", "speed": 10}` | the same, and sets the time dilation to `speed`, like `PUT /api/config` |
| `{"type": "ping"}` | ignored (keep-alive) |

**Server to client.** Every message has `type` and `t` (Unix time in
milliseconds, with a fraction):

| `type` | Fields | When |
|---|---|---|
| `hello` | `version` (1), `cluster` (ClusterView), `scenario` (ScenarioState), `recording` (name of the current recording) | first, after `subscribe` |
| `status` | `cluster` | every 200 ms |
| `events` | `events` ([Event](#event) list) | every 50 ms, when there are any |
| `action` | `action` ([Action](#action)) | after every change made through the gateway |
| `scenario` | `scenario` | when the scenario's state changes |
| `bench` | `bench` ([BenchUpdate](#benchupdate)) | at the start, after every sample, and at the end of a benchmark |
| `overflow` | `dropped` (count) | the client fell behind and missed that many messages. The next `status` brings it up to date. |
| `error` | `error` | after a bad client message, or at the end of a full recording |

Each subscriber has a buffer of 512 messages. The gateway never waits for a
slow client: it drops messages and reports an `overflow`.

### Event

Events come straight from the nodes' Raft cores. Within each 50 ms batch,
bursts are merged: heartbeats, appends, commits, applies and client
requests of the same type on the same link become one event. That event
has `count` and the fields of the last one.

```json
{"seq": 812, "t": 1797094872091.5, "node": 1, "type": "append_sent",
 "term": 3, "from": 1, "to": 4, "index": 57, "log_term": 3, "commit": 56, "count": 4}
```

Common fields: `seq` (per node), `t`, `node`, `type`, `term`. These are
present when relevant: `role`, `leader`, `from`, `to`, `peer`, `index`,
`log_term`, `commit`, `offset`, `count`, `reject`, `pre_vote` and `detail`.

| Type | Meaning |
|---|---|
| `state_change` | a role change (`role`: follower, pre_candidate, candidate or leader), with `leader` |
| `term_change` | the node's term changed |
| `election_start` | the election timer fired (`pre_vote` for a pre-election) |
| `vote_request`, `vote_response` | a (pre-)vote request sent (`from` → `to`), or its answer (`reject`) |
| `vote_granted` | this node granted its vote to `peer` |
| `append_sent`, `append_response` | AppendEntries carrying entries, and its answer (`reject`, `index`) |
| `heartbeat`, `heartbeat_response` | an empty AppendEntries, and its answer |
| `snapshot_sent` | InstallSnapshot chunk (`index`, `offset`) |
| `timeout_now` | the leader tells the transfer target to campaign |
| `commit_advance` | the commit index moved to `commit` |
| `apply` | entries up to `index` applied to the state machine |
| `log_truncate` | conflicting entries from `index` on were erased |
| `snapshot_taken`, `snapshot_installed` | log compaction, or a snapshot received, up to `index` |
| `conf_change` | the configuration changed (`detail`) |
| `transfer_start`, `transfer_abort` | leadership transfer to `peer` |
| `check_quorum_step_down` | a leader that lost its majority stepped down |
| `msg_dropped` | the transport dropped a message (`detail`: why, such as a link rule) |
| `node_start`, `crash` | the process started, or a crash was injected |
| `client_request`, `client_response` | a KV request arrived, or was answered |
| `setting_change` | PreVote, CheckQuorum or the time dilation changed |
| `overflow` | the node's event buffer overflowed and `count` events were lost |

### Action

```json
{"kind": "kill", "node": 3, "detail": "killed n3", "source": "api", "ok": true}
```

`kind` is one of these: kill, restart, wipe, partition, links, heal,
transfer, add, remove, config, kv, bench, recording. A scenario step
uses its own action name. `source` is `api` or `scenario`. When `ok` is
false, `error` says why. KV actions carry `latency_ms`.

## Types

### ClusterView

```json
{
  "nodes": [NodeView...],
  "leader": 1, "term": 4,
  "config": {"time_dilation": 1, "pre_vote": true, "check_quorum": true},
  "network": {"groups": [[1, 2]], "links": [LinkRule...]},
  "managed": true
}
```

`leader` is the node that reports itself leader in the highest term (0 if
there is none). `managed` means the gateway runs the processes.

### NodeView

| Field | |
|---|---|
| `id`, `addr` | |
| `running`, `pid` | whether the process is running, and its PID |
| `reachable` | whether it answered its last status request (every 200 ms) |
| `status` | its last answer (NodeStatus), possibly from before it stopped answering |
| `status_age_ms` | how old `status` is |

**NodeStatus** has these fields:
- `id`, `role`, `term`, `vote`, `leader`;
- `commit`, `applied`, `first_index`, `last_index`, `last_term`, `snapshot_index`;
- `voters`, `learners`, `members` (ID → address);
- `pre_vote`, `check_quorum`, `time_dilation`, `tick_us`;
- `election_elapsed`, `election_timeout`, `heartbeat_elapsed`, in ticks: the
  election-timer ring;
- `lead_transferee`;
- `progress` (on the leader, one per member: `id`, `match`, `next`, `state`
  (probe, replicate, snapshot), `inflight`, `learner`, `recent_active`,
  `pending_snapshot`, `snapshot_sent`);
- `log`, the last 48 entries (`index`, `term`, `conf`, `summary`);
- `keys`, `snapshots_taken`, `snapshots_installed`, `events_dropped`,
  `messages_dropped`;
- `link_rules`, the rules in force on this node, where `from` is the node
  itself and `block_in` means messages from `to` are dropped on arrival.

### LinkRule

```json
{"from": 1, "to": 2, "block": false, "drop_percent": 10, "duplicate_percent": 0,
 "delay_ms": 100, "jitter_ms": 20, "reorder_percent": 5}
```

Fields with a zero value can be left out. A reordered message is held
back an extra 2 × (delay + jitter), and at least 20 ms, so later ones
overtake it. Rules act at the sender, so a node that crashes loses the
messages it was holding back.

### Config

`{"time_dilation": 1, "pre_vote": true, "check_quorum": true}`

### KVResult

```json
{"op": "get", "key": "color", "found": true, "value": "green",
 "node": 1, "term": 4, "index": 57, "consistency": "linearizable",
 "latency_ms": 3.2, "pinned": false}
```

- `node`, `term` and `index` say which node served the request, and at what
  point of its log.
- `found` says whether the key existed, for get, delete and CAS; it is
  always false on a put.
- `deleted` appears on deletes.
- `swapped` appears on CAS. There `value` is the value before the swap.

### ScenarioState

```json
{"name": "1-leader-crash", "title": "Leader crash and re-election",
 "status": "playing", "step": 4, "steps": 11, "say": "Kill the leader's process...",
 "log": [{"step": 0, "action": "reset", "say": "...", "ok": true, "detail": "5 nodes running, n1 leads term 2; ..."}],
 "failures": [], "started": 1797094872091.5}
```

`status` is idle, playing, paused, done or stopped. `step` is the index of
the current step, from 0. `failures` lists the expectations that did not
hold: a scenario that ends `done` with none has shown what it claims.

### BenchState

A BenchUpdate plus `samples`, every sample so far.

### BenchUpdate

| Field | |
|---|---|
| `state` | running, done, stopped or failed (`error` says why) |
| `config` | `clients`, `read_ratio`, `value_size`, `keys`, `key_prefix` |
| `duration_s`, `started` | |
| `sample` | the latest sample (in `bench` messages): `elapsed_s`, `t`, `ops`, `errors`, `ops_per_s`, `latency` |
| `result` | at the end: `seconds`, `ops`, `errors`, `ops_per_s`, and `latency`, `read_latency`, `write_latency` |

A latency is `{"count", "mean_ms", "p50_ms", "p90_ms", "p95_ms", "p99_ms",
"p999_ms", "max_ms"}`.

## Scenario files

A scenario is a JSON file in `scenarios/`, named for its file:

```json
{
  "title": "Leader crash and re-election",
  "description": "One paragraph for the list.",
  "steps": [
    {"action": "reset", "say": "Five servers, one leader."},
    {"action": "wait", "until": "leader", "as": "old", "hold": 0},
    {"action": "kill", "node": "$old", "say": "Kill the leader."},
    {"action": "wait", "until": "leader", "except": ["$old"], "timeout": 15}
  ]
}
```

Each step does its `action` while the dashboard shows `say`. Then it pauses
for `hold` seconds (default 2). Node fields take:
- `n3` or `3`;
- `leader`;
- `follower` (the lowest-numbered running follower);
- `$name`, a node that an earlier step bound with `"as": "name"`.

Unknown fields, actions and conditions, and names used before they are
bound, are errors when the file loads.

| Action | Fields | Does |
|---|---|---|
| `say` (default) | | nothing: narration only |
| `reset` | `config` | every node running, no faults, the default settings (or `config`'s), and a leader. Clears the bindings. Start every scenario with it. |
| `config` | `config` | `{"time_dilation", "pre_vote", "check_quorum"}` |
| `kill`, `restart`, `wipe` | `node` | as in the chaos API |
| `transfer` | `node`, `timeout` | leadership transfer |
| `pick` | `node`, `as` | binds a node, such as the current follower, by name |
| `partition` | `groups` | as in the API, with node references. `"others"` stands for every node not named. |
| `isolate` | `node` | partitions that node off |
| `links` | `rules` | replaces the link rules. `from` and `to` are node references, and `"*"` means every other node. |
| `heal` | | removes the network faults (stopped nodes stay down) |
| `put`, `get` | `key`, `value`, `node` (pin), `consistency`, `timeout`, `expect` (`ok`, `fail` or `absent`), `expect_value` | a KV request, checked |
| `load` | `seconds`, `rate` | writes `rate` keys a second in the background |
| `fill` | `count`, `timeout` | writes `count` keys (`fill-00000`... with `value N`) as fast as 8 clients can |
| `wait` | `until`, `timeout` (default 30 s) | waits for a condition (see below) |
| `mark` | `as` | records the leader, the term and each node's term, for `expect` |
| `expect` | `mark`, `leader_changed`, `term_changed`, `node`, `role`, `snapshot_installed`, `leader` | checks predicates now. `term_changed` with a `node` compares that node's term. |

| `until` | Fields | Holds when |
|---|---|---|
| `leader` | `among`, `except`, `as` | there is a leader, from `among` and not in `except`. `as` binds it. |
| `caught_up` | `node` | the node has applied up to the leader's commit index. With no `node`, every running node has. |
| `term_above` | `node`, `mark`, `by` | the node's term is at least `by` above the mark's term |
| `snapshot` | `node` | the node (by default the leader) holds a snapshot |
| `role` | `node`, `role` | the node has that role |

A step that fails is logged in `failures`, and the scenario goes on.
