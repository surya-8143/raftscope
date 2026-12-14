// Types of the gateway API (docs/API.md).

export interface ClusterView {
  nodes: NodeView[]
  leader: number
  term: number
  config: Config
  network: Network
  managed: boolean
}

export interface NodeView {
  id: number
  addr: string
  running: boolean
  pid?: number
  reachable: boolean
  status?: NodeStatus
  status_age_ms?: number
}

export type Role = 'follower' | 'pre_candidate' | 'candidate' | 'leader' | string

export interface NodeStatus {
  id: number
  role: Role
  term: number
  vote: number
  leader: number
  commit: number
  applied: number
  first_index: number
  last_index: number
  last_term: number
  snapshot_index: number
  voters: number[]
  learners: number[]
  pre_vote: boolean
  check_quorum: boolean
  lead_transferee?: number
  time_dilation: number
  tick_us: number
  election_elapsed: number
  election_timeout: number
  heartbeat_elapsed: number
  progress?: Progress[]
  log: LogEntry[]
  keys: number
  snapshots_taken: number
  snapshots_installed: number
  events_dropped: number
  messages_dropped: number
  members: Record<string, string>
  link_rules?: LinkRule[]
}

export interface Progress {
  id: number
  match: number
  next: number
  state: string
  inflight: number
  learner?: boolean
  recent_active: boolean
  pending_snapshot?: number
  snapshot_sent?: number
}

export interface LogEntry {
  index: number
  term: number
  conf?: boolean
  summary: string
}

export interface LinkRule {
  from: number
  to: number
  block?: boolean
  block_in?: boolean
  drop_percent?: number
  duplicate_percent?: number
  delay_ms?: number
  jitter_ms?: number
  reorder_percent?: number
}

export interface Config {
  time_dilation: number
  pre_vote: boolean
  check_quorum: boolean
}

export interface Network {
  groups?: number[][]
  links?: LinkRule[]
}

export interface RaftEvent {
  seq: number
  t: number
  node: number
  type: string
  term?: number
  role?: string
  leader?: number
  from?: number
  to?: number
  peer?: number
  index?: number
  log_term?: number
  commit?: number
  offset?: number
  count?: number
  reject?: boolean
  pre_vote?: boolean
  detail?: string
}

export interface Action {
  kind: string
  node?: number
  detail: string
  source: string
  ok: boolean
  error?: string
  latency_ms?: number
}

export interface StepLog {
  step: number
  action: string
  say?: string
  ok: boolean
  detail?: string
}

export interface ScenarioState {
  name?: string
  title?: string
  status: 'idle' | 'playing' | 'paused' | 'done' | 'stopped'
  step: number
  steps: number
  say?: string
  log: StepLog[]
  failures: string[]
  started?: number
}

export interface ScenarioInfo {
  name: string
  title: string
  description: string
  steps: number
}

export interface Latency {
  count: number
  mean_ms: number
  p50_ms: number
  p90_ms: number
  p95_ms: number
  p99_ms: number
  p999_ms: number
  max_ms: number
}

export interface BenchSample {
  elapsed_s: number
  t: number
  ops: number
  errors: number
  ops_per_s: number
  latency: Latency
}

export interface BenchConfig {
  clients: number
  read_ratio: number
  value_size: number
  keys: number
  key_prefix: string
}

export interface BenchResult {
  seconds: number
  ops: number
  errors: number
  ops_per_s: number
  latency: Latency
  read_latency: Latency
  write_latency: Latency
}

export interface BenchUpdate {
  state: 'idle' | 'running' | 'done' | 'stopped' | 'failed'
  config: BenchConfig
  duration_s: number
  started: number
  sample?: BenchSample
  result?: BenchResult
  error?: string
}

export interface BenchState extends BenchUpdate {
  samples: BenchSample[]
}

export interface KVResult {
  op: string
  key: string
  found: boolean
  value?: string
  deleted?: boolean
  swapped?: boolean
  node: number
  term: number
  index: number
  consistency?: string
  latency_ms: number
  pinned?: boolean
}

export interface NodeKeys {
  node: number
  applied: number
  keys: number
  truncated: boolean
  entries: { key: string; value: string }[]
  error?: string
}

export interface RecordingInfo {
  name: string
  bytes: number
  modified: string
  current: boolean
}

export interface OK {
  ok: boolean
  detail: string
  node?: number
}

export interface Message {
  type: 'hello' | 'status' | 'events' | 'action' | 'scenario' | 'bench' | 'overflow' | 'error'
  t: number
  cluster?: ClusterView
  events?: RaftEvent[]
  action?: Action
  scenario?: ScenarioState
  bench?: BenchUpdate
  dropped?: number
  error?: string
  recording?: string
  version?: number
}
