import type { RaftEvent } from '../api/types'
import { nodeName } from './cluster'

export type EventGroup = 'election' | 'replication' | 'commit' | 'membership' | 'fault' | 'client' | 'other'

export const groupOf: Record<string, EventGroup> = {
  state_change: 'election',
  term_change: 'election',
  election_start: 'election',
  vote_request: 'election',
  vote_response: 'election',
  vote_granted: 'election',
  check_quorum_step_down: 'election',
  timeout_now: 'election',
  transfer_start: 'election',
  transfer_abort: 'election',
  append_sent: 'replication',
  append_response: 'replication',
  heartbeat: 'replication',
  heartbeat_response: 'replication',
  snapshot_sent: 'replication',
  log_truncate: 'replication',
  commit_advance: 'commit',
  apply: 'commit',
  snapshot_taken: 'commit',
  snapshot_installed: 'commit',
  conf_change: 'membership',
  node_start: 'fault',
  crash: 'fault',
  msg_dropped: 'fault',
  overflow: 'fault',
  setting_change: 'other',
  client_request: 'client',
  client_response: 'client',
}

export const groupLabels: Record<EventGroup, string> = {
  election: 'Elections',
  replication: 'Replication',
  commit: 'Commits',
  membership: 'Membership',
  fault: 'Faults',
  client: 'Clients',
  other: 'Settings',
}

const times = (e: RaftEvent) => (e.count && e.count > 1 ? ` ×${e.count}` : '')

/** One line of plain language for an event. */
export function describeEvent(e: RaftEvent): string {
  const from = nodeName(e.from)
  const to = e.to ? nodeName(e.to) : 'all'
  const pre = e.pre_vote ? 'pre-' : ''
  switch (e.type) {
    case 'state_change':
      return `became ${e.role?.replace('_', '-') ?? '?'}${e.leader ? ` (leader ${nodeName(e.leader)})` : ''} in term ${e.term ?? '?'}`
    case 'term_change':
      return `term is now ${e.term}`
    case 'election_start':
      return `election timer fired: starts a ${pre}election for term ${e.term}`
    case 'vote_request':
      return `${from} → ${to}: ${pre}vote request, term ${e.term}, last log ${e.index}/${e.log_term}`
    case 'vote_response':
      return `${from} → ${to}: ${pre}vote ${e.reject ? 'refused' : 'granted'} (term ${e.term})`
    case 'vote_granted':
      return `voted for ${nodeName(e.peer)} in term ${e.term}`
    case 'append_sent':
      return `${from} → ${to}: ${e.count ?? 0} entries after ${e.index}, commit ${e.commit}`
    case 'append_response':
      return `${from} → ${to}: ${e.reject ? `rejected (hint ${e.index})` : `matched up to ${e.index}`}${e.detail ? `, ${e.detail}` : ''}`
    case 'heartbeat':
      return `${from} → ${to}: heartbeat${times(e)}, commit ${e.commit}`
    case 'heartbeat_response':
      return `${from} → ${to}: heartbeat reply`
    case 'snapshot_sent':
      return `${from} → ${to}: snapshot up to ${e.index}, chunk at ${e.offset}`
    case 'timeout_now':
      return `${from} → ${to}: take over leadership now`
    case 'commit_advance':
      return `commit index → ${e.commit ?? e.index}${times(e)}`
    case 'apply':
      return `applied up to ${e.index}${times(e)}`
    case 'log_truncate':
      return `erased conflicting entries from ${e.index} on`
    case 'snapshot_taken':
      return `took a snapshot up to ${e.index} and compacted its log`
    case 'snapshot_installed':
      return `installed a snapshot up to ${e.index}`
    case 'conf_change':
      return `configuration: ${e.detail ?? ''}`
    case 'transfer_start':
      return `leadership transfer to ${nodeName(e.peer)}`
    case 'transfer_abort':
      return `leadership transfer to ${nodeName(e.peer)} abandoned`
    case 'check_quorum_step_down':
      return 'lost contact with a majority: steps down (CheckQuorum)'
    case 'msg_dropped':
      return `${from} → ${to}: message dropped${e.detail ? ` (${e.detail})` : ''}`
    case 'node_start':
      return `started${e.detail ? `: ${e.detail}` : ''}`
    case 'crash':
      return 'crash injected'
    case 'client_request':
      return `client request${times(e)}${e.detail ? `: ${e.detail}` : ''}`
    case 'client_response':
      return `client response${times(e)}${e.detail ? `: ${e.detail}` : ''}`
    case 'setting_change':
      return `setting changed: ${e.detail ?? ''}`
    case 'overflow':
      return `event buffer overflowed: ${e.count} events lost`
    default:
      return e.type + (e.detail ? `: ${e.detail}` : '')
  }
}

export function clockTime(t: number): string {
  const d = new Date(t)
  return `${d.toLocaleTimeString([], { hour12: false })}.${String(d.getMilliseconds()).padStart(3, '0')}`
}
