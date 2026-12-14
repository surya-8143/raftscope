// Helpers shared by the cluster views (live and replay).

import type { ClusterView, LinkRule, Network, NodeView, RaftEvent } from '../api/types'

/** Role colors, fixed by the design: follower slate, candidate amber,
 * leader emerald, down red. Each is always shown with its role's name. */
export const roleColor: Record<string, string> = {
  follower: '#94a3b8',
  pre_candidate: '#fcd34d',
  candidate: '#f59e0b',
  leader: '#34d399',
  down: '#ef4444',
}

export type NodeRole = 'follower' | 'pre_candidate' | 'candidate' | 'leader' | 'down'

export function nodeRole(n: NodeView): NodeRole {
  if (!n.reachable || !n.status) return 'down'
  const r = n.status.role
  return r === 'leader' || r === 'candidate' || r === 'pre_candidate' ? r : 'follower'
}

export const roleLabel: Record<NodeRole, string> = {
  follower: 'follower',
  pre_candidate: 'pre-candidate',
  candidate: 'candidate',
  leader: 'leader',
  down: 'down',
}

/** Message-dot styles: three hues that stay apart for every color-vision
 * type, each with its own shape; heartbeats are a recessive slate dot. */
export type DotShape = 'circle' | 'diamond' | 'square' | 'dot'
export interface DotStyle {
  color: string
  shape: DotShape
  label: string
}
export const dotStyles: Record<string, DotStyle> = {
  append_sent: { color: '#338ced', shape: 'circle', label: 'append' },
  append_response: { color: '#338ced', shape: 'dot', label: 'append reply' },
  snapshot_sent: { color: '#338ced', shape: 'square', label: 'snapshot chunk' },
  vote_request: { color: '#e76624', shape: 'diamond', label: 'vote request' },
  vote_response: { color: '#00a888', shape: 'square', label: 'vote reply' },
  timeout_now: { color: '#e76624', shape: 'circle', label: 'timeout now' },
  heartbeat: { color: '#64748b', shape: 'dot', label: 'heartbeat' },
  heartbeat_response: { color: '#64748b', shape: 'dot', label: 'heartbeat reply' },
}

export function inGroup(network: Network, id: number): number {
  const groups = network.groups ?? []
  for (let i = 0; i < groups.length; i++) if (groups[i].includes(id)) return i
  return -1 // the group of every node not listed
}

export function partitioned(network: Network, a: number, b: number): boolean {
  if (!network.groups?.length) return false
  return inGroup(network, a) !== inGroup(network, b)
}

export function linkRule(network: Network, from: number, to: number): LinkRule | undefined {
  return network.links?.find((l) => l.from === from && l.to === to)
}

/** Whether messages from → to are dropped entirely. */
export function blocked(network: Network, from: number, to: number): boolean {
  return partitioned(network, from, to) || !!linkRule(network, from, to)?.block
}

export function faulty(rule: LinkRule | undefined): boolean {
  return !!rule && !!(rule.drop_percent || rule.delay_ms || rule.jitter_ms || rule.duplicate_percent || rule.reorder_percent)
}

/** How long a message dot takes to cross, in ms: longer when the clocks
 * are slowed down, so single messages can be followed. */
export function travelMs(dilation: number): number {
  return Math.min(1600, Math.max(320, 320 * Math.sqrt(dilation)))
}

/** The peers a coalesced heartbeat (to = 0) went to. */
export function heartbeatTargets(cv: ClusterView, from: number): number[] {
  const st = cv.nodes.find((n) => n.id === from)?.status
  const members = st ? [...st.voters, ...st.learners] : cv.nodes.map((n) => n.id)
  return members.filter((id) => id !== from)
}

/**
 * Estimates each node's election timer at time now, as a fraction of its
 * timeout. The last status gives the elapsed ticks when it was taken;
 * messages from a leader and election starts seen since reset it.
 */
export function timerFractions(cv: ClusterView, statusAt: number, events: RaftEvent[], now: number): Map<number, number> {
  const out = new Map<number, number>()
  const resets = new Map<number, number>()
  for (let i = events.length - 1; i >= 0; i--) {
    const e = events[i]
    if (e.t > now) continue
    if (e.t < statusAt - 2000) break
    const mark = (id: number) => {
      if (!resets.has(id)) resets.set(id, e.t)
    }
    if (e.type === 'election_start') mark(e.node)
    else if ((e.type === 'heartbeat' || e.type === 'append_sent' || e.type === 'snapshot_sent') && e.from) {
      const targets = e.to ? [e.to] : heartbeatTargets(cv, e.from)
      for (const to of targets) if (!blocked(cv.network, e.from, to)) mark(to)
    }
  }
  for (const n of cv.nodes) {
    const s = n.status
    if (!s || !n.reachable || s.role === 'leader' || !s.election_timeout) continue
    const tickMs = (s.tick_us / 1000) * Math.max(1, s.time_dilation)
    let start = statusAt - (n.status_age_ms ?? 0) - s.election_elapsed * tickMs
    const r = resets.get(n.id)
    if (r !== undefined && r > start) start = r
    out.set(n.id, Math.min(1, Math.max(0, (now - start) / tickMs / s.election_timeout)))
  }
  return out
}

export function nodeName(id: number | undefined): string {
  return id ? `n${id}` : '—'
}
