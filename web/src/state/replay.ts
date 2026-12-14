// A loaded recording, indexed so that any moment can be redrawn quickly.

import type { ClusterView, Message, RaftEvent, ScenarioState } from '../api/types'
import type { TimedAction } from './live'

export interface Recording {
  name: string
  start: number
  end: number
  snapshots: { t: number; cluster: ClusterView }[]
  events: RaftEvent[]
  actions: TimedAction[]
  scenarios: { t: number; scenario: ScenarioState }[]
  lines: number
  skipped: number
}

export function parseRecording(name: string, text: string): Recording {
  const rec: Recording = { name, start: Infinity, end: -Infinity, snapshots: [], events: [], actions: [], scenarios: [], lines: 0, skipped: 0 }
  for (const line of text.split('\n')) {
    if (!line.trim()) continue
    rec.lines++
    let m: Message
    try {
      m = JSON.parse(line) as Message
    } catch {
      rec.skipped++
      continue
    }
    rec.start = Math.min(rec.start, m.t)
    rec.end = Math.max(rec.end, m.t)
    if ((m.type === 'hello' || m.type === 'status') && m.cluster) rec.snapshots.push({ t: m.t, cluster: m.cluster })
    if (m.type === 'events' && m.events) rec.events.push(...m.events)
    if (m.type === 'action' && m.action) rec.actions.push({ ...m.action, t: m.t })
    if ((m.type === 'scenario' || m.type === 'hello') && m.scenario) rec.scenarios.push({ t: m.t, scenario: m.scenario })
  }
  rec.events.sort((a, b) => a.t - b.t)
  if (rec.events.length) rec.end = Math.max(rec.end, rec.events[rec.events.length - 1].t)
  if (!rec.snapshots.length) throw new Error('this file holds no cluster status: is it a RaftScope recording?')
  return rec
}

/** Index of the last item with t <= at, or -1. */
export function lastAt<T>(items: T[], at: number, t: (x: T) => number): number {
  let lo = 0
  let hi = items.length - 1
  let ans = -1
  while (lo <= hi) {
    const mid = (lo + hi) >> 1
    if (t(items[mid]) <= at) {
      ans = mid
      lo = mid + 1
    } else hi = mid - 1
  }
  return ans
}
