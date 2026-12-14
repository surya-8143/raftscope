import { memo, useMemo, useState } from 'react'
import type { RaftEvent } from '../api/types'
import type { TimedAction } from '../state/live'
import { nodeName } from '../lib/cluster'
import { clockTime, describeEvent, groupLabels, groupOf, type EventGroup } from '../lib/describe'

type Row = { kind: 'event'; t: number; e: RaftEvent } | { kind: 'action'; t: number; a: TimedAction }

const LIMIT = 250
const defaultGroups: EventGroup[] = ['election', 'commit', 'membership', 'fault', 'other']

function TimelineImpl({ events, actions, now }: { events: RaftEvent[]; actions: TimedAction[]; now?: number }) {
  const [groups, setGroups] = useState<Set<EventGroup>>(new Set(defaultGroups))
  const [showActions, setShowActions] = useState(true)
  const [node, setNode] = useState(0)

  const nodes = useMemo(() => [...new Set(events.map((e) => e.node))].sort((a, b) => a - b), [events])
  const rows = useMemo(() => {
    const out: Row[] = []
    const upTo = now ?? Infinity
    for (let i = events.length - 1; i >= 0 && out.length < LIMIT; i--) {
      const e = events[i]
      if (e.t > upTo) continue
      if (!groups.has(groupOf[e.type] ?? 'other')) continue
      if (node && e.node !== node) continue
      out.push({ kind: 'event', t: e.t, e })
    }
    if (showActions) {
      for (let i = actions.length - 1, n = 0; i >= 0 && n < LIMIT; i--) {
        const a = actions[i]
        if (a.t > upTo) continue
        if (node && a.node && a.node !== node) continue
        out.push({ kind: 'action', t: a.t, a })
        n++
      }
    }
    return out.sort((a, b) => b.t - a.t).slice(0, LIMIT)
  }, [events, actions, groups, node, showActions, now])

  const toggle = (g: EventGroup) => {
    const next = new Set(groups)
    if (next.has(g)) next.delete(g)
    else next.add(g)
    setGroups(next)
  }

  return (
    <div className="flex min-h-0 flex-col gap-2">
      <div className="flex flex-wrap items-center gap-1.5 text-xs" role="group" aria-label="Filter events">
        <button type="button" onClick={() => setShowActions(!showActions)} className={`chip ${showActions ? 'chip-on' : ''}`} aria-pressed={showActions}>
          Actions
        </button>
        {(Object.keys(groupLabels) as EventGroup[]).map((g) => (
          <button key={g} type="button" onClick={() => toggle(g)} className={`chip ${groups.has(g) ? 'chip-on' : ''}`} aria-pressed={groups.has(g)}>
            {groupLabels[g]}
          </button>
        ))}
        <select value={node} onChange={(e) => setNode(Number(e.target.value))} className="input ml-auto py-0.5 text-xs" aria-label="Node">
          <option value={0}>all nodes</option>
          {nodes.map((n) => (
            <option key={n} value={n}>
              {nodeName(n)}
            </option>
          ))}
        </select>
      </div>
      <ol className="min-h-0 flex-1 overflow-y-auto font-mono text-xs leading-5" aria-live="off">
        {rows.length === 0 && (
          <li className="text-slate-500">
            {events.length + actions.length === 0 ? 'No events yet.' : 'Nothing here matches the filters: a healthy cluster only sends heartbeats and replication. Turn on Replication to see them.'}
          </li>
        )}
        {rows.map((r) =>
          r.kind === 'event' ? (
            <li key={`e${r.e.node}-${r.e.seq}`} className="flex gap-2 text-slate-300">
              <span className="shrink-0 text-slate-600">{clockTime(r.t)}</span>
              <span className="w-7 shrink-0 text-slate-400">{nodeName(r.e.node)}</span>
              <span className="min-w-0 break-words">{describeEvent(r.e)}</span>
            </li>
          ) : (
            <li key={`a${r.t}-${r.a.kind}-${r.a.detail}`} className={`flex gap-2 ${r.a.ok ? 'text-sky-300' : 'text-red-300'}`}>
              <span className="shrink-0 text-slate-600">{clockTime(r.t)}</span>
              <span className="w-7 shrink-0">{r.a.source === 'scenario' ? '▶' : '⚡'}</span>
              <span className="min-w-0 break-words">
                {r.a.kind}: {r.a.detail}
                {r.a.error ? ` — ${r.a.error}` : ''}
              </span>
            </li>
          ),
        )}
      </ol>
    </div>
  )
}

export const Timeline = memo(TimelineImpl)
