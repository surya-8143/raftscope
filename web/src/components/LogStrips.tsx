import { memo } from 'react'
import type { ClusterView, LogEntry } from '../api/types'
import { nodeName, nodeRole, roleColor } from '../lib/cluster'

// Terms are told apart by number; color only says how recent a term is
// (one hue, brightest for the current term).
const recency = ['#338ced', '#2370cd', '#1b64be', '#1757ac', '#0f4a96', '#0e3d7e']

const COLUMNS = 28

function LogStripsImpl({ cluster }: { cluster: ClusterView }) {
  const nodes = cluster.nodes
  const last = Math.max(0, ...nodes.map((n) => n.status?.last_index ?? 0))
  const first = Math.max(1, last - COLUMNS + 1)
  const cols: number[] = []
  for (let i = first; i <= last; i++) cols.push(i)

  // The leader's log is the reference: an entry with another term at the
  // same index is divergent (it will be erased).
  const leader = nodes.find((n) => n.id === cluster.leader)?.status
  const leaderTerms = new Map<number, number>()
  for (const e of leader?.log ?? []) leaderTerms.set(e.index, e.term)
  const maxTerm = cluster.term || Math.max(0, ...nodes.map((n) => n.status?.term ?? 0))

  return (
    <div className="overflow-x-auto">
      <table className="w-full border-separate border-spacing-y-1 text-xs">
        <caption className="sr-only">Log of each node, by index</caption>
        <thead>
          <tr className="text-slate-500">
            <th className="w-12 text-left font-normal">index</th>
            {cols.map((i) => (
              <th key={i} className="font-mono font-normal" style={{ minWidth: 22 }}>
                {i % 5 === 0 || i === first || i === last ? i : ''}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {nodes.map((n) => {
            const st = n.status
            const role = nodeRole(n)
            const byIndex = new Map<number, LogEntry>()
            for (const e of st?.log ?? []) byIndex.set(e.index, e)
            return (
              <tr key={n.id}>
                <th className="pr-2 text-left font-mono font-semibold" style={{ color: roleColor[role] }}>
                  {nodeName(n.id)}
                </th>
                {cols.map((i) => {
                  if (!st) return <td key={i} />
                  const e = byIndex.get(i)
                  const compacted = i <= st.snapshot_index && !e
                  const missing = i > st.last_index
                  const lt = leaderTerms.get(i)
                  const divergent = !!e && lt !== undefined && lt !== e.term
                  const committed = i <= st.commit
                  const title = e
                    ? `${nodeName(n.id)} #${i}, term ${e.term}${e.conf ? ', configuration' : ''}: ${e.summary}${committed ? ' (committed)' : ''}${i <= st.applied ? ' (applied)' : ''}${divergent ? ' — conflicts with the leader' : ''}`
                    : compacted
                      ? `${nodeName(n.id)} #${i}: in the snapshot (log compacted up to ${st.snapshot_index})`
                      : `${nodeName(n.id)} #${i}: not in its log`
                  let bg = 'transparent'
                  if (e) bg = recency[Math.min(recency.length - 1, Math.max(0, maxTerm - e.term))]
                  return (
                    <td key={i} className="p-0">
                      <div
                        title={title}
                        className={`relative flex h-6 items-center justify-center rounded-sm font-mono text-[10px] ${
                          e ? 'text-white' : compacted ? 'bg-[repeating-linear-gradient(135deg,#1e293b_0_3px,#0f172a_3px_6px)] text-slate-500' : missing ? 'border border-dashed border-slate-800' : 'bg-slate-900 text-slate-600'
                        } ${e && !committed ? 'opacity-50' : ''} ${divergent ? 'ring-2 ring-red-500' : ''}`}
                        style={{ background: e ? bg : undefined }}
                      >
                        {e ? (e.conf ? 'C' : e.term) : ''}
                        {i === st.commit && <span className="absolute -bottom-1 left-0 right-0 h-0.5 bg-emerald-400" aria-hidden />}
                      </div>
                    </td>
                  )
                })}
              </tr>
            )
          })}
        </tbody>
      </table>
      <p className="mt-1 flex flex-wrap gap-x-4 text-xs text-slate-500">
        <span>number = term of the entry, brighter = more recent</span>
        <span>faded = not committed</span>
        <span>
          <span className="mr-1 inline-block h-0.5 w-3 bg-emerald-400 align-middle" />
          commit index
        </span>
        <span>
          <span className="mr-1 inline-block h-2.5 w-2.5 rounded-sm align-middle ring-2 ring-red-500" />
          conflicts with the leader
        </span>
        <span>
          <span className="mr-1 inline-block h-2.5 w-2.5 rounded-sm bg-[repeating-linear-gradient(135deg,#334155_0_2px,#0f172a_2px_4px)] align-middle" />
          compacted into a snapshot
        </span>
      </p>
    </div>
  )
}

export const LogStrips = memo(LogStripsImpl)
