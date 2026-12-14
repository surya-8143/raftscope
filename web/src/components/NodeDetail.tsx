import type { ClusterView } from '../api/types'
import { nodeName, nodeRole, roleColor, roleLabel } from '../lib/cluster'

export function NodeDetail({ cluster, id }: { cluster: ClusterView; id: number }) {
  const n = cluster.nodes.find((m) => m.id === id)
  if (!n) return null
  const st = n.status
  const role = nodeRole(n)
  const rows: [string, string | number][] = st
    ? [
        ['term', st.term],
        ['voted for', nodeName(st.vote)],
        ['leader', nodeName(st.leader)],
        ['log', `${st.first_index}…${st.last_index} (last term ${st.last_term})`],
        ['commit / applied', `${st.commit} / ${st.applied}`],
        ['snapshot', st.snapshot_index ? `up to ${st.snapshot_index}` : 'none'],
        ['snapshots taken / installed', `${st.snapshots_taken} / ${st.snapshots_installed}`],
        ['keys', st.keys],
        ['voters', st.voters.map(nodeName).join(' ')],
        ['learners', st.learners.map(nodeName).join(' ') || 'none'],
        ['messages dropped', st.messages_dropped],
      ]
    : []
  return (
    <div className="flex flex-col gap-2 text-sm">
      <h3 className="font-semibold">
        <span className="font-mono" style={{ color: roleColor[role] }}>
          {nodeName(n.id)}
        </span>{' '}
        <span className="text-slate-400">
          {roleLabel[role]} · {n.addr}
          {n.pid ? ` · pid ${n.pid}` : ''}
        </span>
      </h3>
      {!st && <p className="text-slate-400">No status yet.</p>}
      {st && (
        <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-0.5 text-xs">
          {rows.map(([k, v]) => (
            <div key={k} className="contents">
              <dt className="text-slate-500">{k}</dt>
              <dd className="font-mono text-slate-200">{v}</dd>
            </div>
          ))}
        </dl>
      )}
      {st?.progress && st.progress.length > 0 && (
        <table className="mt-1 text-xs">
          <caption className="text-left text-slate-500">Replication progress (the leader's view)</caption>
          <thead>
            <tr className="text-slate-500">
              <th className="text-left font-normal">peer</th>
              <th className="text-right font-normal">match</th>
              <th className="text-right font-normal">next</th>
              <th className="pl-2 text-left font-normal">state</th>
              <th className="text-right font-normal">in flight</th>
            </tr>
          </thead>
          <tbody className="font-mono">
            {st.progress.map((p) => (
              <tr key={p.id} className={p.recent_active ? '' : 'text-slate-500'}>
                <td>
                  {nodeName(p.id)}
                  {p.learner ? ' (learner)' : ''}
                </td>
                <td className="text-right">{p.match}</td>
                <td className="text-right">{p.next}</td>
                <td className="pl-2">{p.state}</td>
                <td className="text-right">{p.inflight}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  )
}
