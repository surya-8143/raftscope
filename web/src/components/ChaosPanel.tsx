import { useState } from 'react'
import { api } from '../api/client'
import type { ClusterView } from '../api/types'
import { inGroup, nodeName, nodeRole, roleColor, roleLabel } from '../lib/cluster'
import { useRun } from '../lib/useRun'

const GROUPS = ['A', 'B', 'C'] as const
const SPEEDS = [1, 5, 20, 50, 100]

export function ChaosPanel({ cluster }: { cluster: ClusterView }) {
  const { pending, message, run } = useRun()
  const managed = cluster.managed
  const ids = cluster.nodes.map((n) => n.id)

  // The partition in force, as node → group index (0 = A); the one being
  // edited, if any, replaces it until it is applied.
  const current: Record<number, number> = {}
  const listed = cluster.network.groups ?? []
  for (const id of ids) {
    const i = inGroup(cluster.network, id)
    current[id] = i < 0 ? listed.length : i
  }
  const [draft, setDraft] = useState<Record<number, number> | null>(null)
  const groups = draft ?? current

  const applyPartition = () => {
    const out: number[][] = [[], [], []]
    for (const id of ids) out[Math.min(2, groups[id] ?? 0)].push(id)
    const nonEmpty = out.filter((g) => g.length > 0)
    setDraft(null)
    return run('partition', () => api.post('/api/chaos/partition', { groups: nonEmpty.length > 1 ? nonEmpty : [] }))
  }

  const dilation = cluster.config.time_dilation || 1
  const [speedDraft, setSpeedDraft] = useState<number | null>(null)
  const speed = speedDraft ?? dilation
  const setConfig = (body: object) => run('settings', () => api.put('/api/config', body), 'settings changed')
  const commitSpeed = () => {
    if (speedDraft !== null) setConfig({ time_dilation: speedDraft }).finally(() => setSpeedDraft(null))
  }

  const [target, setTarget] = useState(0)

  return (
    <div className="flex flex-col gap-4">
      <section aria-label="Nodes">
        <h3 className="section-title">Nodes</h3>
        <ul className="flex flex-col gap-1.5">
          {cluster.nodes.map((n) => {
            const role = nodeRole(n)
            const isLeader = cluster.leader === n.id
            return (
              <li key={n.id} className="grid grid-cols-[4.5rem_1fr] items-center gap-x-2">
                <span className="flex flex-col leading-tight">
                  <span className="font-mono font-semibold" style={{ color: roleColor[role] }}>
                    {nodeName(n.id)}
                  </span>
                  <span className="text-[11px] text-slate-400">{roleLabel[role]}</span>
                </span>
                <span className="flex flex-wrap gap-1">
                <button type="button" className="btn btn-danger btn-sm" disabled={!!pending || (!n.running && managed)} onClick={() => run(`kill ${nodeName(n.id)}`, () => api.post(`/api/chaos/kill/${n.id}`))} title="Kill the process: a crash">
                  Kill
                </button>
                <button type="button" className="btn btn-sm" disabled={!!pending || !managed || n.running} onClick={() => run(`restart ${nodeName(n.id)}`, () => api.post(`/api/chaos/restart/${n.id}`))}>
                  Restart
                </button>
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={!!pending || !managed || isLeader}
                  title={isLeader ? 'Transfer leadership away first' : 'Replace its disk: it rejoins empty and catches up'}
                  onClick={() => run(`wipe ${nodeName(n.id)}`, () => api.post(`/api/chaos/wipe/${n.id}`))}
                >
                  Wipe
                </button>
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={!!pending || !managed || isLeader || cluster.nodes.length <= 1}
                  title={isLeader ? 'Transfer leadership away first' : 'Remove it from the configuration'}
                  onClick={() => run(`remove ${nodeName(n.id)}`, () => api.del(`/api/cluster/nodes/${n.id}`))}
                >
                  Remove
                </button>
                </span>
              </li>
            )
          })}
        </ul>
        <div className="mt-2 flex flex-wrap gap-2">
          <button type="button" className="btn" disabled={!!pending || !managed} onClick={() => run('add a node', () => api.post('/api/cluster/nodes'))}>
            Add node
          </button>
          <button type="button" className="btn btn-danger" disabled={!!pending || !cluster.leader} onClick={() => run('kill the leader', () => api.post('/api/chaos/kill/leader'))}>
            Kill leader
          </button>
          <button type="button" className="btn btn-primary" disabled={!!pending} onClick={() => run('heal', () => api.post('/api/chaos/heal'))}>
            Heal all
          </button>
        </div>
      </section>

      <section aria-label="Partition">
        <h3 className="section-title">Partition</h3>
        <table className="text-sm">
          <thead>
            <tr className="text-xs text-slate-500">
              <th className="pr-3 text-left font-normal">node</th>
              {GROUPS.map((g) => (
                <th key={g} className="w-10 font-normal">
                  {g}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {ids.map((id) => (
              <tr key={id}>
                <td className="pr-3 font-mono">{nodeName(id)}</td>
                {GROUPS.map((g, i) => (
                  <td key={g} className="text-center">
                    <input
                      type="radio"
                      name={`group-${id}`}
                      aria-label={`${nodeName(id)} in group ${g}`}
                      checked={(groups[id] ?? 0) === i}
                      onChange={() => setDraft({ ...groups, [id]: i })}
                    />
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
        <div className="mt-2 flex gap-2">
          <button type="button" className="btn btn-primary" disabled={!!pending} onClick={applyPartition}>
            Apply partition
          </button>
          <button
            type="button"
            className="btn"
            disabled={!!pending}
            onClick={() => {
              setDraft(null)
              run('partition', () => api.post('/api/chaos/partition', { groups: [] }))
            }}
          >
            Remove
          </button>
          {draft && <span className="self-center text-xs text-amber-300">not applied yet</span>}
        </div>
        <p className="mt-1 text-xs text-slate-500">Click an edge in the cluster view to block, drop or delay one link.</p>
      </section>

      <section aria-label="Settings">
        <h3 className="section-title">Settings</h3>
        <label className="flex flex-col gap-1 text-sm">
          <span>
            Speed: clocks <span className="font-mono">{speed}x</span> slower
          </span>
          <input type="range" min={1} max={100} value={speed} onChange={(e) => setSpeedDraft(Number(e.target.value))} onPointerUp={commitSpeed} onKeyUp={commitSpeed} aria-label="Time dilation" />
        </label>
        <div className="mt-1 flex flex-wrap gap-1">
          {SPEEDS.map((s) => (
            <button key={s} type="button" className={`chip ${dilation === s ? 'chip-on' : ''}`} onClick={() => setConfig({ time_dilation: s })}>
              {s}x
            </button>
          ))}
        </div>
        <div className="mt-3 flex flex-col gap-1.5 text-sm">
          <label className="flex items-center gap-2">
            <input type="checkbox" checked={cluster.config.pre_vote} onChange={(e) => setConfig({ pre_vote: e.target.checked })} />
            PreVote <span className="text-xs text-slate-500">a candidate first checks that it could win</span>
          </label>
          <label className="flex items-center gap-2">
            <input type="checkbox" checked={cluster.config.check_quorum} onChange={(e) => setConfig({ check_quorum: e.target.checked })} />
            CheckQuorum <span className="text-xs text-slate-500">a leader without a majority steps down</span>
          </label>
        </div>
        <div className="mt-3 flex items-center gap-2">
          <select className="input" value={target} onChange={(e) => setTarget(Number(e.target.value))} aria-label="Transfer leadership to">
            <option value={0}>transfer leadership to…</option>
            {cluster.nodes
              .filter((n) => n.id !== cluster.leader && n.reachable)
              .map((n) => (
                <option key={n.id} value={n.id}>
                  {nodeName(n.id)}
                </option>
              ))}
          </select>
          <button type="button" className="btn" disabled={!!pending || !target} onClick={() => run('transfer', () => api.post('/api/cluster/transfer', { to: String(target) }))}>
            Transfer
          </button>
        </div>
      </section>

      <p role="status" aria-live="polite" className={`min-h-5 text-xs ${message ? (message.ok ? 'text-emerald-300' : 'text-red-300') : 'text-slate-500'}`}>
        {pending ? `${pending}…` : message?.text}
      </p>
    </div>
  )
}
