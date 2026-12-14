import { useState } from 'react'
import { api } from '../api/client'
import type { ClusterView, LinkRule } from '../api/types'
import { linkRule, nodeName } from '../lib/cluster'
import { useRun } from '../lib/useRun'

const fields: { key: keyof LinkRule; label: string; unit: string; max: number }[] = [
  { key: 'drop_percent', label: 'Drop', unit: '%', max: 100 },
  { key: 'delay_ms', label: 'Delay', unit: 'ms', max: 10000 },
  { key: 'jitter_ms', label: 'Jitter', unit: 'ms', max: 10000 },
  { key: 'duplicate_percent', label: 'Duplicate', unit: '%', max: 100 },
  { key: 'reorder_percent', label: 'Reorder', unit: '%', max: 100 },
]

function Direction({ cluster, from, to }: { cluster: ClusterView; from: number; to: number }) {
  const current = linkRule(cluster.network, from, to)
  const [rule, setRule] = useState<LinkRule>(current ?? { from, to })
  const { pending, message, run } = useRun()
  const save = (r: LinkRule) => run('link', () => api.post('/api/chaos/links', { rules: [r] }))
  return (
    <fieldset className="flex flex-col gap-2 rounded-md border border-slate-800 p-3">
      <legend className="px-1 font-mono text-sm text-slate-200">
        {nodeName(from)} → {nodeName(to)}
      </legend>
      <label className="flex items-center gap-2 text-sm">
        <input type="checkbox" checked={!!rule.block} onChange={(e) => setRule({ ...rule, block: e.target.checked })} />
        Block every message (one way)
      </label>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-3">
        {fields.map((f) => (
          <label key={f.key} className="flex flex-col text-xs text-slate-400">
            {f.label} ({f.unit})
            <input
              type="number"
              min={0}
              max={f.max}
              value={(rule[f.key] as number | undefined) ?? 0}
              onChange={(e) => setRule({ ...rule, [f.key]: Math.max(0, Math.min(f.max, Number(e.target.value))) })}
              className="input mt-0.5"
            />
          </label>
        ))}
      </div>
      <div className="flex gap-2">
        <button type="button" className="btn btn-primary" disabled={!!pending} onClick={() => save(rule)}>
          Apply
        </button>
        <button
          type="button"
          className="btn"
          disabled={!!pending}
          onClick={() => {
            setRule({ from, to })
            save({ from, to })
          }}
        >
          Clear
        </button>
      </div>
      {message && <p className={`text-xs ${message.ok ? 'text-emerald-300' : 'text-red-300'}`}>{message.text}</p>}
    </fieldset>
  )
}

export function LinkEditor({ cluster, a, b, onClose }: { cluster: ClusterView; a: number; b: number; onClose: () => void }) {
  return (
    <section className="card flex flex-col gap-3" aria-label={`Faults on the link between ${nodeName(a)} and ${nodeName(b)}`}>
      <header className="flex items-center justify-between">
        <h3 className="font-semibold">
          Link {nodeName(a)} ↔ {nodeName(b)}
        </h3>
        <button type="button" className="btn" onClick={onClose} aria-label="Close the link editor">
          ✕
        </button>
      </header>
      <p className="text-xs text-slate-400">Faults act on the messages one node sends to the other, so each direction is set on its own.</p>
      <div className="grid gap-3 md:grid-cols-2">
        <Direction key={`${a}-${b}`} cluster={cluster} from={a} to={b} />
        <Direction key={`${b}-${a}`} cluster={cluster} from={b} to={a} />
      </div>
    </section>
  )
}
