import { useCallback, useEffect, useState, type FormEvent } from 'react'
import { api, encodeKey, errorText } from '../api/client'
import type { KVResult, NodeKeys } from '../api/types'
import { nodeName } from '../lib/cluster'
import { useLive } from '../state/live'
import { Waiting } from './ClusterPage'

type Op = 'get' | 'put' | 'delete' | 'cas'

interface HistoryRow {
  id: number
  op: Op
  key: string
  target: string
  ok: boolean
  text: string
  node?: number
  latency?: number
}

let nextId = 1

export function KVPage() {
  const s = useLive()
  const [op, setOp] = useState<Op>('put')
  const [key, setKey] = useState('color')
  const [value, setValue] = useState('blue')
  const [expected, setExpected] = useState('')
  const [expectAbsent, setExpectAbsent] = useState(false)
  const [stale, setStale] = useState(false)
  const [node, setNode] = useState(0)
  const [busy, setBusy] = useState(false)
  const [history, setHistory] = useState<HistoryRow[]>([])

  const submit = async (e: FormEvent) => {
    e.preventDefault()
    if (!key) return
    const q = new URLSearchParams()
    if (node) q.set('node', String(node))
    if (op === 'get' && stale) q.set('consistency', 'stale')
    const path = `/api/kv/${encodeKey(key)}${q.size ? `?${q}` : ''}`
    const target = node ? `${nodeName(node)} only` : 'cluster'
    setBusy(true)
    const row: HistoryRow = { id: nextId++, op, key, target, ok: false, text: '' }
    try {
      let r: KVResult
      if (op === 'get') r = await api.get<KVResult>(path)
      else if (op === 'put') r = await api.putRaw<KVResult>(path, value)
      else if (op === 'delete') r = await api.del<KVResult>(path)
      else r = await api.post<KVResult>(path, expectAbsent ? { op: 'cas', expect_absent: true, value } : { op: 'cas', expected, value })
      row.ok = true
      row.node = r.node
      row.latency = r.latency_ms
      row.text =
        op === 'get'
          ? `${r.consistency}: ${r.found ? JSON.stringify(r.value) : 'not found'}`
          : op === 'put'
            ? `stored at index ${r.index}`
            : op === 'delete'
              ? r.deleted
                ? 'deleted'
                : 'did not exist'
              : r.swapped
                ? `swapped (was ${r.found ? JSON.stringify(r.value) : 'absent'})`
                : `not swapped: it is ${r.found ? JSON.stringify(r.value) : 'absent'}`
    } catch (err) {
      row.text = errorText(err)
    } finally {
      setBusy(false)
      setHistory((h) => [row, ...h].slice(0, 50))
    }
  }

  if (!s.cluster) return <Waiting connection={s.connection} />
  return (
    <div className="grid gap-4 xl:grid-cols-[420px_minmax(0,1fr)]">
      <div className="flex flex-col gap-4">
        <form className="card flex flex-col gap-3" onSubmit={submit} aria-label="KV request">
          <h2 className="font-semibold">Request</h2>
          <div className="flex flex-wrap gap-1" role="radiogroup" aria-label="Operation">
            {(['get', 'put', 'delete', 'cas'] as Op[]).map((o) => (
              <button key={o} type="button" role="radio" aria-checked={op === o} className={`chip ${op === o ? 'chip-on' : ''}`} onClick={() => setOp(o)}>
                {o === 'cas' ? 'compare-and-swap' : o}
              </button>
            ))}
          </div>
          <label className="flex flex-col gap-1 text-sm">
            Key
            <input className="input font-mono" value={key} onChange={(e) => setKey(e.target.value)} required />
          </label>
          {op === 'cas' && (
            <div className="flex flex-col gap-1 text-sm">
              <label className="flex items-center gap-2">
                <input type="checkbox" checked={expectAbsent} onChange={(e) => setExpectAbsent(e.target.checked)} />
                Expect the key to be absent
              </label>
              {!expectAbsent && (
                <label className="flex flex-col gap-1">
                  Expected value
                  <input className="input font-mono" value={expected} onChange={(e) => setExpected(e.target.value)} />
                </label>
              )}
            </div>
          )}
          {(op === 'put' || op === 'cas') && (
            <label className="flex flex-col gap-1 text-sm">
              {op === 'cas' ? 'New value' : 'Value'}
              <input className="input font-mono" value={value} onChange={(e) => setValue(e.target.value)} />
            </label>
          )}
          {op === 'get' && (
            <fieldset className="flex flex-col gap-1 text-sm">
              <legend className="mb-1">Read</legend>
              <label className="flex items-center gap-2">
                <input type="radio" name="consistency" checked={!stale} onChange={() => setStale(false)} />
                Linearizable <span className="text-xs text-slate-500">the leader confirms it still leads (ReadIndex)</span>
              </label>
              <label className="flex items-center gap-2">
                <input type="radio" name="consistency" checked={stale} onChange={() => setStale(true)} />
                Stale <span className="text-xs text-slate-500">the node's own state, possibly old</span>
              </label>
            </fieldset>
          )}
          <label className="flex flex-col gap-1 text-sm">
            Send to
            <select className="input" value={node} onChange={(e) => setNode(Number(e.target.value))}>
              <option value={0}>the cluster (finds the leader, retries)</option>
              {s.cluster.nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {nodeName(n.id)} only, once
                </option>
              ))}
            </select>
          </label>
          <button type="submit" className="btn btn-primary self-start" disabled={busy}>
            {busy ? 'Sending…' : 'Send'}
          </button>
        </form>
        <section className="card" aria-label="Request history">
          <h2 className="mb-2 font-semibold">History</h2>
          {history.length === 0 ? (
            <p className="text-sm text-slate-500">No requests yet.</p>
          ) : (
            <table className="w-full text-xs">
              <thead>
                <tr className="text-left text-slate-500">
                  <th className="font-normal">request</th>
                  <th className="font-normal">result</th>
                  <th className="font-normal">served by</th>
                  <th className="text-right font-normal">ms</th>
                </tr>
              </thead>
              <tbody className="font-mono">
                {history.map((h) => (
                  <tr key={h.id} className="align-top">
                    <td className="py-0.5 pr-2">
                      {h.op} {h.key}
                      <div className="text-slate-500">{h.target}</div>
                    </td>
                    <td className={`pr-2 ${h.ok ? 'text-slate-200' : 'text-red-300'}`}>
                      {h.ok ? '✓ ' : '✗ '}
                      {h.text}
                    </td>
                    <td>{h.node ? nodeName(h.node) : ''}</td>
                    <td className="text-right">{h.latency?.toFixed(1)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </section>
      </div>
      <KeyBrowser />
    </div>
  )
}

/** Every node's own copy of the keys, side by side. */
function KeyBrowser() {
  const [prefix, setPrefix] = useState('')
  const [nodes, setNodes] = useState<NodeKeys[]>([])
  const [error, setError] = useState('')
  const load = useCallback(async () => {
    try {
      const q = new URLSearchParams({ limit: '200' })
      if (prefix) q.set('prefix', prefix)
      const r = await api.get<{ nodes: NodeKeys[] }>(`/api/kv?${q}`)
      setNodes(r.nodes)
      setError('')
    } catch (e) {
      setError(errorText(e))
    }
  }, [prefix])
  useEffect(() => {
    const first = setTimeout(load, 0)
    const id = setInterval(load, 1000)
    return () => {
      clearTimeout(first)
      clearInterval(id)
    }
  }, [load])

  const keys = [...new Set(nodes.flatMap((n) => n.entries.map((e) => e.key)))].sort()
  const values = nodes.map((n) => new Map(n.entries.map((e) => [e.key, e.value])))
  const differing = keys.filter((k) => new Set(values.map((v) => (v.has(k) ? `=${v.get(k)}` : '∅'))).size > 1).length

  return (
    <section className="card flex min-w-0 flex-col gap-2" aria-label="Key browser">
      <header className="flex flex-wrap items-center gap-2">
        <h2 className="font-semibold">Keys on each node</h2>
        <input className="input ml-auto w-48 font-mono text-sm" placeholder="prefix" value={prefix} onChange={(e) => setPrefix(e.target.value)} aria-label="Key prefix" />
      </header>
      <p className="text-xs text-slate-500">
        Each node's own state machine, refreshed every second. Cells that differ from the most common value are outlined: during a partition the minority falls behind.{' '}
        {differing > 0 && <strong className="text-amber-300">{differing} keys differ right now.</strong>}
      </p>
      {error && <p className="text-sm text-red-300">{error}</p>}
      <div className="max-h-[70vh] overflow-auto">
        <table className="w-full text-xs">
          <thead className="sticky top-0 bg-slate-900">
            <tr className="text-left text-slate-400">
              <th className="py-1 pr-2 font-normal">key</th>
              {nodes.map((n) => (
                <th key={n.node} className="pr-2 font-normal">
                  <span className="font-mono text-slate-200">{nodeName(n.node)}</span>{' '}
                  {n.error ? <span className="text-red-300">unreachable</span> : <span>applied {n.applied} · {n.keys} keys{n.truncated ? '+' : ''}</span>}
                </th>
              ))}
            </tr>
          </thead>
          <tbody className="font-mono">
            {keys.map((k) => {
              const counts = new Map<string, number>()
              for (const v of values) {
                const s = v.has(k) ? `=${v.get(k)}` : '∅'
                counts.set(s, (counts.get(s) ?? 0) + 1)
              }
              const common = [...counts.entries()].sort((a, b) => b[1] - a[1])[0]?.[0]
              return (
                <tr key={k} className="border-t border-slate-800">
                  <td className="whitespace-nowrap py-0.5 pr-2 text-slate-300">{k}</td>
                  {values.map((v, i) => {
                    const s = v.has(k) ? `=${v.get(k)}` : '∅'
                    const odd = !nodes[i].error && s !== common
                    const text = nodes[i].error ? '' : v.has(k) ? (v.get(k) ?? '') : '—'
                    return (
                      <td key={nodes[i].node} title={text.length > 24 ? text : undefined} className={`max-w-[16rem] truncate pr-2 ${odd ? 'rounded-sm text-amber-200 outline outline-1 outline-amber-400' : 'text-slate-400'}`}>
                        {text}
                      </td>
                    )
                  })}
                </tr>
              )
            })}
          </tbody>
        </table>
        {keys.length === 0 && !error && <p className="mt-2 text-sm text-slate-500">No keys yet.</p>}
      </div>
    </section>
  )
}
