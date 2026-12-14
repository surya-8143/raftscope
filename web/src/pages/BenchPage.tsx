import { useEffect, useState } from 'react'
import { api } from '../api/client'
import type { BenchState } from '../api/types'
import { LineChart, type Marker } from '../components/LineChart'
import { useRun } from '../lib/useRun'
import { live, useLive } from '../state/live'
import { Waiting } from './ClusterPage'

const CHAOS = new Set(['kill', 'restart', 'wipe', 'partition', 'links', 'heal', 'transfer', 'add', 'remove', 'config'])

// Validated categorical slots 1-3 for the dark surface.
const BLUE = '#338ced'
const ORANGE = '#e76624'
const AQUA = '#00a888'

function Stat({ label, value, unit }: { label: string; value: string; unit?: string }) {
  return (
    <div className="flex flex-col">
      <span className="text-xs text-slate-400">{label}</span>
      <span className="font-mono text-2xl font-semibold text-slate-50">
        {value}
        {unit && <span className="ml-1 text-sm font-normal text-slate-400">{unit}</span>}
      </span>
    </div>
  )
}

export function BenchPage() {
  const s = useLive()
  const { pending, message, run } = useRun()
  const [clients, setClients] = useState(16)
  const [readRatio, setReadRatio] = useState(50)
  const [valueSize, setValueSize] = useState(64)
  const [keys, setKeys] = useState(1000)
  const [duration, setDuration] = useState(30)

  useEffect(() => {
    api.get<BenchState>('/api/bench').then(
      (st) => {
        if (st.state !== 'idle') live.setBench(st, st.samples)
      },
      () => {},
    )
  }, [])

  if (!s.cluster) return <Waiting connection={s.connection} />
  const b = s.bench
  const samples = s.benchSamples
  const running = b?.state === 'running'
  const x = samples.map((p) => p.elapsed_s)
  const end = b && !running && b.result ? b.started + b.result.seconds * 1000 : Infinity
  const markers: Marker[] = b
    ? s.actions
        .filter((a) => CHAOS.has(a.kind) && a.ok && a.t >= b.started && a.t <= end)
        .map((a) => ({ x: (a.t - b.started) / 1000, label: a.kind === 'kill' && a.node ? `kill n${a.node}` : a.kind }))
    : []
  const last = samples[samples.length - 1]
  const r = b?.result

  const start = () =>
    run('start', () =>
      api.post('/api/bench/start', { clients, read_ratio: readRatio / 100, value_size: valueSize, keys, duration_s: duration }),
    )

  return (
    <div className="flex flex-col gap-4">
      <section className="card flex flex-wrap items-end gap-4" aria-label="Benchmark settings">
        <label className="flex flex-col text-sm">
          Clients
          <input type="number" min={1} max={256} className="input mt-1 w-24" value={clients} onChange={(e) => setClients(Number(e.target.value))} />
        </label>
        <label className="flex flex-col text-sm">
          Reads: {readRatio}%
          <input type="range" min={0} max={100} step={5} className="mt-2 w-40" value={readRatio} onChange={(e) => setReadRatio(Number(e.target.value))} />
        </label>
        <label className="flex flex-col text-sm">
          Value size (bytes)
          <input type="number" min={1} max={65536} className="input mt-1 w-28" value={valueSize} onChange={(e) => setValueSize(Number(e.target.value))} />
        </label>
        <label className="flex flex-col text-sm">
          Keys
          <input type="number" min={1} max={1000000} className="input mt-1 w-28" value={keys} onChange={(e) => setKeys(Number(e.target.value))} />
        </label>
        <label className="flex flex-col text-sm">
          Duration (s)
          <input type="number" min={1} max={600} className="input mt-1 w-24" value={duration} onChange={(e) => setDuration(Number(e.target.value))} />
        </label>
        <div className="flex gap-2">
          <button type="button" className="btn btn-primary" disabled={!!pending || running} onClick={start}>
            Start
          </button>
          <button type="button" className="btn" disabled={!!pending || !running} onClick={() => run('stop', () => api.post('/api/bench/stop'))}>
            Stop
          </button>
        </div>
        <div className="ml-auto flex flex-col gap-1">
          <span className="text-xs text-slate-400">Chaos while it runs</span>
          <div className="flex gap-2">
            <button type="button" className="btn btn-danger" disabled={!!pending || !s.cluster.leader} onClick={() => run('kill the leader', () => api.post('/api/chaos/kill/leader'))}>
              Kill leader
            </button>
            <button type="button" className="btn" disabled={!!pending} onClick={() => run('heal', () => api.post('/api/chaos/heal'))}>
              Heal all
            </button>
          </div>
        </div>
        {message && !message.ok && <p className="w-full text-sm text-red-300">{message.text}</p>}
      </section>

      {!b ? (
        <p className="card text-sm text-slate-400">
          Closed-loop clients send linearizable gets and puts as fast as the cluster answers. Start a run, then kill the leader: the throughput drops to zero until a new leader is elected.
        </p>
      ) : (
        <>
          <section className="card flex flex-wrap gap-8" aria-label="Summary">
            <Stat label={`state${b.error ? `: ${b.error}` : ''}`} value={b.state} />
            <Stat label={r ? 'throughput (whole run)' : 'throughput (last 0.5 s)'} value={(r?.ops_per_s ?? last?.ops_per_s ?? 0).toFixed(0)} unit="ops/s" />
            <Stat label="p50 latency" value={(r?.latency.p50_ms ?? last?.latency.p50_ms ?? 0).toFixed(2)} unit="ms" />
            <Stat label="p99 latency" value={(r?.latency.p99_ms ?? last?.latency.p99_ms ?? 0).toFixed(2)} unit="ms" />
            <Stat label="errors" value={String(r?.errors ?? samples.reduce((n, p) => n + p.errors, 0))} />
            <Stat label="operations" value={String(r?.ops ?? samples.reduce((n, p) => n + p.ops, 0))} />
          </section>
          <section className="card flex flex-col gap-6" aria-label="Charts">
            <LineChart title="Throughput" unit="ops/s" x={x} series={[{ name: 'ops/s', color: BLUE, values: samples.map((p) => p.ops_per_s) }]} markers={markers} />
            <LineChart
              title="Latency"
              unit="ms"
              x={x}
              series={[
                { name: 'p50', color: BLUE, values: samples.map((p) => (p.latency.count ? p.latency.p50_ms : NaN)) },
                { name: 'p95', color: ORANGE, values: samples.map((p) => (p.latency.count ? p.latency.p95_ms : NaN)) },
                { name: 'p99', color: AQUA, values: samples.map((p) => (p.latency.count ? p.latency.p99_ms : NaN)) },
              ]}
              markers={markers}
            />
            <p className="text-xs text-slate-500">
              Each point covers 0.5 s; latency has a gap where no request completed. Red dashed lines mark faults injected during the run. These numbers come from a local test cluster; docs/BENCHMARKS.md has the measured results.
            </p>
          </section>
        </>
      )}
    </div>
  )
}
