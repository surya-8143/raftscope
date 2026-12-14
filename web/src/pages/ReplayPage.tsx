import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { api, errorText } from '../api/client'
import type { RecordingInfo } from '../api/types'
import { ClusterRing, DotLegend, RoleLegend } from '../components/ClusterRing'
import { LogStrips } from '../components/LogStrips'
import { Timeline } from '../components/Timeline'
import { clockTime } from '../lib/describe'
import { lastAt, parseRecording, type Recording } from '../state/replay'

const SPEEDS = [0.25, 0.5, 1, 2, 5]

function size(bytes: number): string {
  return bytes > 1 << 20 ? `${(bytes / (1 << 20)).toFixed(1)} MiB` : `${Math.max(1, Math.round(bytes / 1024))} KiB`
}

export function ReplayPage() {
  const [list, setList] = useState<RecordingInfo[]>([])
  const [rec, setRec] = useState<Recording | null>(null)
  const [loading, setLoading] = useState('')
  const [error, setError] = useState('')

  const refresh = useCallback(() => {
    api.get<RecordingInfo[]>('/api/recordings').then(setList, (e) => setError(errorText(e)))
  }, [])
  useEffect(refresh, [refresh])

  const open = async (name: string, text: Promise<string>) => {
    setLoading(name)
    setError('')
    try {
      setRec(parseRecording(name, await text))
    } catch (e) {
      setError(errorText(e))
    } finally {
      setLoading('')
    }
  }
  const fromServer = (name: string) =>
    open(
      name,
      fetch(`/api/recordings/${encodeURIComponent(name)}`).then((r) => {
        if (!r.ok) throw new Error(`${r.status} ${r.statusText}`)
        return r.text()
      }),
    )

  return (
    <div className="flex flex-col gap-4">
      <section className="card flex flex-col gap-2" aria-label="Recordings">
        <header className="flex flex-wrap items-center gap-2">
          <h2 className="font-semibold">Recordings</h2>
          <span className="text-xs text-slate-400">The gateway records every session; open one to replay it.</span>
          <div className="ml-auto flex gap-2">
            <button type="button" className="btn" onClick={() => api.post('/api/recordings').then(refresh, (e) => setError(errorText(e)))}>
              Start a new recording
            </button>
            <label className="btn cursor-pointer">
              Open a file…
              <input type="file" accept=".ndjson,application/x-ndjson" className="sr-only" onChange={(e) => {
                const f = e.target.files?.[0]
                if (f) open(f.name, f.text())
              }} />
            </label>
          </div>
        </header>
        {error && <p className="text-sm text-red-300">{error}</p>}
        <ul className="flex max-h-40 flex-col overflow-y-auto text-sm">
          {list.map((r) => (
            <li key={r.name} className="flex items-center gap-3 border-b border-slate-800 py-1">
              <span className="font-mono text-slate-200">{r.name}</span>
              <span className="text-xs text-slate-500">
                {size(r.bytes)}
                {r.current ? ' · recording now' : ''}
              </span>
              <a className="ml-auto text-xs text-emerald-300 hover:underline" href={`/api/recordings/${encodeURIComponent(r.name)}`} download>
                Download
              </a>
              <button type="button" className="btn" disabled={!!loading} onClick={() => fromServer(r.name)}>
                {loading === r.name ? 'Loading…' : 'Replay'}
              </button>
            </li>
          ))}
          {list.length === 0 && <li className="text-slate-500">No recordings.</li>}
        </ul>
      </section>
      {rec && <Player key={rec.name + rec.lines} rec={rec} />}
    </div>
  )
}

function Player({ rec }: { rec: Recording }) {
  const [t, setT] = useState(rec.start)
  const [playing, setPlaying] = useState(false)
  const [speed, setSpeed] = useState(1)
  const tRef = useRef(t)
  useEffect(() => {
    tRef.current = t
  }, [t])

  useEffect(() => {
    if (!playing) return
    let last = performance.now()
    let id = 0
    const step = (now: number) => {
      const next = Math.min(rec.end, tRef.current + (now - last) * speed)
      last = now
      setT(next)
      if (next >= rec.end) setPlaying(false)
      else id = requestAnimationFrame(step)
    }
    id = requestAnimationFrame(step)
    return () => cancelAnimationFrame(id)
  }, [playing, speed, rec.end])

  const snap = rec.snapshots[Math.max(0, lastAt(rec.snapshots, t, (s) => s.t))]
  const hi = lastAt(rec.events, t, (e) => e.t)
  const lo = Math.max(0, lastAt(rec.events, t - 15000, (e) => e.t))
  const events = useMemo(() => rec.events.slice(lo, hi + 1), [rec.events, lo, hi])
  const timelineEvents = useMemo(() => rec.events.slice(Math.max(0, hi - 3999), hi + 1), [rec.events, hi])
  const actions = useMemo(() => rec.actions.slice(0, lastAt(rec.actions, t, (a) => a.t) + 1), [rec.actions, t])
  const scen = rec.scenarios[lastAt(rec.scenarios, t, (s) => s.t)]?.scenario
  const now = useMemo(() => () => t, [t])
  const marks = useMemo(() => rec.actions.filter((a) => a.source === 'api' || a.kind === 'kill'), [rec.actions])
  const span = Math.max(1, rec.end - rec.start)

  return (
    <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_380px]">
      <div className="flex min-w-0 flex-col gap-4">
        <section className="card flex flex-col gap-2" aria-label="Replay">
          <header className="flex flex-wrap items-center gap-2">
            <h2 className="font-semibold">
              Replay <span className="font-mono text-sm font-normal text-slate-400">{rec.name}</span>
            </h2>
            <span className="text-xs text-slate-500">
              {rec.events.length} events · {rec.actions.length} actions · {((rec.end - rec.start) / 1000).toFixed(0)} s
              {rec.skipped ? ` · ${rec.skipped} unreadable lines skipped` : ''}
            </span>
            <RoleLegend />
          </header>
          <div className="flex flex-wrap items-center gap-2">
            <button type="button" className="btn btn-primary w-20" onClick={() => {
              if (t >= rec.end) setT(rec.start)
              setPlaying(!playing)
            }}>
              {playing ? 'Pause' : 'Play'}
            </button>
            {SPEEDS.map((s) => (
              <button key={s} type="button" className={`chip ${speed === s ? 'chip-on' : ''}`} onClick={() => setSpeed(s)}>
                {s}x
              </button>
            ))}
            <span className="ml-auto font-mono text-sm text-slate-300">
              {clockTime(t)} <span className="text-slate-500">(+{((t - rec.start) / 1000).toFixed(1)} s)</span>
            </span>
          </div>
          <div className="relative">
            <input
              type="range"
              min={rec.start}
              max={rec.end}
              step={10}
              value={t}
              onChange={(e) => {
                setPlaying(false)
                setT(Number(e.target.value))
              }}
              className="w-full"
              aria-label="Time in the recording"
            />
            <div className="pointer-events-none relative h-3" aria-hidden>
              {marks.map((a, i) => (
                <span key={i} title={a.detail} className={`absolute top-0 h-3 w-0.5 ${a.ok ? 'bg-sky-400' : 'bg-red-400'}`} style={{ left: `${((a.t - rec.start) / span) * 100}%` }} />
              ))}
            </div>
          </div>
          {scen && scen.status !== 'idle' && scen.say && (
            <p className="rounded-md bg-slate-950/60 p-2 text-sm text-slate-200">
              <span className="text-slate-500">{scen.title}: </span>
              {scen.say}
            </p>
          )}
          <ClusterRing cluster={snap.cluster} clusterAt={snap.t} events={events} now={now} running={false} className="mx-auto block max-h-[55vh] w-full" />
          <DotLegend />
        </section>
        <section className="card" aria-label="Logs at this moment">
          <h2 className="mb-2 font-semibold">Logs</h2>
          <LogStrips cluster={snap.cluster} />
        </section>
      </div>
      <section className="card flex h-[80vh] flex-col" aria-label="Events up to this moment">
        <h2 className="mb-2 font-semibold">Timeline</h2>
        <Timeline events={timelineEvents} actions={actions} now={Math.floor(t / 100) * 100} />
      </section>
    </div>
  )
}
