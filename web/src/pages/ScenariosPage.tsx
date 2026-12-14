import { useEffect, useState } from 'react'
import { api } from '../api/client'
import type { ScenarioInfo } from '../api/types'
import { ClusterRing, DotLegend, RoleLegend } from '../components/ClusterRing'
import { LogStrips } from '../components/LogStrips'
import { useRun } from '../lib/useRun'
import { liveNow, useLive } from '../state/live'
import { Waiting } from './ClusterPage'

const statusText: Record<string, string> = {
  idle: 'idle',
  playing: 'playing',
  paused: 'paused',
  done: 'finished',
  stopped: 'stopped',
}

export function ScenariosPage() {
  const s = useLive()
  const [list, setList] = useState<ScenarioInfo[]>([])
  const [error, setError] = useState('')
  const { pending, message, run } = useRun()
  useEffect(() => {
    api.get<ScenarioInfo[]>('/api/scenarios').then(setList, (e) => setError(String(e)))
  }, [])

  const cv = s.cluster
  if (!cv) return <Waiting connection={s.connection} />
  const sc = s.scenario
  const active = sc && (sc.status === 'playing' || sc.status === 'paused')
  const control = (cmd: string) => run(cmd, () => api.post(`/api/scenario/${cmd}`))

  return (
    <div className="grid gap-4 xl:grid-cols-[380px_minmax(0,1fr)]">
      <section className="card flex flex-col gap-2" aria-label="Scenarios">
        <h2 className="font-semibold">Guided scenarios</h2>
        <p className="text-xs text-slate-400">Each one sets the cluster up, runs a fault, narrates what Raft does and checks that it happened.</p>
        {error && <p className="text-sm text-red-300">{error}</p>}
        <ul className="flex flex-col gap-2">
          {list.map((info) => {
            const current = sc?.name === info.name
            return (
              <li key={info.name} className={`rounded-md border p-3 ${current ? 'border-emerald-700 bg-emerald-950/30' : 'border-slate-800'}`}>
                <div className="flex items-start justify-between gap-2">
                  <h3 className="font-medium text-slate-100">{info.title}</h3>
                  <button type="button" className="btn btn-primary shrink-0" disabled={!!pending} onClick={() => run('play', () => api.post(`/api/scenarios/${info.name}/play`))}>
                    {current && active ? 'Restart' : 'Play'}
                  </button>
                </div>
                <p className="mt-1 text-xs text-slate-400">{info.description}</p>
                <p className="mt-1 text-xs text-slate-500">{info.steps} steps</p>
              </li>
            )
          })}
        </ul>
        {message && !message.ok && <p className="text-sm text-red-300">{message.text}</p>}
      </section>

      <div className="flex min-w-0 flex-col gap-4">
        <section className="card flex flex-col gap-3" aria-label="Now playing">
          <header className="flex flex-wrap items-center gap-2">
            <h2 className="font-semibold">{sc?.title ?? 'No scenario yet'}</h2>
            {sc && sc.status !== 'idle' && (
              <span className="chip">
                {statusText[sc.status]} · step {Math.min(sc.step + 1, sc.steps)} of {sc.steps}
              </span>
            )}
            <div className="ml-auto flex gap-1.5">
              {sc?.status === 'paused' ? (
                <button type="button" className="btn" disabled={!!pending} onClick={() => control('resume')}>
                  Resume
                </button>
              ) : (
                <button type="button" className="btn" disabled={!!pending || sc?.status !== 'playing'} onClick={() => control('pause')}>
                  Pause
                </button>
              )}
              <button type="button" className="btn" disabled={!!pending || !active} onClick={() => control('step')} title="Paused: run one step. Playing: skip the rest of this pause.">
                Step
              </button>
              <button type="button" className="btn" disabled={!!pending || !active} onClick={() => control('stop')}>
                Stop
              </button>
            </div>
          </header>
          <p aria-live="polite" className="min-h-14 rounded-md bg-slate-950/60 p-3 text-base leading-relaxed text-slate-100">
            {sc?.say ||
              (active
                ? '…'
                : sc?.status === 'done'
                  ? sc.failures.length === 0
                    ? 'Finished: every check in this scenario passed.'
                    : `Finished with ${sc.failures.length} failed ${sc.failures.length === 1 ? 'check' : 'checks'}: ${sc.failures.join('; ')}`
                  : sc?.status === 'stopped'
                    ? 'Stopped. Play it again or pick another scenario.'
                    : 'Pick a scenario to play it.')}
          </p>
          <div className="grid gap-4 lg:grid-cols-2">
            <div>
              <ClusterRing cluster={cv} clusterAt={s.clusterAt} events={s.events} now={liveNow} running className="block w-full" />
              <RoleLegend />
              <div className="mt-1">
                <DotLegend />
              </div>
            </div>
            <ol className="max-h-[480px] overflow-y-auto text-sm" aria-label="Steps done">
              {sc?.log.map((l) => (
                <li key={l.step} className="border-b border-slate-800 py-1.5">
                  <div className="flex gap-2">
                    <span className={`shrink-0 font-mono ${l.ok ? 'text-emerald-400' : 'text-red-400'}`}>{l.ok ? '✓' : '✗'}</span>
                    <span className="shrink-0 font-mono text-slate-500">{l.step + 1}.</span>
                    <span className="shrink-0 text-slate-300">{l.action}</span>
                    <span className={`min-w-0 break-words text-xs leading-5 ${l.ok ? 'text-slate-400' : 'text-red-300'}`}>{l.detail}</span>
                  </div>
                </li>
              ))}
              {sc && sc.status === 'done' && (
                <li className={`mt-2 rounded-md p-2 text-sm ${sc.failures.length ? 'bg-red-950/50 text-red-200' : 'bg-emerald-950/40 text-emerald-200'}`}>
                  {sc.failures.length ? `${sc.failures.length} expectations did not hold.` : 'Every expectation held.'}
                </li>
              )}
            </ol>
          </div>
        </section>
        <section className="card" aria-label="Logs">
          <h2 className="mb-2 font-semibold">Logs</h2>
          <LogStrips cluster={cv} />
        </section>
      </div>
    </div>
  )
}
