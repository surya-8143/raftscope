import { useEffect, useState } from 'react'
import { BenchPage } from './pages/BenchPage'
import { ClusterPage } from './pages/ClusterPage'
import { KVPage } from './pages/KVPage'
import { ReplayPage } from './pages/ReplayPage'
import { ScenariosPage } from './pages/ScenariosPage'
import { useLive } from './state/live'

const pages = [
  { path: 'cluster', label: 'Cluster', render: () => <ClusterPage /> },
  { path: 'kv', label: 'KV console', render: () => <KVPage /> },
  { path: 'bench', label: 'Benchmark', render: () => <BenchPage /> },
  { path: 'scenarios', label: 'Scenarios', render: () => <ScenariosPage /> },
  { path: 'replay', label: 'Replay', render: () => <ReplayPage /> },
] as const

function usePath(): string {
  const read = () => location.hash.replace(/^#\/?/, '') || 'cluster'
  const [path, setPath] = useState(read)
  useEffect(() => {
    const on = () => setPath(read())
    window.addEventListener('hashchange', on)
    return () => window.removeEventListener('hashchange', on)
  }, [])
  return path
}

function Connection() {
  const s = useLive()
  const label = s.connection === 'open' ? 'live' : s.connection === 'connecting' ? 'connecting…' : 'reconnecting…'
  const dot = s.connection === 'open' ? 'bg-emerald-400' : s.connection === 'connecting' ? 'bg-amber-400' : 'bg-red-500'
  return (
    <span className="flex items-center gap-2 text-xs text-slate-400" role="status" title={s.recording ? `Recording to ${s.recording}` : undefined}>
      <span className={`h-2 w-2 rounded-full ${dot}`} aria-hidden />
      {label}
      {s.dropped > 0 && <span className="text-amber-300">· fell behind, {s.dropped} updates skipped</span>}
      {s.recording && <span className="hidden text-slate-500 md:inline">· ● recording</span>}
    </span>
  )
}

export default function App() {
  const path = usePath()
  const page = pages.find((p) => p.path === path) ?? pages[0]
  return (
    <div className="flex min-h-full flex-col">
      <header className="sticky top-0 z-10 border-b border-slate-800 bg-slate-950/90 backdrop-blur">
        <div className="mx-auto flex max-w-[1600px] flex-wrap items-center gap-x-6 gap-y-2 px-4 py-2">
          <a href="#/cluster" className="flex items-center gap-2 font-semibold tracking-tight text-slate-50">
            <img src="/favicon.svg" alt="" className="h-5 w-5" />
            RaftScope
          </a>
          <nav aria-label="Pages" className="flex flex-wrap gap-1">
            {pages.map((p) => (
              <a
                key={p.path}
                href={`#/${p.path}`}
                aria-current={p === page ? 'page' : undefined}
                className={`rounded-md px-3 py-1.5 text-sm ${p === page ? 'bg-slate-800 text-slate-50' : 'text-slate-400 hover:bg-slate-900 hover:text-slate-200'}`}
              >
                {p.label}
              </a>
            ))}
          </nav>
          <div className="ml-auto">
            <Connection />
          </div>
        </div>
      </header>
      <main className="mx-auto w-full max-w-[1600px] flex-1 px-4 py-4">{page.render()}</main>
    </div>
  )
}
