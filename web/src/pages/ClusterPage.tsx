import { useState } from 'react'
import { ChaosPanel } from '../components/ChaosPanel'
import { ClusterRing, DotLegend, RoleLegend } from '../components/ClusterRing'
import { LinkEditor } from '../components/LinkEditor'
import { LogStrips } from '../components/LogStrips'
import { NodeDetail } from '../components/NodeDetail'
import { Timeline } from '../components/Timeline'
import { liveNow, useLive } from '../state/live'

export function ClusterPage() {
  const s = useLive()
  const [selected, setSelected] = useState<number | undefined>()
  const [edge, setEdge] = useState<[number, number] | null>(null)
  const cv = s.cluster
  if (!cv) return <Waiting connection={s.connection} />
  return (
    // Below xl the left column dissolves (display: contents) so the chaos
    // panel can sit right under the ring instead of after the timeline.
    <div className="flex flex-col gap-4 xl:grid xl:grid-cols-[minmax(0,1fr)_360px]">
      <div className="contents min-w-0 xl:flex xl:flex-col xl:gap-4">
        <section className="card order-1" aria-label="Cluster view">
          <header className="mb-1 flex flex-wrap items-baseline justify-between gap-2">
            <h2 className="font-semibold">
              Cluster <span className="text-sm font-normal text-slate-400">term {cv.term || '—'} · leader {cv.leader ? `n${cv.leader}` : 'none'} · clocks {cv.config.time_dilation}x slower</span>
            </h2>
            <RoleLegend />
          </header>
          <ClusterRing
            cluster={cv}
            clusterAt={s.clusterAt}
            events={s.events}
            now={liveNow}
            running
            selected={selected}
            onSelectNode={(id) => setSelected(selected === id ? undefined : id)}
            onSelectEdge={(a, b) => setEdge([a, b])}
            className="mx-auto block max-h-[58vh] w-full"
          />
          <DotLegend />
        </section>
        {edge && (
          <div className="order-2">
            <LinkEditor key={edge.join('-')} cluster={cv} a={edge[0]} b={edge[1]} onClose={() => setEdge(null)} />
          </div>
        )}
        <section className="card order-4 min-w-0" aria-label="Logs">
          <h2 className="mb-2 font-semibold">Logs</h2>
          <LogStrips cluster={cv} />
        </section>
        <section className="card order-5 flex h-96 min-w-0 flex-col" aria-label="Event timeline">
          <h2 className="mb-2 font-semibold">Timeline</h2>
          <Timeline events={s.events} actions={s.actions} />
        </section>
      </div>
      <aside className="order-3 flex flex-col gap-4">
        {selected !== undefined && (
          <section className="card" aria-label="Selected node">
            <NodeDetail cluster={cv} id={selected} />
          </section>
        )}
        <section className="card" aria-label="Chaos">
          <h2 className="mb-2 font-semibold">Chaos</h2>
          <ChaosPanel cluster={cv} />
        </section>
      </aside>
    </div>
  )
}

export function Waiting({ connection }: { connection: string }) {
  return (
    <div className="card mx-auto mt-16 max-w-md text-center">
      <p className="text-slate-300">{connection === 'closed' ? 'Cannot reach the gateway; retrying…' : 'Connecting to the gateway…'}</p>
      <p className="mt-2 text-sm text-slate-500">
        Start a cluster with <code>raftscope cluster</code>.
      </p>
    </div>
  )
}
