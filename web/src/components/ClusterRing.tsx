import { memo, useEffect, useMemo, useState, type ReactNode } from 'react'
import type { ClusterView, RaftEvent } from '../api/types'
import {
  blocked,
  dotStyles,
  faulty,
  heartbeatTargets,
  linkRule,
  nodeName,
  nodeRole,
  partitioned,
  roleColor,
  roleLabel,
  timerFractions,
  travelMs,
  type DotStyle,
} from '../lib/cluster'

interface Props {
  cluster: ClusterView
  /** When the cluster view was taken (ms since the epoch). */
  clusterAt: number
  events: RaftEvent[]
  /** The time to draw (ms since the epoch): live, a little behind the
   * clock; in a replay, the slider's position. */
  now: () => number
  /** Whether time moves on its own (animate every frame). */
  running: boolean
  selected?: number
  onSelectNode?: (id: number) => void
  onSelectEdge?: (a: number, b: number) => void
  className?: string
}

type Point = { x: number; y: number }

const W = 640
const H = 500

function layout(ids: number[]): { pos: Map<number, Point>; r: number } {
  const n = Math.max(ids.length, 1)
  const ring = n <= 5 ? 175 : 190
  const r = n <= 5 ? 38 : n <= 7 ? 32 : 28
  const pos = new Map<number, Point>()
  ids.forEach((id, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / n
    pos.set(id, { x: W / 2 + ring * Math.cos(a), y: H / 2 + 8 + ring * Math.sin(a) })
  })
  return { pos, r }
}

function arc(c: Point, radius: number, frac: number): string {
  const f = Math.min(frac, 0.9999)
  const a0 = -Math.PI / 2
  const a1 = a0 + 2 * Math.PI * f
  const p0 = { x: c.x + radius * Math.cos(a0), y: c.y + radius * Math.sin(a0) }
  const p1 = { x: c.x + radius * Math.cos(a1), y: c.y + radius * Math.sin(a1) }
  return `M ${p0.x} ${p0.y} A ${radius} ${radius} 0 ${f > 0.5 ? 1 : 0} 1 ${p1.x} ${p1.y}`
}

/** A point along from → to, shifted to the right of the direction of
 * travel, so the two directions of a link do not overlap. */
function along(a: Point, b: Point, r: number, p: number): Point {
  const dx = b.x - a.x
  const dy = b.y - a.y
  const len = Math.hypot(dx, dy) || 1
  const ux = dx / len
  const uy = dy / len
  const start = { x: a.x + ux * r, y: a.y + uy * r }
  const span = len - 2 * r
  return { x: start.x + ux * span * p - uy * 6, y: start.y + uy * span * p + ux * 6 }
}

function Dot({ at, style, hollow }: { at: Point; style: DotStyle; hollow?: boolean }) {
  const fill = hollow ? 'none' : style.color
  const stroke = style.color
  switch (style.shape) {
    case 'diamond':
      return <rect x={at.x - 4.5} y={at.y - 4.5} width={9} height={9} transform={`rotate(45 ${at.x} ${at.y})`} fill={fill} stroke={stroke} strokeWidth={1.5} />
    case 'square':
      return <rect x={at.x - 4.5} y={at.y - 4.5} width={9} height={9} rx={1.5} fill={fill} stroke={stroke} strokeWidth={1.5} />
    case 'dot':
      return <circle cx={at.x} cy={at.y} r={3} fill={fill} stroke={stroke} strokeWidth={1} />
    default:
      return <circle cx={at.x} cy={at.y} r={5} fill={fill} stroke={stroke} strokeWidth={1.5} />
  }
}

/** The moving parts: message dots, drop "poofs" and election timers,
 * redrawn every animation frame while time runs. */
function Motion({ cluster, clusterAt, events, now, running, pos, r }: Props & { pos: Map<number, Point>; r: number }) {
  const [, setFrame] = useState(0)
  useEffect(() => {
    if (!running) return
    let id = 0
    const loop = () => {
      setFrame((f) => (f + 1) % 1_000_000)
      id = requestAnimationFrame(loop)
    }
    id = requestAnimationFrame(loop)
    return () => cancelAnimationFrame(id)
  }, [running])

  const t = now()
  const dilation = cluster.config.time_dilation || 1
  const D = travelMs(dilation)
  const dots: ReactNode[] = []
  const poofs: ReactNode[] = []
  for (let i = events.length - 1; i >= 0 && dots.length < 400; i--) {
    const e = events[i]
    if (e.t > t) continue
    const age = t - e.t
    if (age > D + 700) break
    if (e.type === 'msg_dropped' && e.from && e.to) {
      if (age > 700) continue
      const a = pos.get(e.from)
      const b = pos.get(e.to)
      if (!a || !b) continue
      const at = along(a, b, r, 0.2)
      const k = age / 700
      poofs.push(
        <circle key={`p${e.node}-${e.seq}`} cx={at.x} cy={at.y} r={4 + 12 * k} fill="none" stroke="#ef4444" strokeWidth={2} opacity={1 - k} />,
      )
      continue
    }
    const style = dotStyles[e.type]
    if (!style || !e.from || age > D) continue
    const targets = e.to ? [e.to] : e.type === 'heartbeat' ? heartbeatTargets(cluster, e.from) : []
    const a = pos.get(e.from)
    for (const to of targets) {
      const b = pos.get(to)
      if (!a || !b) continue
      // A blocked message never arrives: it fades out early on its way.
      const cut = blocked(cluster.network, e.from, to)
      const p = age / D
      if (cut && p > 0.35) continue
      const hollow = (e.type === 'vote_response' || e.type === 'append_response') && e.reject
      dots.push(
        <g key={`${e.node}-${e.seq}-${to}`} opacity={cut ? 1 - p / 0.35 : 1}>
          <Dot at={along(a, b, r, p)} style={style} hollow={hollow} />
        </g>,
      )
    }
  }

  const timers = timerFractions(cluster, clusterAt, events, t)
  return (
    <g pointerEvents="none">
      {[...timers].map(([id, f]) => {
        const c = pos.get(id)
        if (!c) return null
        return (
          <path key={`timer${id}`} d={arc(c, r + 7, f)} fill="none" stroke={f > 0.75 ? '#f59e0b' : '#cbd5e1'} strokeOpacity={0.75} strokeWidth={3} strokeLinecap="round" />
        )
      })}
      {dots}
      {poofs}
    </g>
  )
}

function ClusterRingImpl(props: Props) {
  const { cluster, selected, onSelectNode, onSelectEdge, className } = props
  const ids = useMemo(() => cluster.nodes.map((n) => n.id), [cluster.nodes])
  const { pos, r } = useMemo(() => layout(ids), [ids])
  const net = cluster.network

  const edges: ReactNode[] = []
  for (let i = 0; i < ids.length; i++) {
    for (let j = i + 1; j < ids.length; j++) {
      const a = ids[i]
      const b = ids[j]
      const pa = pos.get(a)!
      const pb = pos.get(b)!
      const cutAB = blocked(net, a, b)
      const cutBA = blocked(net, b, a)
      const lossy = faulty(linkRule(net, a, b)) || faulty(linkRule(net, b, a))
      let stroke = '#334155'
      let dash: string | undefined
      let title = `${nodeName(a)} ↔ ${nodeName(b)}: healthy (click to add faults)`
      if (cutAB || cutBA) {
        stroke = '#ef4444'
        dash = '7 6'
        title = partitioned(net, a, b)
          ? `${nodeName(a)} ↔ ${nodeName(b)}: partitioned`
          : `${cutAB ? `${nodeName(a)} → ${nodeName(b)} blocked` : ''}${cutAB && cutBA ? ', ' : ''}${cutBA ? `${nodeName(b)} → ${nodeName(a)} blocked` : ''}`
      } else if (lossy) {
        stroke = '#f59e0b'
        dash = '3 5'
        title = `${nodeName(a)} ↔ ${nodeName(b)}: lossy or slow link`
      }
      edges.push(
        <g key={`e${a}-${b}`} className={onSelectEdge ? 'cursor-pointer' : undefined} onClick={() => onSelectEdge?.(a, b)}>
          <title>{title}</title>
          <line x1={pa.x} y1={pa.y} x2={pb.x} y2={pb.y} stroke="transparent" strokeWidth={16} />
          <line x1={pa.x} y1={pa.y} x2={pb.x} y2={pb.y} stroke={stroke} strokeWidth={cutAB || cutBA || lossy ? 2 : 1.5} strokeDasharray={dash} />
        </g>,
      )
    }
  }

  return (
    <svg viewBox={`0 0 ${W} ${H}`} className={className} role="img" aria-label="Cluster: nodes and the messages between them">
      {edges}
      <Motion {...props} pos={pos} r={r} />
      {cluster.nodes.map((n) => {
        const c = pos.get(n.id)!
        const role = nodeRole(n)
        const color = roleColor[role]
        const st = n.status
        const learner = !!st && cluster.nodes.some((m) => m.id === cluster.leader && m.status?.learners.includes(n.id))
        const sel = selected === n.id
        return (
          <g
            key={n.id}
            className={onSelectNode ? 'cursor-pointer' : undefined}
            onClick={() => onSelectNode?.(n.id)}
            role={onSelectNode ? 'button' : undefined}
            aria-label={`${nodeName(n.id)}: ${roleLabel[role]}${st ? `, term ${st.term}` : ''}`}
          >
            {sel && <circle cx={c.x} cy={c.y} r={r + 14} fill="none" stroke="#e2e8f0" strokeOpacity={0.5} strokeWidth={1.5} strokeDasharray="2 4" />}
            <circle
              cx={c.x}
              cy={c.y}
              r={r}
              fill={role === 'down' ? '#450a0a' : '#0f172a'}
              stroke={color}
              strokeWidth={role === 'leader' ? 4 : 3}
              strokeDasharray={learner ? '6 4' : undefined}
            />
            <text x={c.x} y={c.y - 4} textAnchor="middle" className="fill-slate-50 font-mono" fontSize={18} fontWeight={600}>
              {nodeName(n.id)}
            </text>
            <text x={c.x} y={c.y + 14} textAnchor="middle" className="fill-slate-400" fontSize={11}>
              {role === 'down' ? (n.running || !cluster.managed ? 'no answer' : 'stopped') : learner ? 'learner' : roleLabel[role]}
            </text>
            {st && (
              <g>
                <rect x={c.x + r * 0.45} y={c.y - r - 12} width={38} height={18} rx={9} fill="#1e293b" stroke={color} strokeWidth={1} />
                <text x={c.x + r * 0.45 + 19} y={c.y - r + 1} textAnchor="middle" className="fill-slate-100 font-mono" fontSize={11}>
                  T{st.term}
                </text>
                <text x={c.x} y={c.y + r + 22} textAnchor="middle" className="fill-slate-500 font-mono" fontSize={10.5}>
                  commit {st.commit}
                </text>
              </g>
            )}
          </g>
        )
      })}
    </svg>
  )
}

export const ClusterRing = memo(ClusterRingImpl)

export function DotLegend() {
  const items: [string, DotStyle][] = [
    ['append', dotStyles.append_sent],
    ['heartbeat', dotStyles.heartbeat],
    ['vote request', dotStyles.vote_request],
    ['vote reply', dotStyles.vote_response],
    ['snapshot', dotStyles.snapshot_sent],
  ]
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-slate-400">
      {items.map(([label, s]) => (
        <li key={label} className="flex items-center gap-1.5">
          <svg width={12} height={12} viewBox="-6 -6 12 12" aria-hidden>
            <Dot at={{ x: 0, y: 0 }} style={s} />
          </svg>
          {label}
        </li>
      ))}
      <li className="flex items-center gap-1.5">
        <svg width={12} height={12} viewBox="-6 -6 12 12" aria-hidden>
          <rect x={-4.5} y={-4.5} width={9} height={9} rx={1.5} fill="none" stroke="#00a888" strokeWidth={1.5} />
        </svg>
        rejected
      </li>
      <li className="flex items-center gap-1.5">
        <svg width={12} height={12} viewBox="-6 -6 12 12" aria-hidden>
          <circle r={4.5} fill="none" stroke="#ef4444" strokeWidth={2} />
        </svg>
        dropped
      </li>
    </ul>
  )
}

export function RoleLegend() {
  const roles = ['leader', 'candidate', 'pre_candidate', 'follower', 'down'] as const
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-slate-400">
      {roles.map((r) => (
        <li key={r} className="flex items-center gap-1.5">
          <span className="inline-block h-2.5 w-2.5 rounded-full border-2" style={{ borderColor: roleColor[r] }} />
          {roleLabel[r]}
        </li>
      ))}
      <li className="flex items-center gap-1.5">
        <svg width={14} height={14} viewBox="-7 -7 14 14" aria-hidden>
          <path d="M 0 -5 A 5 5 0 1 1 -4.7 1.7" fill="none" stroke="#cbd5e1" strokeWidth={2} />
        </svg>
        election timer
      </li>
    </ul>
  )
}
