import { useEffect, useRef, useState, type PointerEvent } from 'react'

export interface Series {
  name: string
  color: string
  values: number[]
}

export interface Marker {
  x: number
  label: string
}

interface Props {
  title: string
  /** X positions (seconds since the start). */
  x: number[]
  /** Values; NaN leaves a gap (no data for that point). */
  series: Series[]
  unit: string
  markers?: Marker[]
  height?: number
  format?: (v: number) => string
}

const PAD = { top: 22, right: 64, bottom: 26, left: 52 }

function niceMax(v: number): number {
  if (v <= 0) return 1
  const p = Math.pow(10, Math.floor(Math.log10(v)))
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p
  return 10 * p
}

/** Runs of finite values: a value that is not finite is a gap. */
function segments(values: number[]): [number, number][] {
  const out: [number, number][] = []
  let start = -1
  values.forEach((v, i) => {
    if (Number.isFinite(v)) {
      if (start < 0) start = i
    } else if (start >= 0) {
      out.push([start, i])
      start = -1
    }
  })
  if (start >= 0) out.push([start, values.length])
  return out
}

const defaultFormat = (v: number) => (v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2))

export function LineChart({ title, x, series, unit, markers = [], height = 220, format = defaultFormat }: Props) {
  const box = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(600)
  const [hover, setHover] = useState<number | null>(null)
  const [table, setTable] = useState(false)
  useEffect(() => {
    const el = box.current
    if (!el) return
    const ro = new ResizeObserver(([e]) => setWidth(Math.max(280, e.contentRect.width)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  const xMax = Math.max(1, x.length ? x[x.length - 1] : 1, ...markers.map((m) => m.x))
  const yMax = niceMax(Math.max(0, ...series.flatMap((s) => s.values.filter(Number.isFinite))) * 1.08)
  const iw = width - PAD.left - PAD.right
  const ih = height - PAD.top - PAD.bottom
  const sx = (v: number) => PAD.left + (v / xMax) * iw
  const sy = (v: number) => PAD.top + ih - (v / yMax) * ih
  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((f) => f * yMax)
  const xStep = niceMax(xMax / 6)
  const xTicks: number[] = []
  for (let v = 0; v <= xMax + 1e-9; v += xStep) xTicks.push(v)

  const onMove = (e: PointerEvent<SVGRectElement>) => {
    if (!x.length) return
    const r = e.currentTarget.getBoundingClientRect()
    const v = ((e.clientX - r.left) / r.width) * xMax
    let best = 0
    for (let i = 1; i < x.length; i++) if (Math.abs(x[i] - v) < Math.abs(x[best] - v)) best = i
    setHover(best)
  }

  // End labels for a few series, nudged apart so they do not collide.
  const ends = series
    .map((s) => ({ s, v: s.values.findLast(Number.isFinite) }))
    .filter((e): e is { s: Series; v: number } => e.v !== undefined)
    .map(({ s, v }) => ({ name: s.name, color: s.color, y: sy(v) }))
    .sort((a, b) => a.y - b.y)
  for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 13) ends[i].y = ends[i - 1].y + 13

  const hx = hover !== null ? x[hover] : null
  return (
    <figure className="flex flex-col gap-1">
      <figcaption className="flex flex-wrap items-center gap-x-4 gap-y-1 text-sm">
        <span className="font-medium text-slate-200">{title}</span>
        {series.length > 1 && (
          <ul className="flex gap-3 text-xs text-slate-400" aria-label="Legend">
            {series.map((s) => (
              <li key={s.name} className="flex items-center gap-1.5">
                <span className="inline-block h-0.5 w-4 rounded" style={{ background: s.color }} />
                {s.name}
              </li>
            ))}
          </ul>
        )}
        <button type="button" className="chip ml-auto text-xs" onClick={() => setTable(!table)} aria-pressed={table}>
          {table ? 'Chart' : 'Table'}
        </button>
      </figcaption>
      <div ref={box} className="relative w-full">
        {table ? (
          <div className="max-h-64 overflow-auto">
            <table className="w-full text-xs">
              <thead className="sticky top-0 bg-slate-900 text-slate-400">
                <tr>
                  <th className="text-left font-normal">time (s)</th>
                  {series.map((s) => (
                    <th key={s.name} className="text-right font-normal">
                      {s.name} ({unit})
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody className="font-mono text-slate-200">
                {x.map((xv, i) => (
                  <tr key={i}>
                    <td>{xv.toFixed(1)}</td>
                    {series.map((s) => (
                      <td key={s.name} className="text-right">
                        {Number.isFinite(s.values[i]) ? format(s.values[i]) : '—'}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <svg width={width} height={height} role="img" aria-label={`${title}, ${unit}`} className="block">
            {yTicks.map((v) => (
              <g key={v}>
                <line x1={PAD.left} x2={PAD.left + iw} y1={sy(v)} y2={sy(v)} stroke="#1e293b" strokeWidth={1} />
                <text x={PAD.left - 6} y={sy(v) + 3.5} textAnchor="end" fontSize={10.5} className="fill-slate-500">
                  {format(v)}
                </text>
              </g>
            ))}
            <text x={PAD.left - 6} y={PAD.top - 9} textAnchor="end" fontSize={10.5} className="fill-slate-500">
              {unit}
            </text>
            {xTicks.map((v) => (
              <text key={v} x={sx(v)} y={height - 8} textAnchor="middle" fontSize={10.5} className="fill-slate-500">
                {Number.isInteger(v) ? v : v.toFixed(1)}s
              </text>
            ))}
            {markers.map((m, i) => (
              <g key={i}>
                <line x1={sx(m.x)} x2={sx(m.x)} y1={PAD.top} y2={PAD.top + ih} stroke="#f87171" strokeWidth={1} strokeDasharray="3 3" />
                <text x={sx(m.x) + 3} y={PAD.top + 10 + (i % 3) * 12} fontSize={10} className="fill-red-300">
                  {m.label}
                </text>
              </g>
            ))}
            {series.map((s) =>
              segments(s.values).map(([from, to]) => (
                <polyline
                  key={`${s.name}-${from}`}
                  fill="none"
                  stroke={s.color}
                  strokeWidth={2}
                  strokeLinejoin="round"
                  strokeLinecap="round"
                  points={s.values
                    .slice(from, to)
                    .map((v, i) => `${sx(x[from + i])},${sy(v)}`)
                    .join(' ')}
                />
              )),
            )}
            {series.length > 1 &&
              ends.map((e) => (
                <g key={e.name}>
                  <line x1={PAD.left + iw + 4} x2={PAD.left + iw + 12} y1={e.y} y2={e.y} stroke={e.color} strokeWidth={2} />
                  <text x={PAD.left + iw + 15} y={e.y + 3.5} fontSize={10.5} className="fill-slate-300">
                    {e.name}
                  </text>
                </g>
              ))}
            {hx !== null && hover !== null && (
              <g pointerEvents="none">
                <line x1={sx(hx)} x2={sx(hx)} y1={PAD.top} y2={PAD.top + ih} stroke="#94a3b8" strokeWidth={1} />
                {series.map((s) =>
                  Number.isFinite(s.values[hover]) ? <circle key={s.name} cx={sx(hx)} cy={sy(s.values[hover])} r={4} fill={s.color} stroke="#0f172a" strokeWidth={2} /> : null,
                )}
              </g>
            )}
            <rect x={PAD.left} y={PAD.top} width={iw} height={ih} fill="transparent" onPointerMove={onMove} onPointerLeave={() => setHover(null)} />
          </svg>
        )}
        {!table && hx !== null && hover !== null && (
          <div
            className="pointer-events-none absolute top-1 rounded-md border border-slate-700 bg-slate-900/95 px-2 py-1 text-xs shadow-lg"
            style={sx(hx) > width / 2 ? { right: width - sx(hx) + 10 } : { left: sx(hx) + 10 }}
          >
            <div className="text-slate-400">{hx.toFixed(1)} s</div>
            {series.map((s) => (
              <div key={s.name} className="flex items-center gap-2">
                <span className="inline-block h-0.5 w-3 rounded" style={{ background: s.color }} />
                <span className="font-mono font-semibold text-slate-100">
                  {Number.isFinite(s.values[hover]) ? `${format(s.values[hover])} ${unit}` : 'no data'}
                </span>
                <span className="text-slate-400">{s.name}</span>
              </div>
            ))}
          </div>
        )}
      </div>
    </figure>
  )
}
