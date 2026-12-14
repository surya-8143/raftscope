// The live connection to the gateway: one WebSocket, reconnected with
// backoff, feeding a small store that React reads with
// useSyncExternalStore.

import { useSyncExternalStore } from 'react'
import type { Action, BenchSample, BenchUpdate, ClusterView, Message, RaftEvent, ScenarioState } from '../api/types'

/** Events and actions kept in memory for the views. */
const MAX_EVENTS = 4000
const MAX_ACTIONS = 300

export interface TimedAction extends Action {
  t: number
}

export interface LiveState {
  connection: 'connecting' | 'open' | 'closed'
  cluster: ClusterView | null
  /** When the cluster view was received (ms), for extrapolating timers. */
  clusterAt: number
  events: RaftEvent[]
  actions: TimedAction[]
  scenario: ScenarioState | null
  bench: BenchUpdate | null
  benchSamples: BenchSample[]
  recording: string
  /** Messages this client missed because it fell behind, in the last
   * few seconds (the count resets once updates flow again). */
  dropped: number
  lastError: string
}

const initial: LiveState = {
  connection: 'connecting',
  cluster: null,
  clusterAt: 0,
  events: [],
  actions: [],
  scenario: null,
  bench: null,
  benchSamples: [],
  recording: '',
  dropped: 0,
  lastError: '',
}

type Listener = () => void

class LiveStore {
  private state: LiveState = initial
  private listeners = new Set<Listener>()
  private ws: WebSocket | null = null
  private retry = 500
  private started = false
  private droppedTimer: ReturnType<typeof setTimeout> | undefined

  subscribe = (l: Listener) => {
    this.listeners.add(l)
    this.start()
    return () => {
      this.listeners.delete(l)
    }
  }

  getSnapshot = () => this.state

  /** Seeds the benchmark samples from GET /api/bench (they are not in hello). */
  setBench(bench: BenchUpdate, samples: BenchSample[]) {
    this.set({ bench, benchSamples: samples })
  }

  private set(patch: Partial<LiveState>) {
    this.state = { ...this.state, ...patch }
    for (const l of this.listeners) l()
  }

  private start() {
    if (this.started) return
    this.started = true
    this.connect()
  }

  private connect() {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
    const ws = new WebSocket(`${proto}//${location.host}/ws`)
    this.ws = ws
    this.set({ connection: 'connecting' })
    ws.onopen = () => {
      this.retry = 500
      ws.send(JSON.stringify({ type: 'subscribe' }))
    }
    ws.onmessage = (e) => {
      try {
        this.handle(JSON.parse(e.data as string) as Message)
      } catch (err) {
        this.set({ lastError: String(err) })
      }
    }
    ws.onclose = () => {
      if (this.ws !== ws) return
      this.ws = null
      this.set({ connection: 'closed' })
      setTimeout(() => this.connect(), this.retry)
      this.retry = Math.min(this.retry * 2, 5000)
    }
  }

  private handle(m: Message) {
    const s = this.state
    switch (m.type) {
      case 'hello':
        this.set({
          connection: 'open',
          cluster: m.cluster ?? null,
          clusterAt: Date.now(),
          scenario: m.scenario ?? null,
          recording: m.recording ?? '',
          lastError: '',
        })
        break
      case 'status':
        this.set({ cluster: m.cluster ?? s.cluster, clusterAt: Date.now() })
        break
      case 'events': {
        if (!m.events?.length) break
        let events = s.events.concat(m.events)
        if (events.length > MAX_EVENTS) events = events.slice(events.length - MAX_EVENTS)
        this.set({ events })
        break
      }
      case 'action': {
        if (!m.action) break
        let actions = s.actions.concat({ ...m.action, t: m.t })
        if (actions.length > MAX_ACTIONS) actions = actions.slice(actions.length - MAX_ACTIONS)
        this.set({ actions })
        break
      }
      case 'scenario':
        this.set({ scenario: m.scenario ?? null })
        break
      case 'bench': {
        const b = m.bench
        if (!b) break
        const fresh = !s.bench || s.bench.started !== b.started
        let samples = fresh ? [] : s.benchSamples
        if (b.sample) samples = samples.concat(b.sample)
        this.set({ bench: b, benchSamples: samples })
        break
      }
      case 'overflow':
        this.set({ dropped: s.dropped + (m.dropped ?? 0) })
        clearTimeout(this.droppedTimer)
        this.droppedTimer = setTimeout(() => this.set({ dropped: 0 }), 10_000)
        break
      case 'error':
        this.set({ lastError: m.error ?? 'error' })
        break
    }
  }
}

export const live = new LiveStore()

export function useLive(): LiveState {
  return useSyncExternalStore(live.subscribe, live.getSnapshot)
}

/** Live animation time: a little behind the clock, so that the events of
 * a 50 ms batch play out in order rather than all at once. */
export const LIVE_LAG_MS = 250
export const liveNow = () => Date.now() - LIVE_LAG_MS
