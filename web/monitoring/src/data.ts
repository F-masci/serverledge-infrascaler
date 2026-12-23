import { useEffect, useRef, useState } from 'react'
export type Rates = {
  executions: number
  errors: number
  cold: number
  warm: number
  drops: number
  offloads: number
  violations: number
  evaluated: number
}
export type Coverage = {
  status: string
  measured: number
  online: number
  workers: number
  reporting_rates: number
  memory_reporting?: number
  known_cpu?: number
  stale?: number
  balancers?: number
  ingress_reporting?: number
  outcomes_reporting?: number
}
type Quality = {
  window_seconds: number
  decisions: number
  seconds: number
  partial: boolean
  executions: number
  errors: number
  drops: number
  cold: number
  warm: number
  evaluated: number
  violations: number
  failure_ratio: number | null
  drop_ratio: number | null
  cold_ratio: number | null
  violation_ratio: number | null
}
export type Point = {
  coverage?: Coverage
  local_rejections?: number
  upstream_rejections?: number
  lb_errors?: number
  memory_busy_mb?: number
  memory_warm_mb?: number
  memory_free_mb?: number
  memory_available_mb?: number
  host_used_bytes?: number
  host_total_bytes?: number
  cores: number
  at: string
  cpu_allocated: number
  cpu_total: number
  memory_allocated_mb: number
  memory_total_mb: number
  cpu_usage: number | null
  busy: number
  warm: number
  in_flight: number
  queue: number
  rates: Rates | null
  ingress: number | null
}
export type Member = Point & {
  kind: string
  id: string
  architecture: string
  ring: string
  flavor: string
  state: string
  draining?: boolean
  last_success_at: string | null
  error?: string
  instance_id?: string
}
export type Activity = { time: string; component: string; state: string }
export type View = {
  instance_id: string
  collection: {
    round_duration_seconds: number
    round_overrun: boolean
    targets_total: number
    targets_failed: number
  }
  area: string
  revision: number
  interval_seconds: number
  discovery_ok: boolean
  components: Member[]
  history_seconds: number
  zone: Point & Coverage & { quality: Quality }
  history: Point[]
  events: Activity[]
}
type Timing = {
  function: string
  warm: boolean
  async: boolean
  response: { count: number; mean_seconds: number }
  response_quantiles_seconds: { p95: number }
  execution: { mean_seconds: number }
}
type Stats = {
  timing_window_size: number
  recent?: {
    function: string
    async: boolean
    finished_at: string
    route: string
    result: string
    elapsed_seconds: number
    slo_met?: boolean
  }[]
  local_success_total: number
  local_failure_total: number
  drops_total: number
  offloads_total: number
  offload_failures_total: number
  cold_starts_total: number
  warm_starts_total: number
  slo_evaluated_total: number
  slo_violated_total: number
  queue_capacity: number
  local_decisions_total: number
  drops_by_reason_total: Record<string, number>
  pools: { function: string; busy: number; warm: number }[]
  functions: {
    function: string
    workload: {
      local_success_total: number
      local_failure_total: number
      offloads_total: number
      cold_starts_total: number
    }
  }[]
  local_timings: Timing[]
  forwarding_timings: {
    function: string
    async: boolean
    round_trip: { count: number; mean_seconds: number }
  }[]
  container_lifecycle: {
    created_total: number
    destroyed_total: number
    evicted_total: number
    creation_failures_total: number
  }
  resource_usage?: { stale: boolean; memory?: { used_bytes: number; total_bytes: number } }
}
export type Detail = {
  instance_id: string
  revision: number
  component: Member
  history: Point[]
  snapshot: null | { stats: Stats; uptime_seconds: number }
}
export const fmt = (v: number | null | undefined, d = 1) =>
  v == null || !Number.isFinite(v) ? '—' : v.toLocaleString('en-US', { maximumFractionDigits: d })
export const ratio = (n: number, d: number) => (d > 0 ? (100 * n) / d : null)
export const pct = (v: number | null) => (v == null ? '—' : fmt(v) + '%')
export const clock = (iso: string) => new Date(iso).toLocaleTimeString('en-GB')
export const state = (m: Member) => (m.state === 'online' && m.draining ? 'draining' : m.state)
export async function get<T>(path: string, signal: AbortSignal): Promise<T> {
  const res = await fetch('/api/v1/' + path, { signal })
  if (!res.ok) throw Error(String(res.status))
  return res.json()
}

// One stream per tab. Coalesce revisions while a read is pending, then fetch
// the most recent view. Reconnecting always refreshes the baseline.
export function useLive(paused: boolean) {
  const [view, setView] = useState<View>()
  const [connected, setConnected] = useState(false)
  useEffect(() => {
    if (paused) return
    const abort = new AbortController()
    const stream = new EventSource('/api/v1/events')
    let active = false,
      dirty = false,
      open = false
    const update = async () => {
      if (active) {
        dirty = true
        return
      }
      active = true
      try {
        const v = await get<View>('snapshot', abort.signal)
        if (!abort.signal.aborted) {
          setView(v)
          setConnected(open)
        }
      } catch {
        if (!abort.signal.aborted) setConnected(false)
      } finally {
        active = false
        if (dirty && !abort.signal.aborted) {
          dirty = false
          void update()
        }
      }
    }
    stream.onmessage = () => {
      open = true
      void update()
    }
    stream.onerror = () => {
      open = false
      setConnected(false)
    }
    const fallback = setInterval(() => {
      if (!open) void update()
    }, 5000)
    return () => {
      clearInterval(fallback)
      stream.close()
      abort.abort()
    }
  }, [paused])
  return { view, connected }
}

export const functionLink = (name: string) => '#/functions/' + encodeURIComponent(name)

// Fetch only the open page. Coalesce revisions when transfers outlast a poll.
export function usePage<T>(path: string, revision: number, paused: boolean) {
  const [data, set] = useState<T>()
  const [error, fail] = useState('')
  const refresh = useRef<() => void>(() => {})
  useEffect(() => {
    if (paused) return
    const abort = new AbortController()
    let busy = false,
      dirty = false
    refresh.current = async () => {
      if (busy) {
        dirty = true
        return
      }
      busy = true
      try {
        const next = await get<T>(path, abort.signal)
        if (!abort.signal.aborted) {
          set(next)
          fail('')
        }
      } catch (e) {
        if (!abort.signal.aborted)
          fail(
            e instanceof Error && e.message === '404'
              ? 'No longer available in this zone.'
              : 'Unable to refresh this view.',
          )
      } finally {
        busy = false
        if (dirty && !abort.signal.aborted) {
          dirty = false
          refresh.current()
        }
      }
    }
    return () => abort.abort()
  }, [path, paused, refresh])
  useEffect(() => {
    if (!paused) refresh.current()
  }, [revision, path, paused, refresh])
  return {
    data: error ? undefined : data,
    message: error || (paused ? 'Resume to load this view.' : 'Loading…'),
  }
}
