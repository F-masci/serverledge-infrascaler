import { useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import * as Dialog from '@radix-ui/react-dialog'
import {
  Activity,
  ArrowLeft,
  Boxes,
  Clock3,
  Cpu,
  Database,
  History,
  LayoutDashboard,
  MapPin,
  MemoryStick,
  Pause,
  Play,
  Server,
  X,
  type LucideIcon,
} from 'lucide-react'
import {
  useLive,
  clock,
  fmt,
  pct,
  ratio,
  get,
  type Activity as Entry,
  type Point,
  type View,
} from './data'
import { Functions, FunctionView } from './Functions'
import { Services, ServiceView, serviceLink } from './Services'
import { Workers, Badge, workerLink } from './Workers'
import { DetailView, Facts, Charts } from './Detail'
import '@fontsource-variable/inter/index.css'
import './style.css'

function HistoryPanel({ revision, frozen }: { revision: number; frozen?: Entry[] }) {
  const [entries, setEntries] = useState<Entry[]>([]),
    [error, setError] = useState(false)
  useEffect(() => {
    if (frozen) {
      setEntries(frozen)
      setError(false)
      return
    }
    const a = new AbortController()
    get<Entry[]>('activity', a.signal)
      .then((e) => {
        setEntries(e)
        setError(false)
      })
      .catch(() => {
        if (!a.signal.aborted) setError(true)
      })
    return () => a.abort()
  }, [revision, frozen])
  return (
    <Dialog.Portal>
      <Dialog.Overlay className="overlay" />
      <Dialog.Content className="panel" aria-describedby={undefined}>
        <div className="heading">
          <Dialog.Title>Zone activity</Dialog.Title>
          <Dialog.Close aria-label="Close activity">
            <X size={20} />
          </Dialog.Close>
        </div>
        {frozen && <p>Paused · up to 12 recent events</p>}
        {error && <p>Unable to refresh events.</p>}
        {!entries.length && <p>No events recorded yet.</p>}
        {entries.map((e, i) => (
          <div className="entry" key={i}>
            <small>{clock(e.time)}</small>
            <span>{e.component}</span>
            <Badge value={e.state} />
          </div>
        ))}
      </Dialog.Content>
    </Dialog.Portal>
  )
}
function Metric({
  icon: Icon,
  label,
  value,
  unit,
  foot,
}: {
  icon: LucideIcon
  label: string
  value: string
  unit?: string
  foot: string
}) {
  return (
    <section className="card kpi">
      <div className="heading">
        {label}
        <span>
          <Icon size={17} />
        </span>
      </div>
      <div className="figure">
        {value} <small>{unit}</small>
      </div>
      <small>{foot}</small>
    </section>
  )
}
function Overview({ v, points }: { v: View; points: Point[] }) {
  const z = v.zone,
    r = z.rates,
    q = z.quality
  const quality = (value: number | null, n: number, total: number) =>
    value == null ? '—' : pct(100 * value) + ' · ' + fmt(n) + ' / ' + fmt(total)
  const live = (n: number | undefined) => (z.online ? fmt(n ?? 0) : '—')
  const workers = v.components.filter((m) => m.kind === 'workers')
  const draining = workers.filter((m) => m.state === 'online' && m.draining).length
  const unreachable = workers.filter((m) => m.state === 'unreachable').length
  const workerFoot = [
    z.status,
    (z.stale ?? 0) + ' stale',
    ...(unreachable ? [unreachable + ' unreachable'] : []),
    ...(draining ? [draining + ' draining'] : []),
  ].join(' · ')
  return (
    <>
      <div className="metrics">
        <Metric
          icon={Server}
          label="Workers online"
          value={String(z.online)}
          unit={'/ ' + z.workers}
          foot={workerFoot}
        />
        <Metric
          icon={Activity}
          label="Local completions"
          value={fmt(r?.executions, 2)}
          unit="req/s"
          foot={z.reporting_rates + ' of ' + z.workers + ' reporting rates'}
        />
        <Metric
          icon={Cpu}
          label="CPU allocated"
          value={pct(ratio(z.cpu_allocated, z.cpu_total))}
          foot={
            z.online
              ? fmt(z.cpu_allocated) +
                ' / ' +
                fmt(z.cpu_total) +
                ' online cores' +
                ((z.known_cpu ?? 0) > z.cpu_total ? ' · ' + fmt(z.known_cpu) + ' known' : '')
              : 'No online capacity'
          }
        />
        <Metric
          icon={MemoryStick}
          label="Memory allocated"
          value={pct(ratio(z.memory_allocated_mb, z.memory_total_mb))}
          foot={
            z.online
              ? fmt(z.memory_allocated_mb / 1024) +
                ' / ' +
                fmt(z.memory_total_mb / 1024) +
                ' GiB online'
              : 'No online capacity'
          }
        />
      </div>
      <div className="grid3">
        <Facts
          title={
            'Outcomes · ' +
            fmt(q.seconds, 2) +
            ' / ' +
            q.window_seconds +
            's' +
            (q.partial ? ' · partial' : '')
          }
          items={{
            Failures: quality(q.failure_ratio, q.errors, q.executions),
            'Scheduling drops': quality(q.drop_ratio, q.drops, q.decisions),
            'Cold starts': quality(q.cold_ratio, q.cold, q.cold + q.warm),
            'SLO misses': quality(q.violation_ratio, q.violations, q.evaluated),
          }}
        />
        <Facts
          title="Worker activity · live"
          items={{
            'In flight / queued': live(z.in_flight) + ' / ' + live(z.queue),
            'Busy / warm containers': live(z.busy) + ' / ' + live(z.warm),
            'Offloads / s': fmt(r?.offloads),
            ...(z.balancers
              ? {
                  'LB ingress / s':
                    fmt(z.ingress) + ' · ' + (z.ingress_reporting ?? 0) + ' / ' + z.balancers + ' LB',
                }
              : {}),
          }}
        />
        <Facts
          title="Resources · live"
          items={{
            'Host CPU':
              pct(z.cpu_usage == null ? null : z.cpu_usage * 100) +
              ' · ' +
              z.measured +
              '/' +
              z.workers,
            'Host memory':
              pct(ratio(z.host_used_bytes ?? 0, z.host_total_bytes ?? 0)) +
              ' · ' +
              (z.memory_reporting ?? 0) +
              '/' +
              z.workers,
            'Free / available (MiB)': live(z.memory_free_mb) + ' / ' + live(z.memory_available_mb),
          }}
        />
      </div>
      <Charts points={points} interval={v.interval_seconds} />
      <div className="charts">
        <section className="card pad">
          <div className="heading">
            <h2>Highest CPU allocation</h2>
            <a href="#/workers">All workers</a>
          </div>
          {workers
            .filter((m) => m.state === 'online' && m.cpu_total > 0)
            .sort((a, b) => b.cpu_allocated / b.cpu_total - a.cpu_allocated / a.cpu_total)
            .slice(0, 5)
            .map((m) => (
              <a key={m.id} href={workerLink(m.id)} className="entry">
                <span>{m.id}</span>
                <strong>{pct(ratio(m.cpu_allocated, m.cpu_total))}</strong>
              </a>
            ))}
          {!z.cpu_total && <p>No capacity reported.</p>}
        </section>
        <section className="card pad">
          <h2>Recent activity</h2>
          {v.events.slice(0, 5).map((e, i) => (
            <div className="entry" key={i}>
              <small>{clock(e.time)}</small>
              <span>{e.component}</span>
              <Badge value={e.state} />
            </div>
          ))}
          {!v.events.length && <p>No events recorded yet.</p>}
        </section>
      </div>
      {v.components.some((m) => m.kind !== 'workers') && (
        <section className="card pad">
          <h2>Zone services</h2>
          {v.components
            .filter((m) => m.kind !== 'workers')
            .map((m) => (
              <a className="entry" href={serviceLink(m)} key={m.kind + m.id}>
                <Boxes size={16} />
                <span>
                  {m.kind === 'controllers' ? 'Infrastructure controller · ' + m.ring : m.kind === 'zone-controllers' ? 'Zone controller' : 'Load balancer'}{' '}
                  · {m.id}
                </span>
                <Badge value={m.state} />
              </a>
            ))}
        </section>
      )}
    </>
  )
}
function App() {
  const [activityOpen, showActivity] = useState(false)
  const [path, setPath] = useState(location.hash),
    [paused, pause] = useState(false),
    [selection, range] = useState(0)
  const { view: v, connected } = useLive(paused)
  useEffect(() => {
    const update = () => {
      setPath(location.hash)
      window.scrollTo(0, 0)
    }
    window.addEventListener('hashchange', update)
    return () => window.removeEventListener('hashchange', update)
  }, [])
  const pages: Record<string, string> = {
    workers: 'Workers',
    functions: 'Functions',
    'load-balancers': 'Load balancers',
    'zone-controllers': 'Zone controllers',
    controllers: 'Rings & controllers',
  }
  const [, section, ...parts] = path.split('/')
  const page = Object.hasOwn(pages, section) ? section : ''
  let id = ''
  if (page && parts.length) {
    try {
      id = decodeURIComponent(parts.join('/'))
    } catch {
      id = 'invalid'
    }
  }
  const key = (v?.instance_id ?? '') + path
  const limit = (v?.history_seconds ?? 300) / 60,
    minutes = selection && selection <= limit ? selection : limit
  const end = v?.history.at(-1)?.at
  const points =
    v?.history.filter((p) => !end || Date.parse(end) - Date.parse(p.at) < minutes * 60000) ?? []
  const status = paused ? 'Paused' : connected ? 'Live' : 'Reconnecting'
  return (
    <>
      <header>
        <div className="shell bar">
          <a href="#/" className="logo">
            <svg width="32" height="32" viewBox="0 0 32 32" fill="none" aria-hidden="true">
              <rect width="32" height="32" rx="9" fill="#087e72" />
              <path d="M6 11 16 6l10 5-10 5z" fill="#fff" />
              <path
                d="m6 16 10 5 10-5M6 21l10 5 10-5"
                stroke="#fff"
                strokeWidth="2.2"
                strokeLinejoin="round"
              />
            </svg>
            ServerlEdge
          </a>
          <nav>
            <a href="#/" className={!page ? 'active' : ''}>
              <LayoutDashboard /> Overview
            </a>
            {Object.entries(pages).map(([route, label]) => (
              <a key={route} href={'#/' + route} className={page === route ? 'active' : ''}>
                {route === 'workers' && <Server />}
                {label}
              </a>
            ))}
          </nav>
          <div className="tools">
            <span className="area">
              <MapPin size={15} />
              {v?.area ?? 'Zone'}
            </span>
            <Dialog.Root open={activityOpen} onOpenChange={showActivity}>
              <Dialog.Trigger className="control" aria-label="Zone activity">
                <History size={17} />
                <span>Activity</span>
              </Dialog.Trigger>
              {activityOpen && (
                <HistoryPanel frozen={paused ? v?.events : undefined} revision={v?.revision ?? 0} />
              )}
            </Dialog.Root>
          </div>
        </div>
      </header>
      <main className="shell">
        {id && (
          <a href={'#/' + page} className="back">
            <ArrowLeft size={15} />
            {pages[page]}
          </a>
        )}
        <div className="title">
          <div>
            <h1>{id || pages[page] || 'Zone overview'}</h1>
            <div className="subtitle">
              <span className={'signal ' + status}>
                <i />
                {status}
              </span>
              {v && (
                <>
                  <span>Updated {clock(v.zone.at)}</span>
                  <span>Interval {v.interval_seconds}s</span>
                  <span>
                    Poll {fmt(v.collection.round_duration_seconds * 1000, 0)} ms ·{' '}
                    {v.collection.targets_total} targets · {v.collection.targets_failed} failed
                  </span>
                </>
              )}
            </div>
          </div>
          <div className="controls">
            {(!page || (id && page !== 'controllers' && page !== 'zone-controllers')) && (
              <label className="range">
                <Clock3 size={15} />
                <select
                  aria-label="History range"
                  value={minutes}
                  onChange={(e) => range(+e.target.value)}
                >
                  {[...[1, 3, 5].filter((n) => n < limit), limit].map((n) => (
                    <option key={n} value={n}>
                      Last {n < 1 ? fmt(n * 60) + ' s' : fmt(n, 2) + ' min'}
                    </option>
                  ))}
                </select>
              </label>
            )}
            <button className="control" onClick={() => pause(!paused)}>
              {paused ? <Play size={15} /> : <Pause size={15} />}
              {paused ? 'Resume' : 'Pause'}
            </button>
          </div>
        </div>
        {v?.collection.round_overrun && (
          <div className="notice">
            Collection exceeded the polling interval. Updates may be delayed.
          </div>
        )}
        {v && !v.discovery_ok && (
          <div className="notice">
            <Database size={16} /> Registry unavailable. Showing the last known inventory.
          </div>
        )}
        {!v ? (
          <div className="card empty">Connecting to the monitoring server…</div>
        ) : page === 'functions' ? (
          id ? (
            <FunctionView key={key} v={v} minutes={minutes} paused={paused} id={id} />
          ) : (
            <Functions key={key} v={v} paused={paused} />
          )
        ) : page === 'zone-controllers' || page === 'controllers' || page === 'load-balancers' ? (
          id ? (
            <ServiceView key={key} v={v} minutes={minutes} paused={paused} kind={page} id={id} />
          ) : (
            <Services v={v} kind={page} />
          )
        ) : id ? (
          <DetailView
            interval={v.interval_seconds}
            paused={paused}
            key={v.instance_id + ':' + id}
            instance={v.instance_id}
            id={id}
            revision={v.revision}
            minutes={minutes}
          />
        ) : page === 'workers' ? (
          <Workers workers={v.components.filter((m) => m.kind === 'workers')} />
        ) : (
          <Overview v={v} points={points} />
        )}
      </main>
    </>
  )
}
createRoot(document.getElementById('root')!).render(<App />)
