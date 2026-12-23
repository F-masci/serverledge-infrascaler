import { useEffect, useState } from 'react'
import { Badge } from './Workers'
import { Chart } from './Chart'
import { get, clock, fmt, state, pct, ratio, type Detail, type Point } from './data'

export function Charts({ points, interval }: { points: Point[]; interval: number }) {
  return (
    <div className="charts">
      {(['Throughput', 'Failures and rejections', 'CPU', 'Memory'] as const).map((kind) => (
        <Chart key={kind} kind={kind} interval={interval} points={points} />
      ))}
    </div>
  )
}
export function Facts({ title, items }: { title: string; items: Record<string, string | number> }) {
  return (
    <section className="card facts">
      <h2>{title}</h2>
      <dl>
        {Object.entries(items).map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd>{v}</dd>
          </div>
        ))}
      </dl>
    </section>
  )
}
export function DetailView({
  id,
  revision,
  instance,
  minutes,
  interval,
  paused,
}: {
  id: string
  revision: number
  instance: string
  minutes: number
  interval: number
  paused: boolean
}) {
  const [d, set] = useState<Detail>(),
    [error, fail] = useState('')
  useEffect(() => {
    if (paused) return
    const abort = new AbortController()
    get<Detail>('workers/' + encodeURIComponent(id), abort.signal)
      .then((data) => {
        if (abort.signal.aborted || data.instance_id !== instance) return
        set((prev) => (prev && data.revision < prev.revision ? prev : data))
        fail('')
      })
      .catch((e) => {
        if (!abort.signal.aborted)
          fail(e.message === '404' ? 'This worker left the zone.' : 'Unable to read worker data.')
      })
    return () => abort.abort()
  }, [id, instance, revision, paused])
  if (paused && !d) return <section className="card empty">Resume to load this worker.</section>
  if (error || !d)
    return <section className="card empty">{error || 'Reading worker snapshot…'}</section>
  const m = d.component,
    s = d.snapshot?.stats
  const life = s?.container_lifecycle
  const host = s?.resource_usage
  const mem = host && !host.stale ? host.memory : null
  const end = d.history.at(-1)?.at
  return (
    <>
      <section className="card identity">
        <Badge value={state(m)} />
        <span>
          Ring <strong>{m.ring}</strong>
        </span>
        <span>
          Architecture <strong>{m.architecture}</strong>
        </span>
        <span>
          Flavor <strong>{m.flavor || '—'}</strong>
        </span>
        <span>
          Received <strong>{m.last_success_at ? clock(m.last_success_at) : '—'}</strong>
        </span>
        <span>
          Uptime <strong>{d.snapshot ? fmt(d.snapshot.uptime_seconds / 60) + ' min' : '—'}</strong>
        </span>
      </section>
      {m.state !== 'online' && (
        <div className="notice">
          {m.error || 'Waiting for a successful poll.'} {s && 'Showing the last valid snapshot.'}
        </div>
      )}
      {s && (
        <>
          {d.revision !== revision && (
            <small>
              Showing worker revision {d.revision} · zone revision {revision}
            </small>
          )}
          <Charts
            points={d.history.filter(
              (p) => !end || Date.parse(end) - Date.parse(p.at) < minutes * 60000,
            )}
            interval={interval}
          />
          <div className="grid3">
            <Facts
              title="Resources"
              items={{
                'CPU allocated': fmt(m.cpu_allocated) + ' / ' + fmt(m.cpu_total),
                'Host CPU': pct(m.cpu_usage == null ? null : m.cpu_usage * 100),
                'Host memory': mem ? pct(ratio(mem.used_bytes, mem.total_bytes)) : '—',
                'Allocated memory':
                  fmt(m.memory_allocated_mb) + ' / ' + fmt(m.memory_total_mb) + ' MiB',
                'Warm / busy containers': m.warm + ' / ' + m.busy,
              }}
            />
            <Facts
              title="Invocations · totals since start"
              items={{
                'In flight now': m.in_flight,
                'Local successes': s.local_success_total,
                'Local failures': s.local_failure_total,
                'Cold / warm starts': fmt(s.cold_starts_total) + ' / ' + fmt(s.warm_starts_total),
                'SLO misses / checked': fmt(s.slo_violated_total) + ' / ' + fmt(s.slo_evaluated_total),
              }}
            />
            <Facts
              title="Scheduling · totals since start"
              items={{
                'Queue now / capacity': m.queue + ' / ' + fmt(s.queue_capacity),
                'Local decisions': s.local_decisions_total,
                Offloads: s.offloads_total,
                'Offload failures': s.offload_failures_total,
                Drops: s.drops_total,
              }}
            />
          </div>
          <section className="card">
            <h2 className="pad">Recent invocations</h2>
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    {['Time', 'Function', 'Mode', 'Route', 'Result', 'Elapsed', 'SLO'].map((v) => (
                      <th key={v}>{v}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {s.recent?.map((t, i) => (
                    <tr key={i}>
                      <td>{clock(t.finished_at)}</td>
                      <td>{t.function}</td>
                      <td>{t.async ? 'Async' : 'Sync'}</td>
                      <td>{t.route || '—'}</td>
                      <td>{t.result}</td>
                      <td>{fmt(t.elapsed_seconds * 1000, 2)} ms</td>
                      <td>{t.slo_met == null ? '—' : t.slo_met ? 'Met' : 'Missed'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {!s.recent?.length && <p className="pad">No recent invocations reported.</p>}
          </section>
          <section className="card">
            <h2 className="pad">Functions · current generation</h2>
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    {['Function', 'Success', 'Failed', 'Offloads', 'Cold starts', 'Warm', 'Busy'].map(
                      (v) => (
                        <th key={v}>{v}</th>
                      ),
                    )}
                  </tr>
                </thead>
                <tbody>
                  {s.functions?.map((f) => {
                    const p = s.pools?.find((p) => p.function === f.function)
                    return (
                      <tr key={f.function}>
                        <td>{f.function}</td>
                        <td>{f.workload.local_success_total}</td>
                        <td>{f.workload.local_failure_total}</td>
                        <td>{f.workload.offloads_total}</td>
                        <td>{f.workload.cold_starts_total}</td>
                        <td>{p?.warm ?? 0}</td>
                        <td>{p?.busy ?? 0}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </div>
            {!s.functions?.length && <p className="pad">No function samples yet.</p>}
          </section>
          <section className="card">
            <h2 className="pad">
              Local timings · last {s.timing_window_size || '—'} samples per series
            </h2>
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    {[
                      'Function',
                      'Mode',
                      'Start',
                      'Samples',
                      'Response mean',
                      'Response p95',
                      'Execution mean',
                    ].map((v) => (
                      <th key={v}>{v}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {s.local_timings?.map((t, i) => (
                    <tr key={i}>
                      <td>{t.function}</td>
                      <td>{t.async ? 'Async' : 'Sync'}</td>
                      <td>{t.warm ? 'Warm' : 'Cold'}</td>
                      <td>{t.response.count}</td>
                      <td>{fmt(t.response.mean_seconds * 1000)} ms</td>
                      <td>{fmt(t.response_quantiles_seconds.p95 * 1000)} ms</td>
                      <td>{fmt(t.execution.mean_seconds * 1000)} ms</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {!s.local_timings?.length && <p className="pad">No completed timings yet.</p>}
          </section>
          <div className="grid3">
            {life && (
              <Facts
                title="Container lifecycle · since start"
                items={{
                  Created: life.created_total,
                  Destroyed: life.destroyed_total,
                  Evicted: life.evicted_total,
                  'Creation failures': life.creation_failures_total,
                }}
              />
            )}
            <Facts
              title="Drop reasons · since start"
              items={Object.fromEntries(
                Object.entries(s.drops_by_reason_total ?? {}).map(([k, v]) => [
                  k.replaceAll('_', ' '),
                  v,
                ]),
              )}
            />
            <Facts
              title="Offload round trip · sliding window"
              items={
                s.forwarding_timings?.length
                  ? Object.fromEntries(
                      s.forwarding_timings.map((t) => [
                        t.function + (t.async ? ' async' : ' sync'),
                        fmt(t.round_trip.mean_seconds * 1000) + ' ms',
                      ]),
                    )
                  : { Samples: 0 }
              }
            />
          </div>
        </>
      )}
    </>
  )
}
