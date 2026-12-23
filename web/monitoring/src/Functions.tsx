import { useState } from 'react'
import { Chart } from './Chart'
import { Facts } from './Detail'
import { workerLink } from './Workers'
import { functionLink, fmt, usePage, type View } from './data'

type Row = {
  name: string
  workers: number
  reporting: number
  with_timing: number
  executions: number | null
}
type Selected = Row & {
  history: (Pick<Row, 'workers' | 'reporting' | 'executions'> & { at: string })[] | null
  sources: { id: string; ring: string; executions: number | null; with_timing: boolean }[] | null
}
export function Functions({ v, paused }: { v: View; paused: boolean }) {
  const { data, message } = usePage<Row[]>('functions', v.revision, paused)
  const [query, search] = useState('')
  const [limit, more] = useState(40)
  if (!data) return <div className="card empty">{message}</div>
  const term = query.trim().toLowerCase()
  const rows = data
    .filter((f) => f.name.toLowerCase().includes(term))
    .sort((a, b) => (b.executions ?? -1) - (a.executions ?? -1))
  return (
    <section className="card">
      <div className="toolbar">
        <h2>Observed functions · {rows.length}</h2>
        <label className="search">
          <input
            aria-label="Filter functions"
            placeholder="Find a function"
            value={query}
            onChange={(e) => {
              search(e.target.value)
              more(40)
            }}
          />
        </label>
      </div>
      <div className="scroll">
        <table>
          <thead>
            <tr>
              <th>Function</th>
              <th>Local completions / s</th>
              <th>Reporting / observed workers</th>
              <th>Workers with timings</th>
            </tr>
          </thead>
          <tbody>
            {rows.slice(0, limit).map((f) => (
              <tr key={f.name}>
                <td>
                  <a className="worker" href={functionLink(f.name)}>
                    {f.name}
                  </a>
                </td>
                <td>{fmt(f.executions, 3)}</td>
                <td>
                  {f.reporting} / {f.workers}
                </td>
                <td>{f.with_timing}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!rows.length && (
        <p className="pad">
          {query ? 'No matching functions.' : 'No functions reported by online workers.'}
        </p>
      )}
      {rows.length > limit && (
        <footer>
          <button className="control" onClick={() => more(limit + 40)}>
            Show more
          </button>
        </footer>
      )}
    </section>
  )
}
export function FunctionView({
  v,
  id,
  paused,
  minutes,
}: {
  v: View
  id: string
  paused: boolean
  minutes: number
}) {
  const { data: f, message } = usePage<Selected>(
    'functions/' + encodeURIComponent(id),
    v.revision,
    paused,
  )
  if (!f) return <div className="card empty">{message}</div>
  const end = Date.parse(f.history?.at(-1)?.at ?? v.zone.at)
  const points = f.history
    ?.filter((p) => end - Date.parse(p.at) < minutes * 60000)
    .map((p) => ({
      at: p.at,
      rates: p.executions == null ? null : { executions: p.executions },
      coverage: { workers: p.workers, reporting_rates: p.reporting },
    }))
  return (
    <>
      <div className="charts">
        <Facts
          title="Local activity"
          items={{
            'Completions / s': fmt(f.executions, 3),
            'Reporting / observed workers': f.reporting + ' / ' + f.workers,
            'Workers with timings': f.with_timing,
          }}
        />
        {points?.length ? (
          <Chart kind="Function throughput" points={points} interval={v.interval_seconds} />
        ) : (
          <div className="card empty">No retained history for this function.</div>
        )}
      </div>
      <section className="card">
        <h2 className="pad">Worker contributions</h2>
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Worker</th>
                <th>Ring</th>
                <th>Local completions / s</th>
                <th>Local timings</th>
              </tr>
            </thead>
            <tbody>
              {f.sources
                ?.slice()
                .sort((a, b) => a.id.localeCompare(b.id))
                .map((s) => (
                  <tr key={s.id}>
                    <td>
                      <a className="worker" href={workerLink(s.id)}>
                        {s.id}
                      </a>
                    </td>
                    <td>{s.ring}</td>
                    <td>{fmt(s.executions, 3)}</td>
                    <td>{s.with_timing ? 'Available' : '—'}</td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
        {!f.sources?.length && <p className="pad">Only retained history is available.</p>}
      </section>
    </>
  )
}
