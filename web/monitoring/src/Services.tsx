import { type ReactNode } from 'react'
import { Badge, workerLink } from './Workers'
import { Facts } from './Detail'
import { Chart } from './Chart'
import { functionLink, clock, fmt, state, usePage, type Member, type View, type Point } from './data'

export const serviceLink = (m: Member) => '#/' + m.kind + '/' + encodeURIComponent(m.id)
type Service = { instance_id: string; component: Member; history: Point[]; revision: number }
type LB = {
  routing_policy: string
  mab_enabled: boolean
  architecture_aware: boolean
  wake_enabled: boolean
  stats: {
    traffic: Record<string, number>
    errors: Record<string, number>
    rejections: Record<string, number>
    topology: Record<string, number>
    recent?: {
      function: string
      node_id: string
      forwarded_ring: string
      http_status: number
      result: string
      finished_at: string
      elapsed_seconds: number
    }[]
  }
}
type IC = {
  ring_id: string
  architecture: string
  stats: {
    pool: {
      nodes: Record<string, number>
      min_capacity: number
      max_capacity: number
      remaining_capacity: number
    }
    commands: Record<string, number>
    scaling: {
      can_scale_in: boolean
      can_scale_out: boolean
      cooldown_remaining_seconds: number
      last_action: string
    }
    nodes?: {
      node_id: string
      state: string
      flavor: string
      weight: number
      total_cpu: number
      total_memory_mb: number
    }[]
    recent_commands?: {
      command_id: string
      action: string
      origin: string
      result: string
      reason: string
      started_at: string
      duration_seconds: number
    }[]
  }
}
function Table({ title, columns, rows }: { title: string; columns: string[]; rows: ReactNode[][] }) {
  return (
    <section className="card">
      <h2 className="pad">{title}</h2>
      {rows.length ? (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                {columns.map((c) => (
                  <th key={c}>{c}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((row, i) => (
                <tr key={i}>
                  {row.map((cell, j) => (
                    <td key={j}>{cell || cell === 0 ? cell : '—'}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <p className="pad">No records available.</p>
      )}
    </section>
  )
}
export function Services({ v, kind }: { v: View; kind: string }) {
  const rows = v.components.filter((m) => m.kind === kind)
  if (kind === 'zone-controllers')
    return (
      <Table
        title="Registered zone controllers"
        columns={['Controller', 'Status', 'Last sample']}
        rows={rows.map((m) => [
          <a href={serviceLink(m)}>{m.id}</a>,
          <Badge value={state(m)} />,
          m.last_success_at && clock(m.last_success_at),
        ])}
      />
    )
  if (kind === 'load-balancers')
    return (
      <Table
        title="Registered load balancers"
        columns={[
          'Load balancer',
          'Status',
          'Ingress / s',
          'Local rejects / s',
          'Upstream 429 / s',
          'Proxy errors / s',
          'Received',
        ]}
        rows={rows.map((m) => [
          <a className="worker" href={serviceLink(m)}>
            {m.id}
          </a>,
          <Badge value={state(m)} />,
          ...[m.ingress, m.local_rejections, m.upstream_rejections, m.lb_errors].map((n) => fmt(n, 3)),
          m.last_success_at ? clock(m.last_success_at) : '—',
        ])}
      />
    )
  const rings = new Map<string, Member[]>()
  for (const m of v.components) {
    if (m.kind === 'load-balancers' || m.kind === 'zone-controllers') continue
    if (!rings.has(m.ring)) rings.set(m.ring, [])
    rings.get(m.ring)!.push(m)
  }
  return (
    <Table
      title="Rings and infrastructure controllers"
      columns={['Ring', 'Architecture', 'Online / registered workers', 'Controller', 'Status']}
      rows={Array.from(rings)
        .sort(([a], [b]) => a.localeCompare(b))
        .flatMap(([ring, members]) => {
          const workers = members.filter((m) => m.kind === 'workers')
          const controllers = members.filter((m) => m.kind === 'controllers')
          return (controllers.length ? controllers : [null]).map((c) => [
            ring,
            [...new Set(members.map((m) => m.architecture))].join(', '),
            workers.filter((m) => m.state === 'online').length + ' / ' + workers.length,
            c ? (
              <a className="worker" href={serviceLink(c)}>
                {c.id}
              </a>
            ) : (
              'Not registered'
            ),
            c ? <Badge value={state(c)} /> : '—',
          ])
        })}
    />
  )
}
const yes = (b?: boolean) => (b == null ? '—' : b ? 'Yes' : 'No')
function Balancer({ lb, points, interval }: { lb: LB; points: Point[]; interval: number }) {
  const { traffic: t, errors: e, rejections: r, topology: top, recent } = lb.stats
  return (
    <>
      <div className="grid3">
        <Facts
          title="Routing"
          items={{
            Policy: lb.routing_policy || '—',
            'Architecture aware': yes(lb.architecture_aware),
            MAB: yes(lb.mab_enabled),
            'Wake enabled': yes(lb.wake_enabled),
            'Rings / workers': fmt(top?.rings) + ' / ' + fmt(top?.workers),
          }}
        />
        <Facts
          title="Traffic"
          items={{
            Pending: fmt(t.pending),
            'In flight': fmt(t.in_flight),
            'Waiting for wake': fmt(t.waiting_wake),
            'Received since start': fmt(t.received_total),
            'Forwarded since start': fmt(t.forwarded_total),
          }}
        />
        <Facts
          title="Outcomes · since start"
          items={{
            'Local rejections': fmt(r?.local_total),
            'Upstream 429': fmt(r?.worker_total),
            'Worker errors': fmt(e?.worker_total),
            'Proxy errors': fmt(e?.proxy_total),
            Cancelled: fmt(t.cancelled_total),
          }}
        />
      </div>
      <div className="charts">
        {['Incoming traffic', 'Proxy outcomes'].map((kind) => (
          <Chart key={kind} kind={kind} points={points} interval={interval} />
        ))}
      </div>
      <Table
        title="Recent requests"
        columns={['Finished', 'Function', 'Ring', 'Target', 'HTTP', 'Result', 'Elapsed (ms)']}
        rows={
          recent?.map((x) => [
            clock(x.finished_at),
            x.function ? (
              <a className="worker" href={functionLink(x.function)}>
                {x.function}
              </a>
            ) : null,
            x.forwarded_ring,
            x.node_id,
            x.http_status || '—',
            x.result,
            fmt(x.elapsed_seconds * 1000),
          ]) ?? []
        }
      />
    </>
  )
}
function Controller({ ic, v }: { ic: IC; v: View }) {
  const { pool: p, commands: c, scaling: s, nodes, recent_commands } = ic.stats
  const workers = new Set(v.components.filter((m) => m.kind === 'workers').map((m) => m.id))
  return (
    <>
      <div className="grid3">
        <Facts
          title={'Pool · ' + ic.ring_id}
          items={{
            Ready: fmt(p.nodes?.ready),
            Provisioning: fmt(p.nodes?.provisioning),
            Draining: fmt(p.nodes?.draining),
            Standby: fmt(p.nodes?.standby),
            'Capacity min / max': fmt(p.min_capacity) + ' / ' + fmt(p.max_capacity),
            'Remaining quota': fmt(p.remaining_capacity),
          }}
        />
        <Facts
          title="Scaling"
          items={{
            Architecture: ic.architecture || '—',
            'Scale in allowed': yes(s?.can_scale_in),
            'Scale out allowed': yes(s?.can_scale_out),
            'Cooldown (s)': fmt(s?.cooldown_remaining_seconds),
            'Last action': s?.last_action || '—',
          }}
        />
        <Facts
          title="Commands · since start"
          items={{
            Received: fmt(c?.received_total),
            Accepted: fmt(c?.accepted_total),
            Rejected: fmt(c?.rejected_total),
            Completed: fmt(c?.completed_total),
            Partial: fmt(c?.partial_total),
            Failed: fmt(c?.failed_total),
          }}
        />
      </div>
      <Table
        title="Managed nodes"
        columns={['Node', 'State', 'Flavor', 'Weight', 'CPU', 'Memory (MiB)']}
        rows={
          nodes?.map((n) => [
            workers.has(n.node_id) ? (
              <a className="worker" href={workerLink(n.node_id)}>
                {n.node_id}
              </a>
            ) : (
              n.node_id
            ),
            n.state,
            n.flavor,
            fmt(n.weight),
            fmt(n.total_cpu),
            fmt(n.total_memory_mb),
          ]) ?? []
        }
      />
      <Table
        title="Recent commands"
        columns={['Started', 'Command', 'Origin', 'Action', 'Result', 'Reason', 'Duration (s)']}
        rows={
          recent_commands?.map((x) => [
            clock(x.started_at),
            x.command_id,
            x.origin,
            x.action,
            x.result,
            x.reason,
            fmt(x.duration_seconds, 2),
          ]) ?? []
        }
      />
    </>
  )
}
type ZoneStats = {
  control_mode: string
  mode: string
  config: { rings: string[] }
  interval_s: number
  decisions: number
  observations: number
  skipped: number
  overruns: number
  pending_commands: number
  last_error?: string
  actuator: Record<string, number>
  costs: Record<string, number>
  timeline: { time_s: number; arrivals: number; reward: number; rejections: number; response_time_s: number }[]
  events: { time_s: number; decision_id: number; ring_id: string; action: string; count: number; outcome: string; succeeded?: number }[]
}

function ZoneController({ stats: s }: { stats: ZoneStats }) {
  const a = s.actuator
  return (
    <>
      {s.last_error && <div className="notice">{s.last_error}</div>}
      <div className="grid3">
        <Facts title="Control loop" items={{
          Mode: s.control_mode, Policy: s.mode, 'Ring order': s.config.rings.join(' → '),
          'Period (s)': s.interval_s, Observations: s.observations, Decisions: s.decisions,
          Skipped: s.skipped, 'Missed deadlines': s.overruns,
        }} />
        <Facts title="Scaling" items={{
          'Unknown outcomes (nodes)': a.scale_in_unknown + a.scale_out_unknown,
          'Pending commands': s.pending_commands, 'Hold decisions': a.hold_count,
          'Scale out · requested / completed / failed': [a.scale_out_requested, a.scale_out_completed, a.scale_out_failed].join(' / '),
          'Scale in · requested / completed / failed': [a.scale_in_requested, a.scale_in_completed, a.scale_in_failed].join(' / '),
        }} />
        <Facts title="Valid intervals · totals" items={{
          'Energy (kWh)': fmt(s.costs.total_energy_kwh, 6),
          'Allocation cost': fmt(s.costs.total_monetary_cost, 5),
          'Latency penalty (s)': fmt(s.costs.total_response_time_s, 3),
          Rejections: s.costs.total_rejections, Reward: fmt(s.costs.total_reward, 3),
        }} />
      </div>
      <Table title="Recent intervals" columns={['Elapsed (s)', 'Arrivals', 'Rejections', 'Latency penalty (s)', 'Reward']}
        rows={s.timeline.slice().reverse().map(t => [t.time_s, t.arrivals, t.rejections, fmt(t.response_time_s, 3), fmt(t.reward, 3)])} />
      <Table title="Command receipts" columns={['Elapsed (s)', 'Decision', 'Ring', 'Action', 'Requested', 'Outcome', 'Succeeded']}
        rows={s.events.slice().reverse().map(e => [e.time_s, e.decision_id, e.ring_id, e.action, e.count, e.outcome, e.succeeded])} />
    </>
  )
}

export function ServiceView({
  v,
  kind,
  id,
  minutes,
  paused,
}: {
  v: View
  kind: string
  id: string
  minutes: number
  paused: boolean
}) {
  const { data: d, message } = usePage<Service & { snapshot: LB | IC | {stats: ZoneStats} | null }>(
    kind + '/' + encodeURIComponent(id),
    v.revision,
    paused,
  )
  if (!d || d.instance_id !== v.instance_id) return <div className="card empty">{message}</div>
  const m = d.component
  const end = Date.parse(d.history.at(-1)?.at ?? v.zone.at)
  return (
    <>
      <section className="card identity">
        <Badge value={state(m)} />
        Received {m.last_success_at ? clock(m.last_success_at) : '—'}{' '}
        {d.revision !== v.revision && (
          <small>
            Service revision {d.revision} · zone revision {v.revision}
          </small>
        )}
      </section>
      {m.state !== 'online' && (
        <div className="notice">
          {m.error || 'No live sample.'} {d.snapshot && 'Showing the last valid snapshot.'}
        </div>
      )}
      {d.snapshot &&
        ('control_mode' in d.snapshot.stats ? (
          <ZoneController stats={d.snapshot.stats} />
        ) : 'routing_policy' in d.snapshot ? (
          <Balancer
            lb={d.snapshot}
            points={d.history.filter((p) => end - Date.parse(p.at) < minutes * 60000)}
            interval={v.interval_seconds}
          />
        ) : (
          <Controller ic={d.snapshot as IC} v={v} />
        ))}
    </>
  )
}
