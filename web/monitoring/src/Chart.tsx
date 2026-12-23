import { useEffect, useRef } from 'react'
import { init, use, connect } from 'echarts/core'
import { LineChart } from 'echarts/charts'
import { GridComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import { fmt, ratio, type Point, type Coverage, type Rates } from './data'
use([LineChart, GridComponent, TooltipComponent, CanvasRenderer])
const teal = '#008679',
  blue = '#5377df',
  orange = '#c05c22',
  purple = '#7c4dff'
type Sample = Pick<Point, 'at'> &
  Partial<Omit<Point, 'rates' | 'coverage'>> & {
    rates?: Partial<Rates> | null
    coverage?: Pick<Coverage, 'workers' | 'reporting_rates'> & Partial<Coverage>
  }
type Series = [string, string, (p: Sample) => number | null | undefined]
const plots: Record<string, Series[]> = {
  'Function throughput': [['Local completions', teal, (p) => p.rates?.executions]],
  'Incoming traffic': [['Received', teal, (p) => p.ingress]],
  'Proxy outcomes': [
    ['Local rejections', blue, (p) => p.local_rejections],
    ['Upstream 429', orange, (p) => p.upstream_rejections],
    ['Proxy errors', purple, (p) => p.lb_errors],
  ],
  Throughput: [
    ['Local completions', teal, (p) => p.rates?.executions],
    ['Offloads', orange, (p) => p.rates?.offloads],
    ['LB ingress', blue, (p) => p.ingress],
  ],
  'Failures and rejections': [
    ['Local failures', orange, (p) => p.rates?.errors],
    ['Worker drops', teal, (p) => p.rates?.drops],
    ['LB local rejections', blue, (p) => p.local_rejections],
    ['LB upstream 429', '#bd4279', (p) => p.upstream_rejections],
    ['LB proxy errors', purple, (p) => p.lb_errors],
  ],
  CPU: [
    ['Allocated', teal, (p) => ratio(p.cpu_allocated ?? 0, p.cpu_total ?? 0)],
    ['Host CPU', blue, (p) => (p.cpu_usage == null ? null : p.cpu_usage * 100)],
  ],
  Memory: [
    ['Busy (alloc.)', teal, (p) => ratio(p.memory_busy_mb ?? 0, p.memory_total_mb ?? 0)],
    ['Warm (stacked)', orange, (p) => ratio(p.memory_warm_mb ?? 0, p.memory_total_mb ?? 0)],
    ['Host RAM', blue, (p) => ratio(p.host_used_bytes ?? 0, p.host_total_bytes ?? 0)],
  ],
}
export function Chart({
  points,
  kind,
  interval,
}: {
  points: Sample[]
  kind: string
  interval: number
}) {
  const ref = useRef<HTMLDivElement>(null)
  const chart = useRef<ReturnType<typeof init> | null>(null)
  const resources = kind === 'Memory' || kind === 'CPU'
  const unit = resources ? '%' : ' /s'
  const lb = points.some((p) => p.coverage?.balancers)
  const series = plots[kind].filter(([name, , read]) =>
    name.startsWith('Host') ? points.some((p) => read(p) != null) : lb || !name.startsWith('LB'),
  )
  const has = series.some(([, , read]) => points.some((p) => read(p) != null))
  // An older balancer may report ingress without rejection or proxy counters.
  function reportingLB(c: Partial<Coverage>) {
    return (kind === 'Failures and rejections' ? c.outcomes_reporting : c.ingress_reporting) ?? 0
  }
  function partial(p: Sample) {
    const c = p.coverage
    if (!c) return false
    if (!resources)
      return c.reporting_rates < c.workers || reportingLB(c) < (c.balancers ?? 0)
    const hostReporting = kind === 'Memory' ? (c.memory_reporting ?? 0) : (c.measured ?? 0)
    return (c.online ?? 0) < c.workers || (hostReporting > 0 && hostReporting < (c.online ?? 0))
  }
  const latest = points.at(-1)
  const hostMissing =
    resources && latest && (kind === 'Memory' ? !latest.host_total_bytes : latest.cpu_usage == null)
  useEffect(() => {
    const c = (chart.current = init(ref.current!))
    c.group = 'live'
    connect('live')
    const observer = new ResizeObserver(() => c.resize())
    observer.observe(ref.current!)
    return () => {
      observer.disconnect()
      c.dispose()
    }
  }, [])
  useEffect(() => {
    const times = points.map((p) => Date.parse(p.at))
    chart.current?.setOption(
      {
        animation: false,
        textStyle: { fontFamily: 'Inter Variable, sans-serif' },
        grid: { top: 15, bottom: 29, left: 48, right: 24 },
        tooltip: {
          trigger: 'axis',
          confine: true,
          renderMode: 'richText',
          formatter: (
            rows: { dataIndex: number; seriesName: string; value: [number, number | null] }[],
          ) => {
            if (!rows.length) return ''
            const [time] = rows[0].value
            const c = points[times.indexOf(time)]?.coverage
            const lines = [
              new Date(time).toLocaleString('en-GB'),
              ...rows.map(
                (r) => r.seriesName + '  ' + (r.value[1] == null ? '—' : fmt(r.value[1], 3) + unit),
              ),
            ]
            if (kind === 'Memory') {
              const busy = rows.find((r) => r.seriesName === 'Busy (alloc.)')?.value[1]
              const warm = rows.find((r) => r.seriesName === 'Warm (stacked)')?.value[1]
              if (busy != null && warm != null) {
                lines.push('Allocated total  ' + fmt(busy + warm, 3) + unit)
              }
            }
            if (c) {
              lines.push(
                resources
                  ? 'Online ' +
                      c.online +
                      '/' +
                      c.workers +
                      ' · Host ' +
                      (kind === 'CPU' ? c.measured : (c.memory_reporting ?? 0)) +
                      '/' +
                      c.workers
                  : 'Workers ' +
                      c.reporting_rates +
                      '/' +
                      c.workers +
                      (c.balancers ? ' · LB ' + reportingLB(c) + '/' + c.balancers : ''),
              )
            }
            return lines.join('\n')
          },
        },
        xAxis: {
          type: 'time',
          splitNumber: 4,
          axisLabel: { hideOverlap: true },
          axisLine: { show: false },
        },
        yAxis: {
          type: 'value',
          min: 0,
          splitNumber: 4,
          axisLabel: { formatter: resources ? '{value}%' : '{value}' },
          splitLine: { lineStyle: { color: '#edf1f4' } },
        },
        series: series.map(([name, color, read]) => {
          const stack = kind === 'Memory' && name !== 'Host RAM'
          const data = []
          for (let i = 0; i < points.length; i++) {
            if (i && times[i] - times[i - 1] > interval * 1500)
              data.push([times[i - 1] + interval * 1000, null])
            data.push([times[i], read(points[i]) ?? null])
          }
          return {
            name,
            type: 'line',
            data,
            color,
            smooth: false,
            step: resources ? 'end' : false,
            connectNulls: false,
            showSymbol: true,
            symbol: 'circle',
            symbolSize: points.length < 20 ? 5 : 2,
            stack: stack ? 'allocated' : undefined,
            areaStyle: stack ? { opacity: 0.22 } : undefined,
            lineStyle: { width: 2 },
          }
        }),
      },
      true,
    )
  }, [points, kind, interval])
  return (
    <section className="card plot">
      <div className="heading">
        <h2>{kind}</h2>
        <small>
          {latest && partial(latest) ? 'Partial coverage · ' : ''}
          {hostMissing ? 'Host unavailable · ' : ''}
          {unit}
        </small>
      </div>
      <div className="legend">
        {series.map(([n, c]) => (
          <span key={n}>
            <i style={{ background: c }} />
            {n}
          </span>
        ))}
      </div>
      <div className="relative">
        <div className="canvas" ref={ref} />
        {!has && <div className="chart-empty">Waiting for samples</div>}
      </div>
    </section>
  )
}
