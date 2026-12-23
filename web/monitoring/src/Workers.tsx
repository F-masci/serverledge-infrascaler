import { useEffect, useMemo, useState } from 'react'
import {
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  ChevronLeft,
  ChevronRight,
  Search,
  Server,
} from 'lucide-react'
import {
  flexRender,
  getCoreRowModel,
  getPaginationRowModel,
  getSortedRowModel,
  useReactTable,
  type ColumnDef,
} from '@tanstack/react-table'
import { clock, fmt, pct, ratio, state, type Member } from './data'
export const workerLink = (id: string) => '#/workers/' + encodeURIComponent(id)
export function Badge({ value }: { value: string }) {
  return (
    <span className={'badge ' + value}>
      <i />
      {value}
    </span>
  )
}
function Meter({ v }: { v: number | null }) {
  return (
    <div className="meter">
      <div>
        <i
          style={{
            width: Math.max(0, Math.min(100, v ?? 0)) + '%',
            background: v != null && v >= 90 ? '#d88239' : undefined,
          }}
        />
      </div>
      {pct(v)}
    </div>
  )
}
const columns: ColumnDef<Member>[] = [
  {
    header: 'Worker',
    accessorKey: 'id',
    cell: ({ row: { original: m } }) => (
      <a href={workerLink(m.id)} className="worker" title={m.id}>
        <Server size={15} />
        <span>{m.id}</span>
      </a>
    ),
  },
  { header: 'Status', accessorFn: state, cell: ({ row }) => <Badge value={state(row.original)} /> },
  { header: 'Ring', accessorKey: 'ring' },
  { header: 'Arch', accessorKey: 'architecture' },
  {
    header: 'CPU alloc.',
    accessorFn: (m) => (m.state === 'online' ? ratio(m.cpu_allocated, m.cpu_total) : null),
    cell: (i) => <Meter v={i.getValue<number | null>()} />,
  },
  {
    header: 'Memory',
    accessorFn: (m) => (m.state === 'online' ? ratio(m.memory_allocated_mb, m.memory_total_mb) : null),
    cell: (i) => <Meter v={i.getValue<number | null>()} />,
  },
  {
    header: 'In flight',
    accessorFn: (m) => (m.state === 'online' ? m.in_flight : null),
    cell: (i) => fmt(i.getValue<number>()),
  },
  {
    header: 'Exec/s',
    accessorFn: (m) => (m.state === 'online' ? (m.rates?.executions ?? null) : null),
    cell: (i) => fmt(i.getValue<number>()),
  },
  {
    header: 'Queue',
    accessorFn: (m) => (m.state === 'online' ? m.queue : null),
    cell: (i) => fmt(i.getValue<number>()),
  },
  {
    header: 'Received',
    accessorKey: 'last_success_at',
    cell: (i) => (i.getValue() ? clock(i.getValue<string>()) : '—'),
  },
]
export function Workers({ workers }: { workers: Member[] }) {
  const [q, setQ] = useState(''),
    [status, setStatus] = useState(''),
    [ring, setRing] = useState('')
  const data = useMemo(
    () =>
      workers.filter(
        (m) =>
          (!status || state(m) === status) &&
          (!ring || m.ring === ring) &&
          [m.id, m.ring, m.architecture, m.flavor].join(' ').toLowerCase().includes(q.toLowerCase()),
      ),
    [workers, q, status, ring],
  )
  const table = useReactTable({
    data,
    columns,
    getRowId: (m) => m.id,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    getPaginationRowModel: getPaginationRowModel(),
    autoResetPageIndex: false,
    initialState: {
      pagination: { pageIndex: 0, pageSize: 15 },
    },
  })
  useEffect(() => table.setPageIndex(0), [q, status, ring])
  const count = table.getPageCount(),
    idx = table.getState().pagination.pageIndex
  useEffect(() => {
    if (idx >= count && idx > 0) table.setPageIndex(Math.max(0, count - 1))
  }, [idx, count])
  return (
    <section className="card fleet">
      <div className="toolbar">
        <h2>
          Worker pool <b>{data.length}</b>
        </h2>
        <label className="search">
          <Search size={15} />
          <input
            aria-label="Search workers"
            placeholder="Search workers…"
            value={q}
            onChange={(e) => setQ(e.target.value)}
          />
        </label>
        <select aria-label="Ring" value={ring} onChange={(e) => setRing(e.target.value)}>
          <option value="">All rings</option>
          {[...new Set([...workers.map((m) => m.ring), ring])]
            .filter(Boolean)
            .sort()
            .map((r) => (
              <option key={r}>{r}</option>
            ))}
        </select>
        <select aria-label="Status" value={status} onChange={(e) => setStatus(e.target.value)}>
          <option value="">All statuses</option>
          {['online', 'draining', 'discovered', 'stale', 'unreachable', 'unsupported'].map((s) => (
            <option key={s}>{s}</option>
          ))}
        </select>
      </div>
      <div className="scroll">
        <table>
          <thead>
            {table.getHeaderGroups().map((g) => (
              <tr key={g.id}>
                {g.headers.map((h) => {
                  const Icon =
                    h.column.getIsSorted() === 'asc'
                      ? ArrowUp
                      : h.column.getIsSorted() === 'desc'
                        ? ArrowDown
                        : ArrowUpDown
                  return (
                    <th key={h.id}>
                      <button onClick={h.column.getToggleSortingHandler()}>
                        {String(h.column.columnDef.header)}
                        <Icon size={12} />
                      </button>
                    </th>
                  )
                })}
                <th />
              </tr>
            ))}
          </thead>
          <tbody>
            {table.getRowModel().rows.map((r) => (
              <tr
                className="selectable"
                key={r.original.id}
                onClick={() => (location.hash = workerLink(r.original.id))}
              >
                {r.getVisibleCells().map((c) => (
                  <td key={c.id}>{flexRender(c.column.columnDef.cell, c.getContext())}</td>
                ))}
                <td>
                  <ChevronRight size={15} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!data.length && (
        <div className="empty">
          <Server size={23} />
          <strong>{workers.length ? 'No matching workers' : 'No workers discovered'}</strong>
          {workers.length
            ? 'Try a different search or filter.'
            : 'Registered workers will appear here automatically.'}
        </div>
      )}
      {count > 1 && (
        <footer>
          {count > 1 && (
            <div className="pager">
              <button
                aria-label="Previous page"
                disabled={!table.getCanPreviousPage()}
                onClick={() => table.previousPage()}
              >
                <ChevronLeft size={16} />
              </button>
              {idx + 1} / {count}
              <button
                aria-label="Next page"
                disabled={!table.getCanNextPage()}
                onClick={() => table.nextPage()}
              >
                <ChevronRight size={16} />
              </button>
            </div>
          )}
        </footer>
      )}
    </section>
  )
}
