import { HubConnectionBuilder, HubConnectionState } from '@microsoft/signalr'
import {
  Activity, ArrowDown, ArrowLeft, ArrowRight, CircleCheck, CircleDot, Clock3, Cpu, Gauge,
  Layers3, List, LogOut, Radio, Server, TriangleAlert, X, Zap,
} from 'lucide-react'
import { useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import './style.css'

const states = ['Pending', 'Queued', 'Running', 'Completed', 'Failed', 'Retrying', 'Cancelled', 'DeadLettered'] as const
type JobState = typeof states[number]
type Job = {
  id: string; type: string; priority: string; state: JobState; attempts: number; maxAttempts: number
  createdAt: string; dueAt: string; startedAt: string | null; finishedAt: string | null
  error: string | null; cancelRequested: boolean
}
type JobPage = { items: Job[]; total: number; page: number; pageSize: number }
type Worker = { id: string; concurrency: number; active: number; seenAt: string; available: boolean }
type Point = { at: string; completed: number }
type Metrics = {
  states: Record<JobState, number>; queueDepth: number; jobsPerSecond: number; failureRate: number
  workerUtilization: number; throughput: Point[]
  lastFiveMinutes: { completed: number; averageLatencyMs: number; p95LatencyMs: number
    averageDurationMs: number; averageQueueWaitMs: number }
}
type Event = { id: number; at: string; state: JobState; attempt: number; message: string; durationMs: number | null }
type Detail = { job: Job; result: unknown; workerId: string | null }

const formatInt = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 })
const formatTime = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })
const formatMinute = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit' })
const displayDate = (value: string) => formatTime.format(new Date(value))
const percent = (value: number) => `${(value * 100).toFixed(0)}%`
const duration = (value: number) => value < 1000 ? `${Math.round(value)} ms` : `${(value / 1000).toFixed(1)} s`
const failureStates = ['Failed', 'Retrying', 'DeadLettered']

async function read<T>(path: string, token: string, signal?: AbortSignal, method = 'GET'): Promise<T> {
  const response = await fetch(path, { method, signal, headers: { Authorization: `Bearer ${token}` } })
  if (!response.ok) {
    if (response.status === 401) throw new Error('Your access token was rejected.')
    if (response.status === 403) throw new Error('This action requires an operator token.')
    const problem = await response.json().catch(() => null)
    throw new Error(problem?.detail ?? `Request failed (${response.status}).`)
  }
  return response.json() as Promise<T>
}

function Brand() {
  return <div className="brand"><div className="brand-icon"><Layers3 size={21} /></div><div>TaskForge<span>Job monitor</span></div></div>
}

function Badge({ state }: { state: JobState }) {
  return <span className={`badge ${state.toLowerCase()}`}><i />{state === 'DeadLettered' ? 'Dead lettered' : state}</span>
}

function Throughput({ points }: { points: Point[] }) {
  const top = Math.max(4, ...points.map(point => point.completed))
  return <div className="plot">
    <div className="plot-axis">{[top, Math.round(top / 2), 0].map((tick, index) => <span key={index}>{tick}</span>)}</div>
    <div className="plot-body">
      <div className="plot-bars" aria-label="Completed jobs by 30-second interval">
        {points.map(point => <div key={point.at}
          title={`${formatMinute.format(new Date(point.at))} · ${point.completed} completed`}
          aria-label={`${formatMinute.format(new Date(point.at))}: ${point.completed} completed`}>
          <span style={{ height: `${Math.max(1, point.completed / top * 100)}%` }} />
        </div>)}
      </div>
      <div className="plot-time">{[0, 2, 4, 6, 8, 10].map(index => <span key={index}>{points[index] ? formatMinute.format(new Date(points[index].at)) : '—'}</span>)}</div>
    </div>
  </div>
}

function JobDrawer({ id, token, tick, close, changed }: {
  id: string; token: string; tick: number; close: () => void; changed: () => void
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  const [detail, setDetail] = useState<Detail>()
  const [events, setEvents] = useState<Event[]>([])
  const [limit, setLimit] = useState(100)
  const [hasMore, setHasMore] = useState(false)
  const [error, setError] = useState('')
  const [actionError, setActionError] = useState('')
  const [busy, setBusy] = useState(false)

  useEffect(() => { dialog.current?.showModal() }, [])
  useEffect(() => {
    const controller = new AbortController()
    const base = `/api/jobs/${id}`
    void (async () => {
      const [job, first] = await Promise.all([
        read<Detail>(base, token, controller.signal),
        read<Event[]>(`${base}/logs`, token, controller.signal),
      ])
      const logs = [...first]
      let count = first.length
      while (logs.length < limit && count === 100) {
        const next = await read<Event[]>(`${base}/logs?after=${logs.at(-1)!.id}`, token, controller.signal)
        logs.push(...next)
        count = next.length
      }
      if (controller.signal.aborted) return
      setDetail(job)
      setEvents(logs)
      setHasMore(count === 100)
      setError('')
    })().catch(failure => { if (!controller.signal.aborted) setError(failure.message) })
    return () => controller.abort()
  }, [id, token, tick, limit])

  async function act(action: string) {
    setBusy(true)
    setActionError('')
    try {
      await read(`/api/jobs/${id}/${action}`, token, undefined, 'POST')
      changed()
    } catch (failure) {
      setActionError((failure as Error).message)
    } finally { setBusy(false) }
  }

  const job = detail?.job
  return <dialog className="drawer" ref={dialog} onCancel={event => { event.preventDefault(); close() }}
      aria-labelledby="detail-title">
    <div className="drawer-header"><h2 id="detail-title">Job details</h2><button className="icon-button" aria-label="Close details" onClick={close}><X size={20} /></button></div>
    {error && <p role="alert" className="error">{error}</p>}
    {job ? <>
      <p className="job-id">{job.id}</p>
      <div className="drawer-title"><h3>{job.type}</h3><Badge state={job.state} /></div>
      <dl className="details-grid">
        <div><dt>Attempts</dt><dd>{job.attempts}</dd></div>
        <div><dt>Priority</dt><dd>{job.priority}</dd></div>
        <div><dt>Last started</dt><dd>{job.startedAt ? displayDate(job.startedAt) : '—'}</dd></div>
        <div><dt>Finished</dt><dd>{job.finishedAt ? displayDate(job.finishedAt) : '—'}</dd></div>
      </dl>
      {job.error && <p className="error">{job.error}</p>}
      {actionError && <p className="error" role="alert">{actionError}</p>}
      {!job.cancelRequested && ['Pending', 'Queued', 'Retrying', 'Running'].includes(job.state) &&
        <button className="subtle-button" disabled={busy} onClick={() => void act('cancel')}>Cancel job</button>}
      {['Failed', 'DeadLettered'].includes(job.state) &&
        <button className="subtle-button" disabled={busy} onClick={() => void act('retry')}>Retry job</button>}
      {job.cancelRequested && job.state === 'Running' && <p className="muted">Cancellation requested</p>}
      <h3>Job logs</h3>
      <ol className="event-list">{events.map(event => <li key={event.id}>
        <div><strong>{event.message}</strong><time dateTime={event.at}>{displayDate(event.at)}</time></div>
        <small>{event.attempt ? `Attempt ${event.attempt} · ` : ''}{event.state}{event.durationMs === null ? '' : ` · ${duration(event.durationMs)}`}</small>
      </li>)}</ol>
      {hasMore && <button className="subtle-button" onClick={() => setLimit(value => value + 100)}>Load more logs</button>}
      {detail?.result != null && <><h3>Result</h3><pre>{JSON.stringify(detail.result, null, 2)}</pre></>}
    </> : !error && <p className="muted">Loading job…</p>}
  </dialog>
}

function Dashboard({ token, signOut }: { token: string; signOut: () => void }) {
  const [view, setView] = useState<'overview' | 'jobs' | 'workers'>('overview')
  const [metrics, setMetrics] = useState<Metrics>()
  const [jobs, setJobs] = useState<JobPage>()
  const [workers, setWorkers] = useState<Worker[]>([])
  const [state, setState] = useState('')
  const [page, setPage] = useState(1)
  const [tick, setTick] = useState(0)
  const [live, setLive] = useState(false)
  const [error, setError] = useState('')
  const [selected, setSelected] = useState<string>()
  const refresh = () => setTick(value => value + 1)
  const list = useRef<HTMLElement>(null)

  useEffect(() => {
    const connection = new HubConnectionBuilder()
      .withUrl('/hubs/monitor', { accessTokenFactory: () => token })
      .withAutomaticReconnect().build()
    let stopped = false
    const pulse = () => setTick(value => value + 1)
    connection.on('refresh', pulse)
    connection.onreconnecting(() => setLive(false))
    connection.onreconnected(() => { setLive(true); pulse() })
    connection.onclose(() => { if (!stopped) setLive(false) })
    async function connect() {
      if (stopped || connection.state !== HubConnectionState.Disconnected) return
      try {
        await connection.start()
        if (!stopped) { setLive(true); pulse() }
      } catch { if (!stopped) setLive(false) }
    }
    void connect()
    const timer = window.setInterval(() => {
      if (connection.state !== HubConnectionState.Connected) { pulse(); void connect() }
    }, 5000)
    return () => { stopped = true; window.clearInterval(timer); void connection.stop() }
  }, [token])

  useEffect(() => {
    const controller = new AbortController()
    const query = new URLSearchParams({ page: String(page), pageSize: '12' })
    if (state) query.set('state', state)
    const signal = controller.signal
    void Promise.all([
      read<Metrics>('/api/metrics', token, signal),
      read<JobPage>(`/api/jobs?${query}`, token, signal),
      read<Worker[]>('/api/workers', token, signal),
    ]).then(([snapshot, rows, agents]) => {
      if (signal.aborted) return
      setMetrics(snapshot)
      setJobs(rows)
      setWorkers(agents)
      setError('')
    }).catch(failure => { if (!signal.aborted) setError(failure.message) })
    return () => controller.abort()
  }, [token, tick, page, state])

  const ready = workers.filter(worker => worker.available)
  const counts = metrics?.states
  const cards = [
    { label: 'Queue depth', value: metrics?.queueDepth, note: counts ? `${counts.Pending} pending · ${counts.Retrying} retrying` : '', icon: Layers3, color: 'green' },
    { label: 'Running jobs', value: counts?.Running, note: metrics ? `${percent(metrics.workerUtilization)} worker utilization` : '', icon: Activity, color: 'blue' },
    { label: 'Completed', value: counts?.Completed, note: metrics ? `${metrics.lastFiveMinutes.completed} in the last 5 min` : '', icon: CircleCheck, color: 'green' },
    { label: 'Failed jobs', value: counts && failureStates.filter(value => value !== 'Retrying').reduce((total, value) => total + counts[value as JobState], 0),
      note: metrics ? `${percent(metrics.failureRate)} failure rate · last 5 min` : '', icon: TriangleAlert, color: 'amber' },
  ]

  function filter(value: string) { setState(value); setPage(1) }
  function changeView(value: typeof view) {
    setView(value)
    if (value === 'jobs') filter('')
    window.scrollTo(0, 0)
  }

  return <div className="shell">
    <aside className="sidebar">
      <Brand />
      <nav aria-label="Monitor">
        <button className={view === 'overview' ? 'current' : ''} onClick={() => changeView('overview')}><Gauge size={18} /> Overview</button>
        <button className={view === 'jobs' ? 'current' : ''} onClick={() => changeView('jobs')}><List size={18} /> Jobs</button>
        <button className={view === 'workers' ? 'current' : ''} onClick={() => changeView('workers')}><Server size={18} /> Workers</button>
      </nav>
      <button className="signout" onClick={signOut}><LogOut size={17} /> Sign out</button>
    </aside>
    <main>
      <header className="top"><div className="breadcrumb"><span>Monitor</span><span>/</span>{view[0].toUpperCase() + view.slice(1)}</div>
        <div className={`live ${live ? 'connected' : ''}`}><Radio size={15} />{live ? 'Live updates' : 'Polling'}</div></header>
      <div className="content">
        <div className="page-heading"><div><h1>{view === 'overview' ? 'System overview' : view === 'jobs' ? 'Jobs' : 'Workers'}</h1>
          <p>{view === 'overview' ? 'Queue health, job activity, and worker capacity.' :
            view === 'jobs' ? 'Inspect job status, attempts, and execution logs.' : 'Inspect heartbeats and current execution slots.'}</p></div></div>
        {error && <p role="alert" className="error">{error}</p>}
        {view === 'overview' && <>
          <div className="cards">{cards.map(card => <article className="panel metric-card" key={card.label}>
            <div className="metric-title"><span className={`metric-icon ${card.color}`}><card.icon size={18} /></span>{card.label}</div>
            <strong>{card.value === undefined ? '—' : formatInt.format(card.value)}</strong>
            <small>{card.note || 'Awaiting metrics'}</small>
          </article>)}</div>
          <div className="monitor-grid">
            <section className="panel chart">
              <div className="panel-heading"><div><h2>Completion throughput</h2><p>Completed jobs per 30-second interval</p></div><span className="window-label"><Clock3 size={14} /> Last 5 min</span></div>
              <div className="chart-number">{metrics?.jobsPerSecond.toFixed(2) ?? '—'} <span>jobs / sec</span></div>
              <Throughput points={metrics?.throughput ?? []} />
            </section>
            <section className="panel fleet">
              <div className="panel-heading"><div><h2>Worker capacity</h2><p>Active slots across available workers</p></div><Server className="muted" size={19} /></div>
              <div className="capacity"><strong>{ready.length}</strong><span>{ready.length === 1 ? 'worker online' : 'workers online'}</span></div>
              <div className="capacity-track"><span style={{ width: percent(metrics?.workerUtilization ?? 0) }} /></div>
              <div className="capacity-label"><span>{ready.reduce((total, worker) => total + worker.active, 0)} active slots</span>
                <span>{ready.reduce((total, worker) => total + worker.concurrency, 0)} total slots</span></div>
              <dl className="latency">
                <div><dt><Zap size={14} /> Average execution</dt><dd>{metrics ? duration(metrics.lastFiveMinutes.averageDurationMs) : '—'}</dd></div>
                <div><dt><Clock3 size={14} /> p95 job latency</dt><dd>{metrics ? duration(metrics.lastFiveMinutes.p95LatencyMs) : '—'}</dd></div>
                <div><dt><Layers3 size={14} /> Average queue wait</dt><dd>{metrics ? duration(metrics.lastFiveMinutes.averageQueueWaitMs) : '—'}</dd></div>
              </dl>
            </section>
          </div>
        </>}
        {view === 'workers' ? <section className="panel">
          <div className="panel-heading table-title"><h2>Worker registry</h2><span className="window-label">{ready.length} available</span></div>
          <div className="table-scroll"><table><thead><tr><th>Worker ID</th><th>Status</th><th>Active slots</th><th>Last heartbeat</th></tr></thead>
          <tbody>{workers.map(worker => <tr key={worker.id}><td className="mono">{worker.id}</td><td>
            <span className={`badge ${worker.available ? 'completed' : 'cancelled'}`}><i />{worker.available ? 'Available' : 'Offline'}</span>
          </td><td>{worker.active} / {worker.concurrency}</td><td>{displayDate(worker.seenAt)}</td></tr>)}</tbody></table></div>
          {!workers.length && <div className="empty"><Cpu size={22} /><p>No worker heartbeats received.</p></div>}
        </section> : <section className="panel" ref={list}>
          <div className="panel-heading table-title"><div><h2>{view === 'overview' ? 'Recent jobs' : 'Job history'}</h2>
            <p>{jobs ? `${formatInt.format(jobs.total)} ${jobs.total === 1 ? 'job' : 'jobs'}` : 'Loading jobs…'}</p></div>
            <select aria-label="Filter by job state" value={state} onChange={event => filter(event.target.value)}>
              <option value="">All states</option>{states.map(value => <option key={value} value={value}>{value}</option>)}
            </select></div>
          <div className="table-scroll"><table><thead><tr><th>Job type</th><th>Status</th><th>Priority</th><th>Attempts</th><th>Execution</th>
            <th><span className="heading-icon">Submitted <ArrowDown size={13} /></span></th><th aria-label="Details" /></tr></thead>
          <tbody>{jobs?.items.map(job => <tr key={job.id}>
            <td><button className="job-link" onClick={() => setSelected(job.id)}>{job.type}<small>{job.id.slice(0, 8)}</small></button></td>
            <td><Badge state={job.state} /></td><td>{job.priority}</td><td>{job.attempts}</td>
            <td>{job.startedAt && job.finishedAt && job.state !== 'Cancelled' ? duration(Date.parse(job.finishedAt) - Date.parse(job.startedAt)) : '—'}</td>
            <td>{displayDate(job.createdAt)}</td><td><button className="icon-button" aria-label={`Open job ${job.id.slice(0, 8)}`} onClick={() => setSelected(job.id)}><ArrowRight size={17} /></button></td>
          </tr>)}</tbody></table></div>
          {jobs && !jobs.items.length && <div className="empty"><CircleDot size={22} /><p>{state ? 'No jobs match this state.' : 'Jobs will appear here after submission.'}</p></div>}
          {jobs && (page > 1 || page * jobs.pageSize < jobs.total) &&
            <div className="pagination"><button className="icon-button" aria-label="Previous page" disabled={page === 1} onClick={() => setPage(page - 1)}><ArrowLeft size={17} /></button>
              <span>Page {page}</span><button className="icon-button" aria-label="Next page" disabled={page * jobs.pageSize >= jobs.total} onClick={() => setPage(page + 1)}><ArrowRight size={17} /></button></div>}
        </section>}
      </div>
    </main>
    {selected && <JobDrawer key={selected} id={selected} token={token} tick={tick} close={() => setSelected(undefined)} changed={refresh} />}
  </div>
}

function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem('taskforge-token') ?? '')
  const [input, setInput] = useState('')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)

  if (token) return <Dashboard token={token} signOut={() => { sessionStorage.removeItem('taskforge-token'); setToken('') }} />

  return <main className="login"><section className="panel auth-panel">
    <Brand /><h1>Access the monitor</h1><p>Use your TaskForge reader or operator token.</p>
    <form onSubmit={async event => {
      event.preventDefault()
      setLoading(true)
      setError('')
      try {
        const candidate = input.trim()
        await read('/api/workers', candidate)
        sessionStorage.setItem('taskforge-token', candidate)
        setToken(candidate)
        setInput('')
      } catch (failure) { setError((failure as Error).message) }
      finally { setLoading(false) }
    }}>
      <label htmlFor="token">Access token</label>
      <input id="token" type="password" required autoComplete="off" value={input} onChange={event => setInput(event.target.value)} />
      {error && <p role="alert" className="error">{error}</p>}
      <button type="submit" disabled={loading}>{loading ? 'Connecting…' : 'Connect'} <ArrowRight size={17} /></button>
    </form>
  </section></main>
}

createRoot(document.getElementById('root')!).render(<App />)
