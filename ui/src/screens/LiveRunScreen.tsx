// Live run.
//
// Picks the active run from /api/status (or route.params.runId), subscribes
// to /ws/runs/{run_id} via openRunSocket, and renders three live surfaces:
//
//   1. PipelineDag spine — active stage derived from the event stream.
//   2. Activity feed (left) — FeedCards mapped from events.
//   3. Streaming leads table (right) — accumulates from insert / tier_lead /
//      enrich_step_done / enrich_lead. The detailed per-field state UI from
//      the pre-redesign LeadsTable is intentionally NOT carried forward here;
//      that lives on the per-lead drill-down (LeadDetail). The live screen
//      stays focused on real-time progress.

import { useEffect, useMemo, useRef, useState } from 'react'
import { Pause, Play, ArrowRight } from 'lucide-react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Btn, FeedCard, LiveDot, MicroLabel, Spin, TierBadge } from '../design/primitives'
import { PipelineDag } from '../design/PipelineDag'
import { usePipelineSocket } from '../hooks/usePipelineSocket'
import { getStatus, pauseRun, resumeRun } from '../api'
import type { ActiveRun, PipelineEvent } from '../types'
import { activeStageFromEvents, aggregateLeads, eventToFeed, stageCounts } from '../utils/liveEvents'
import { elapsedSince, usd } from '../utils/format'
import type { ScreenProps } from './screen'

export function LiveRunScreen({ goto, route }: ScreenProps) {
  const routeRunId = Number(route.params?.runId)
  const [run, setRun] = useState<ActiveRun | null>(null)
  const [statusLoaded, setStatusLoaded] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [togglingPause, setTogglingPause] = useState(false)
  const { events, connect } = usePipelineSocket()
  const connectedRunRef = useRef<number | null>(null)

  // On mount: find an active run to subscribe to.
  useEffect(() => {
    let cancelled = false
    getStatus()
      .then((s) => {
        if (cancelled) return
        // Prefer the run id passed in via route, else the first active run.
        const picked = Number.isFinite(routeRunId)
          ? s.active_runs.find((r) => r.run_id === routeRunId) ?? null
          : s.active_runs[0] ?? null
        setRun(picked)
        setStatusLoaded(true)
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setError(e instanceof Error ? e.message : 'Failed to load active run')
        setStatusLoaded(true)
      })
    return () => { cancelled = true }
  }, [routeRunId])

  // When we have a run, subscribe to its WebSocket exactly once.
  useEffect(() => {
    if (run == null) return
    if (connectedRunRef.current === run.run_id) return
    connectedRunRef.current = run.run_id
    connect(run.run_id, () => { /* on done — UI will reflect via the 'done' event */ }, true)
  }, [run, connect])

  async function handleTogglePause() {
    if (!run) return
    setTogglingPause(true)
    try {
      const next = run.is_paused ? await resumeRun(run.run_id) : await pauseRun(run.run_id)
      const updated = next.active_runs.find((r) => r.run_id === run.run_id) ?? null
      setRun(updated)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to toggle pause')
    } finally {
      setTogglingPause(false)
    }
  }

  const activeStage = useMemo(() => activeStageFromEvents(events), [events])
  const counts = useMemo(() => stageCounts(events), [events])
  const liveLeads = useMemo(() => aggregateLeads(events), [events])
  const feedItems = useMemo(() => mapToFeed(events).slice(-200), [events])
  const totalCost = useMemo(() => liveLeads.reduce((s, l) => s + l.totalCost, 0), [liveLeads])

  // Empty state — no active run.
  if (statusLoaded && !run && !error) {
    return (
      <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
        <Header breadcrumb="Live runs" title="Live run" />
        <div
          style={{
            flex: 1,
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            flexDirection: 'column',
            gap: 12,
            padding: 40,
            color: theme.textMute,
            fontSize: 13,
          }}
        >
          <div style={{ fontSize: 22, fontWeight: 600, color: theme.text, letterSpacing: -0.4 }}>
            No active run
          </div>
          <div>Start a new run or replay a CSV to see it here live.</div>
          <Btn primary icon={<ArrowRight size={12} />} onClick={() => goto('new')}>New run</Btn>
        </div>
      </div>
    )
  }

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb="Live runs"
        title={run ? `Run #${run.run_id}` : 'Live run'}
        subtitle={
          run && (
            <LiveDot
              tone={run.is_paused ? 'amber' : 'green'}
              label={run.is_paused ? `Paused · ${elapsedSince(run.started_at)} elapsed` : `Running · ${elapsedSince(run.started_at)} elapsed`}
            />
          )
        }
        actions={
          run && (
            <Btn
              icon={togglingPause ? <Spin /> : run.is_paused ? <Play size={12} /> : <Pause size={12} />}
              onClick={handleTogglePause}
              disabled={togglingPause}
            >
              {togglingPause ? (run.is_paused ? 'Resuming…' : 'Pausing…') : run.is_paused ? 'Resume' : 'Pause'}
            </Btn>
          )
        }
      />

      {error && (
        <div role="alert" style={{ margin: '16px 24px 0', padding: 12, background: theme.redSoft, border: `1px solid ${theme.red}44`, borderRadius: 6, color: theme.red, fontSize: 12.5 }}>
          {error}
        </div>
      )}

      {/* DAG spine */}
      <div style={{ padding: '18px 24px', borderBottom: `1px solid ${theme.line}`, flexShrink: 0 }}>
        <PipelineDag active={activeStage < 0 ? -1 : Math.min(activeStage, 6)} counts={counts} />
      </div>

      {/* Activity + leads */}
      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '1fr 1.5fr', gridTemplateRows: 'minmax(0, 1fr)', minHeight: 0 }}>
        {/* Activity feed */}
        <div style={{ borderRight: `1px solid ${theme.line}`, display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <div
            style={{
              padding: '11px 18px',
              borderBottom: `1px solid ${theme.line}`,
              display: 'flex',
              justifyContent: 'space-between',
              alignItems: 'center',
              flexShrink: 0,
            }}
          >
            <span style={{ fontSize: 13, fontWeight: 600 }}>Activity</span>
            <span style={{ fontSize: 11.5, color: theme.textMute }}>{feedItems.length} events</span>
          </div>
          <div style={{ flex: 1, overflow: 'auto', padding: '6px 18px', minHeight: 0 }}>
            {feedItems.length === 0 ? (
              <div style={{ padding: 24, color: theme.textMute, fontSize: 12.5, textAlign: 'center' }}>
                Waiting for events…
              </div>
            ) : (
              feedItems.map((f, i) => <FeedCard key={i} ev={f} />)
            )}
          </div>
        </div>

        {/* Leads */}
        <div style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <div
            style={{
              padding: '11px 20px',
              borderBottom: `1px solid ${theme.line}`,
              display: 'flex',
              justifyContent: 'space-between',
              alignItems: 'center',
              flexShrink: 0,
            }}
          >
            <div style={{ display: 'flex', gap: 14, alignItems: 'baseline' }}>
              <span style={{ fontSize: 13, fontWeight: 600 }}>Leads</span>
              <span style={{ fontSize: 12, color: theme.textMute }}>
                {liveLeads.length} so far
              </span>
            </div>
            <span style={{ fontSize: 12, color: theme.amber, fontFamily: theme.fontMono }}>
              {usd(totalCost)} spent
            </span>
          </div>
          <div style={{ flex: 1, overflow: 'auto', minHeight: 0 }}>
            <LeadStream rows={liveLeads} onClick={(id) => goto('detail', { leadId: id })} />
          </div>
        </div>
      </div>
    </div>
  )
}

// ── Lead stream table ──────────────────────────────────────────────────

function LeadStream({ rows, onClick }: { rows: ReturnType<typeof aggregateLeads>; onClick: (id: number) => void }) {
  if (rows.length === 0) {
    return (
      <div style={{ padding: 24, color: theme.textMute, fontSize: 12.5, textAlign: 'center' }}>
        Leads will appear here as the pipeline ingests them.
      </div>
    )
  }
  return (
    <div>
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: '1.4fr 1fr 40px 1fr 80px',
          padding: '7px 20px',
          borderBottom: `1px solid ${theme.line}`,
          color: theme.textMute,
          fontSize: 10.5,
          textTransform: 'uppercase',
          letterSpacing: 0.5,
          fontWeight: 600,
          background: theme.bg,
          position: 'sticky',
          top: 0,
          zIndex: 1,
        }}
      >
        <span>Company</span>
        <span>City · Industry</span>
        <span>Tier</span>
        <span>Owner</span>
        <span>Cost</span>
      </div>
      {rows.map((row) => (
        <div
          key={row.id}
          className="ns-row"
          onClick={() => onClick(row.id)}
          data-leadid={row.id}
          style={{
            display: 'grid',
            gridTemplateColumns: '1.4fr 1fr 40px 1fr 80px',
            padding: '8px 20px',
            borderBottom: `1px solid ${theme.lineSoft}`,
            alignItems: 'center',
            fontSize: 12.5,
            cursor: 'pointer',
          }}
        >
          <span style={{ fontWeight: 500, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {row.company || '—'}
          </span>
          <span style={{ color: theme.textDim, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {row.city || '—'}{row.industry ? ` · ${row.industry}` : ''}
          </span>
          <span>
            {row.tier ? <TierBadge tier={row.tier as 'tier_1' | 'tier_2' | 'tier_3'} /> : <span style={{ color: theme.textMute }}>—</span>}
          </span>
          <span style={{ color: theme.textDim, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {row.ownerName || '—'}
          </span>
          <span style={{ fontFamily: theme.fontMono, color: theme.textDim, fontSize: 11.5 }}>
            {row.totalCost > 0 ? usd(row.totalCost, 3) : '—'}
          </span>
        </div>
      ))}
    </div>
  )
}

// ── Helper ────────────────────────────────────────────────────────────────

function mapToFeed(events: PipelineEvent[]) {
  const out: ReturnType<typeof eventToFeed>[] = []
  for (const e of events) {
    const f = eventToFeed(e)
    if (f) out.push(f)
  }
  return out.filter((f): f is NonNullable<typeof f> => f != null)
}

// `MicroLabel` is re-exported from primitives elsewhere; touch to avoid an
// unused-import warning while the layout settles.
void MicroLabel
