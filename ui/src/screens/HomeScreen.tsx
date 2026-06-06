// Overview / Home screen.
//
// Reads from three endpoints on mount:
//   GET /api/stats   — total leads + by-industry/by-ownership breakdowns
//   GET /api/runs    — recent run list (DESC by started_at)
//   GET /api/status  — current user's in-flight runs
//
// Per the redesign, the four KPI cards are mapped to the data that actually
// exists today. Prototype labels like "Cost / qualified" require aggregates
// that aren't yet in the backend — those land in follow-up work alongside
// the API-usage screen. The four chosen here are all honest, all-time totals:
//
//   1. Total leads — /api/stats.total_leads
//   2. Runs        — len(/api/runs)
//   3. Inserted    — sum of run.inserted across all runs on file
//   4. Spend       — sum of run.cost across all runs on file (USD)
//
// All-time matches the scope of Total leads. When run volume crosses the
// HOME_RUNS_LIMIT below we'll need a server-side aggregate endpoint instead
// of paging through everything.

import { useEffect, useMemo, useState } from 'react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Btn, MicroLabel, MiniFact, LiveDot, FeedCard, type FeedEvent } from '../design/primitives'
import { getRuns, getStats, getStatus } from '../api'
import type { RunRecord, Stats, StatusResponse, ActiveRun } from '../types'
import { elapsedSince, shortDate, usd } from '../utils/format'
import type { ScreenProps } from './screen'

// Big enough to cover all current users' historical runs. Move to a
// server-side aggregate when this stops being true.
const HOME_RUNS_LIMIT = 1000

export function HomeScreen({ goto }: ScreenProps) {
  const [stats, setStats] = useState<Stats | null>(null)
  const [runs, setRuns] = useState<RunRecord[]>([])
  const [status, setStatus] = useState<StatusResponse>({ active_runs: [], next_run_at: null })
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    Promise.all([getStats(), getRuns(HOME_RUNS_LIMIT), getStatus()])
      .then(([s, r, st]) => {
        if (cancelled) return
        setStats(s)
        setRuns(r)
        setStatus(st)
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setError(e instanceof Error ? e.message : 'Failed to load overview')
      })
    return () => { cancelled = true }
  }, [])

  const insertedTotal = useMemo(
    () => runs.reduce((sum, r) => sum + (r.inserted ?? 0), 0),
    [runs],
  )
  const spendTotal = useMemo(
    () => runs.reduce((sum, r) => sum + (r.cost ?? 0), 0),
    [runs],
  )

  const activeRun = status.active_runs[0]
  const activeRunRow = activeRun ? runs.find(r => r.id === activeRun.run_id) : undefined

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb="Acquisitions · Sourcing"
        title="Overview"
        actions={<>
          <Btn onClick={() => goto('new', { newTab: 'csv' })}>Upload CSV</Btn>
          <Btn primary onClick={() => goto('new')}>New run</Btn>
        </>}
      />

      {error && <ErrorBanner message={error} />}

      <div
        style={{
          flex: 1,
          padding: 24,
          overflow: 'auto',
          display: 'flex',
          flexDirection: 'column',
          gap: 20,
        }}
      >
        {/* KPI strip — all-time totals. */}
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 12 }}>
          <KpiCard label="Total leads" value={stats ? stats.total_leads.toLocaleString() : '—'} />
          <KpiCard label="Runs"        value={String(runs.length)} />
          <KpiCard label="Inserted"    value={insertedTotal.toLocaleString()} />
          <KpiCard label="Spend"       value={usd(spendTotal)} accent />
        </div>

        {/* Active run + activity */}
        <div
          style={{
            display: 'grid',
            gridTemplateColumns: '1.4fr 1fr',
            gap: 16,
            flex: 1,
            minHeight: 0,
          }}
        >
          <ActiveRunCard
            active={activeRun}
            row={activeRunRow}
            nextRunAt={status.next_run_at}
            onView={() => goto('live')}
            onNewRun={() => goto('new')}
          />
          <ActivityCard runs={runs.slice(0, 8)} onSeeAll={() => goto('history')} />
        </div>
      </div>
    </div>
  )
}

// ── KPI card ─────────────────────────────────────────────────────────────

function KpiCard({ label, value, accent }: { label: string; value: string; accent?: boolean }) {
  return (
    <div
      style={{
        background: theme.panel,
        border: `1px solid ${theme.line}`,
        borderRadius: 10,
        padding: 16,
      }}
    >
      <div style={{ fontSize: 11.5, color: theme.textMute }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginTop: 4 }}>
        <span
          style={{
            fontSize: 24,
            fontWeight: 600,
            letterSpacing: -0.6,
            color: accent ? theme.amber : theme.text,
          }}
        >
          {value}
        </span>
      </div>
    </div>
  )
}

// ── Active run card ──────────────────────────────────────────────────────

type ActiveRunCardProps = {
  active?: ActiveRun
  row?: RunRecord
  nextRunAt: string | null
  onView: () => void
  onNewRun: () => void
}

function ActiveRunCard({ active, row, nextRunAt, onView, onNewRun }: ActiveRunCardProps) {
  if (!active) {
    return (
      <div
        style={{
          background: theme.panel,
          border: `1px solid ${theme.line}`,
          borderRadius: 10,
          padding: 18,
          display: 'flex',
          flexDirection: 'column',
          minHeight: 0,
        }}
      >
        <MicroLabel>Active run</MicroLabel>
        <div
          style={{
            flex: 1,
            display: 'flex',
            flexDirection: 'column',
            alignItems: 'center',
            justifyContent: 'center',
            gap: 10,
            padding: 24,
            color: theme.textMute,
            fontSize: 13,
          }}
        >
          <div style={{ fontSize: 18, fontWeight: 500, color: theme.text }}>Nothing running</div>
          <div>Kick off a new run to populate this card.</div>
          <Btn primary onClick={onNewRun}>Start a run</Btn>
        </div>
        {nextRunAt && (
          <div
            style={{
              paddingTop: 12,
              borderTop: `1px solid ${theme.line}`,
              display: 'flex',
              alignItems: 'center',
              gap: 10,
              color: theme.textDim,
              fontSize: 12,
            }}
          >
            <span style={{ color: theme.textMute }}>Next scheduled</span>
            <span style={{ color: theme.text }}>{nextRunAt}</span>
          </div>
        )}
      </div>
    )
  }

  const elapsed = elapsedSince(active.started_at)
  return (
    <div
      style={{
        background: theme.panel,
        border: `1px solid ${theme.line}`,
        borderRadius: 10,
        padding: 18,
        display: 'flex',
        flexDirection: 'column',
        minHeight: 0,
      }}
    >
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline' }}>
        <div>
          <MicroLabel>Active run</MicroLabel>
          <div
            style={{
              fontSize: 16,
              fontWeight: 600,
              marginTop: 4,
              display: 'flex',
              alignItems: 'center',
              gap: 8,
            }}
          >
            Run #{active.run_id} · {elapsed} elapsed
            <LiveDot tone={active.is_paused ? 'amber' : 'green'} label={active.is_paused ? 'Paused' : 'Running'} />
          </div>
        </div>
        <Btn onClick={onView}>View run →</Btn>
      </div>
      <div style={{ marginTop: 14, display: 'grid', gridTemplateColumns: 'repeat(3, 1fr)', gap: 12 }}>
        <MiniFact label="Started"  value={shortDate(active.started_at, true)} />
        <MiniFact label="Inserted" value={row ? String(row.inserted ?? 0) : '—'} accent />
        <MiniFact label="Cost"     value={usd(row?.cost ?? null)} />
      </div>
    </div>
  )
}

// ── Activity card ────────────────────────────────────────────────────────

function ActivityCard({ runs, onSeeAll }: { runs: RunRecord[]; onSeeAll: () => void }) {
  return (
    <div
      style={{
        background: theme.panel,
        border: `1px solid ${theme.line}`,
        borderRadius: 10,
        display: 'flex',
        flexDirection: 'column',
        minHeight: 0,
      }}
    >
      <div
        style={{
          padding: '12px 16px',
          borderBottom: `1px solid ${theme.line}`,
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
        }}
      >
        <span style={{ fontSize: 13, fontWeight: 600 }}>Recent activity</span>
        <button
          type="button"
          onClick={onSeeAll}
          style={{
            background: 'transparent',
            border: 'none',
            color: theme.accent,
            fontSize: 11.5,
            fontWeight: 500,
            cursor: 'pointer',
            font: 'inherit',
            padding: 0,
          }}
        >
          See all →
        </button>
      </div>
      <div style={{ flex: 1, overflow: 'auto', padding: '6px 16px' }}>
        {runs.length === 0 && (
          <div style={{ padding: 24, color: theme.textMute, fontSize: 12.5, textAlign: 'center' }}>
            No runs yet.
          </div>
        )}
        {runs.map((r) => (
          <FeedCard key={r.id} ev={runToFeedEvent(r)} />
        ))}
      </div>
    </div>
  )
}

function runToFeedEvent(r: RunRecord): FeedEvent {
  if (r.status === 'failed') {
    return {
      kind: 'error',
      msg: `Run #${r.id} failed — ${r.error_message ?? 'unknown error'}`,
      t: shortDate(r.started_at, true),
    }
  }
  if (r.status === 'running') {
    return {
      kind: 'lead',
      msg: `Run #${r.id} running — ${r.inserted} inserted so far`,
      t: shortDate(r.started_at, true),
    }
  }
  return {
    kind: 'success',
    msg: `Run #${r.id} — ${r.inserted} inserted${r.cost ? ` · ${usd(r.cost)}` : ''}`,
    t: shortDate(r.started_at, true),
  }
}

// ── Error banner ─────────────────────────────────────────────────────────

function ErrorBanner({ message }: { message: string }) {
  return (
    <div
      role="alert"
      style={{
        margin: '16px 24px 0',
        padding: 12,
        background: theme.redSoft,
        border: `1px solid ${theme.red}44`,
        borderRadius: 6,
        color: theme.red,
        fontSize: 12.5,
      }}
    >
      {message}
    </div>
  )
}
