// Run history — list + drill-down.
//
// Reads `/api/runs` once on mount (limit 1000 — same all-time scope as Home).
// Selecting a row updates the right pane with that run's detail.
//
// Per-run provider analytics and per-tier counts are NOT in the RunRecord
// shape yet. The detail pane shows a clearly-labeled placeholder for those
// rather than fabricating data; they land alongside the API-usage screen's
// aggregates in a follow-up.

import { useEffect, useMemo, useState } from 'react'
import { Activity, RefreshCw, Download, FileText, Play, Users, AlertTriangle } from 'lucide-react'
import { theme, anim } from '../theme'
import { Header } from '../design/Header'
import { Btn, MicroLabel } from '../design/primitives'
import {
  getRuns,
  triggerRun,
  downloadTier1Export,
  downloadRunLogs,
} from '../api'
import { useAuth } from '../hooks/useAuth'
import { readNotionFromLocalStorage } from '../utils/notionCreds'
import type { RunRecord } from '../types'
import { durationBetween, shortDate, usd } from '../utils/format'
import type { ScreenProps } from './screen'

const HISTORY_RUNS_LIMIT = 1000

type StatusFilter = 'all' | 'running' | 'completed' | 'failed'

const FILTERS: Array<{ id: StatusFilter; label: string }> = [
  { id: 'all',       label: 'All' },
  { id: 'running',   label: 'Running' },
  { id: 'completed', label: 'Complete' },
  { id: 'failed',    label: 'Failed' },
]

export function HistoryScreen({ goto }: ScreenProps) {
  const { user } = useAuth()
  const [runs, setRuns] = useState<RunRecord[]>([])
  const [filter, setFilter] = useState<StatusFilter>('all')
  const [openId, setOpenId] = useState<number | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [reRunning, setReRunning] = useState(false)

  useEffect(() => {
    let cancelled = false
    getRuns(HISTORY_RUNS_LIMIT)
      .then((rows) => {
        if (cancelled) return
        setRuns(rows)
        setOpenId(rows[0]?.id ?? null)
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setError(e instanceof Error ? e.message : 'Failed to load runs')
      })
    return () => { cancelled = true }
  }, [])

  const counts = useMemo(() => {
    const acc: Record<StatusFilter, number> = { all: runs.length, running: 0, completed: 0, failed: 0 }
    for (const r of runs) {
      if (r.status === 'running') acc.running += 1
      else if (r.status === 'completed') acc.completed += 1
      else if (r.status === 'failed') acc.failed += 1
    }
    return acc
  }, [runs])

  const filtered = useMemo(
    () => (filter === 'all' ? runs : runs.filter((r) => r.status === filter)),
    [runs, filter],
  )

  const totalInserted = useMemo(() => runs.reduce((s, r) => s + (r.inserted ?? 0), 0), [runs])
  const totalCost = useMemo(() => runs.reduce((s, r) => s + (r.cost ?? 0), 0), [runs])
  const avgCost = runs.length ? totalCost / runs.length : 0

  const open = openId != null ? runs.find((r) => r.id === openId) ?? null : null

  async function handleReRun() {
    setReRunning(true)
    try {
      const creds = user ? readNotionFromLocalStorage(user.id) : {}
      const { run_id } = await triggerRun(creds)
      // Refresh to surface the newly-created run row and jump to live.
      const next = await getRuns(HISTORY_RUNS_LIMIT)
      setRuns(next)
      setOpenId(run_id)
      goto('live')
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to start run')
    } finally {
      setReRunning(false)
    }
  }

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb="Run history"
        title="Runs"
        subtitle={
          <span style={{ fontSize: 11.5, color: theme.textMute, background: theme.sub, padding: '2px 8px', borderRadius: 4 }}>
            {filtered.length} of {runs.length}
          </span>
        }
        actions={
          <>
            <Btn icon={<RefreshCw size={12} />} onClick={handleReRun} disabled={reRunning}>
              {reRunning ? 'Starting…' : 'Re-run latest'}
            </Btn>
            <Btn primary onClick={() => goto('new')}>New run</Btn>
          </>
        }
      />

      {error && <ErrorBanner message={error} />}

      {/* Filter row */}
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          gap: 14,
          padding: '12px 24px',
          borderBottom: `1px solid ${theme.line}`,
          flexShrink: 0,
        }}
      >
        <div
          role="tablist"
          aria-label="Run status filter"
          style={{
            display: 'flex',
            gap: 3,
            padding: 3,
            background: theme.sub,
            border: `1px solid ${theme.line}`,
            borderRadius: 7,
          }}
        >
          {FILTERS.map(({ id, label }) => (
            <FilterChip
              key={id}
              active={filter === id}
              onClick={() => setFilter(id)}
              label={label}
              count={counts[id]}
            />
          ))}
        </div>
        <div style={{ marginLeft: 'auto', display: 'flex', gap: 14, fontSize: 11.5, color: theme.textDim }}>
          <SummaryChip label="Inserted · all" value={totalInserted.toLocaleString()} />
          <SummaryChip label="Spend · all"    value={usd(totalCost)}    tone={theme.amber} />
          <SummaryChip label="Avg / run"      value={usd(avgCost)} />
        </div>
      </div>

      {/* List + detail.
          gridTemplateRows: minmax(0, 1fr) caps the row to the container's
          available height (default `auto` row would expand to fit the 48
          rows' natural height, defeating overflow). minHeight: 0 on each
          grid child lets them shrink and scroll. */}
      <div
        style={{
          flex: 1,
          display: 'grid',
          gridTemplateColumns: '1.1fr 1fr',
          gridTemplateRows: 'minmax(0, 1fr)',
          minHeight: 0,
        }}
      >
        <div style={{ overflow: 'auto', borderRight: `1px solid ${theme.line}`, minHeight: 0 }}>
          {filtered.length === 0 ? (
            <div style={{ padding: 40, textAlign: 'center', color: theme.textMute, fontSize: 12.5 }}>
              No runs match the current filter.
            </div>
          ) : (
            filtered.map((r) => (
              <RunRow
                key={r.id}
                run={r}
                open={openId === r.id}
                onClick={() => setOpenId(r.id)}
              />
            ))
          )}
        </div>
        <RunDetail
          run={open}
          onViewLive={() => goto('live')}
          onOpenLeads={() => goto('crm')}
          onViewUsage={() => goto('usage')}
        />
      </div>
    </div>
  )
}

// ── Filter chip ──────────────────────────────────────────────────────────

function FilterChip({
  active,
  onClick,
  label,
  count,
}: {
  active: boolean
  onClick: () => void
  label: string
  count: number
}) {
  return (
    <button
      type="button"
      role="tab"
      aria-selected={active}
      onClick={onClick}
      style={{
        padding: '4px 11px',
        fontSize: 11.5,
        borderRadius: 5,
        background: active ? theme.bg : 'transparent',
        color: active ? theme.text : theme.textDim,
        fontWeight: active ? 500 : 400,
        border: active ? `1px solid ${theme.line}` : '1px solid transparent',
        display: 'inline-flex',
        gap: 6,
        alignItems: 'center',
        cursor: 'pointer',
        font: 'inherit',
      }}
    >
      {label} <span style={{ color: theme.textMute, fontSize: 10.5 }}>{count}</span>
    </button>
  )
}

// ── Summary chip ─────────────────────────────────────────────────────────

function SummaryChip({ label, value, tone }: { label: string; value: string; tone?: string }) {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.1 }}>
      <span style={{ fontSize: 10.5, color: theme.textMute, letterSpacing: 0.5 }}>{label}</span>
      <span style={{ fontSize: 14, fontWeight: 600, color: tone || theme.text, marginTop: 2 }}>{value}</span>
    </div>
  )
}

// ── Run row (left list) ──────────────────────────────────────────────────

function RunRow({ run, open, onClick }: { run: RunRecord; open: boolean; onClick: () => void }) {
  const dotColor =
    run.status === 'running' ? theme.green :
    run.status === 'completed' ? theme.green :
    theme.red
  return (
    <div
      onClick={onClick}
      data-runid={run.id}
      style={{
        display: 'grid',
        gridTemplateColumns: '32px 1fr auto',
        padding: '14px 24px',
        gap: 14,
        borderBottom: `1px solid ${theme.lineSoft}`,
        background: open ? theme.hover : 'transparent',
        borderLeft: open ? `2px solid ${theme.accent}` : '2px solid transparent',
        cursor: 'pointer',
        alignItems: 'center',
        transition: 'background 80ms',
      }}
    >
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
        <span
          style={{
            width: 8,
            height: 8,
            borderRadius: 4,
            background: dotColor,
            boxShadow: run.status === 'running' ? `0 0 8px ${dotColor}` : 'none',
            animation: run.status === 'running' ? anim.blink : 'none',
          }}
        />
      </div>
      <div style={{ minWidth: 0 }}>
        <div style={{ display: 'flex', alignItems: 'baseline', gap: 10 }}>
          <span style={{ fontSize: 13.5, fontWeight: 600, fontFamily: theme.fontMono }}>#{run.id}</span>
          <span style={{ fontSize: 13, color: theme.text, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {run.triggered_by ? `triggered by ${run.triggered_by}` : 'pipeline run'}
          </span>
        </div>
        <div style={{ display: 'flex', gap: 14, marginTop: 4, fontSize: 11.5, color: theme.textMute }}>
          <span>{shortDate(run.started_at, true)}</span>
          <span>·</span>
          <span>{durationBetween(run.started_at, run.finished_at)}</span>
          <span>·</span>
          <span style={{ color: dotColor }}>{run.status}</span>
        </div>
      </div>
      <div style={{ textAlign: 'right', minWidth: 110 }}>
        <div
          style={{
            fontSize: 14,
            fontWeight: 600,
            fontFamily: theme.fontMono,
            color: run.status === 'failed' ? theme.red : theme.text,
          }}
        >
          {run.inserted}
          {run.total_leads != null && (
            <span style={{ color: theme.textMute, fontWeight: 400 }}> / {run.total_leads}</span>
          )}
        </div>
        <div style={{ fontSize: 11, color: theme.amber, fontFamily: theme.fontMono, marginTop: 2 }}>
          {usd(run.cost ?? null)}
        </div>
      </div>
    </div>
  )
}

// ── Run detail (right pane) ──────────────────────────────────────────────

type RunDetailProps = {
  run: RunRecord | null
  onViewLive: () => void
  onOpenLeads: () => void
  onViewUsage: () => void
}

function RunDetail({ run, onViewLive, onOpenLeads, onViewUsage }: RunDetailProps) {
  if (!run) {
    return (
      <div
        style={{
          padding: 40,
          color: theme.textMute,
          fontSize: 12.5,
          textAlign: 'center',
        }}
      >
        Select a run on the left to see its detail.
      </div>
    )
  }
  const dotColor =
    run.status === 'running' ? theme.green :
    run.status === 'completed' ? theme.green :
    theme.red
  return (
    <div style={{ overflow: 'auto', padding: 24, display: 'flex', flexDirection: 'column', gap: 16, minHeight: 0 }}>
      <div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span style={{ fontFamily: theme.fontMono, fontSize: 11, color: theme.textMute, letterSpacing: 0.6, textTransform: 'uppercase' }}>
            Run #{run.id}
          </span>
          <span
            style={{
              display: 'inline-flex',
              alignItems: 'center',
              gap: 5,
              fontSize: 11,
              color: dotColor,
              background:
                run.status === 'running' || run.status === 'completed'
                  ? theme.greenSoft
                  : theme.redSoft,
              padding: '2px 8px',
              borderRadius: 4,
            }}
          >
            <span style={{ width: 5, height: 5, borderRadius: 3, background: dotColor }} />
            {run.status[0].toUpperCase() + run.status.slice(1)}
          </span>
        </div>
        <div style={{ fontSize: 20, fontWeight: 600, marginTop: 6, letterSpacing: -0.4 }}>
          {run.triggered_by ? `Triggered by ${run.triggered_by}` : 'Pipeline run'}
        </div>
        <div style={{ fontSize: 12, color: theme.textDim, marginTop: 2 }}>
          {shortDate(run.started_at, true)} · {durationBetween(run.started_at, run.finished_at)}
        </div>
      </div>

      {/* Stats grid */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 10 }}>
        <DetailStat label="Inserted" value={String(run.inserted)} tone={theme.green} />
        <DetailStat label="Total"    value={String(run.total_leads ?? '—')} />
        <DetailStat label="Geo skip" value={run.skipped_geo.toLocaleString()} />
        <DetailStat label="Dupes"    value={String(run.skipped_dupe)} />
        <DetailStat label="Cost"     value={usd(run.cost ?? null)} tone={theme.amber} mono />
      </div>

      {run.error_message && (
        <div
          role="alert"
          style={{
            padding: 12,
            background: theme.redSoft,
            border: `1px solid ${theme.red}44`,
            borderRadius: 6,
            fontSize: 12,
            color: theme.text,
            display: 'flex',
            gap: 10,
          }}
        >
          <AlertTriangle size={14} color={theme.red} />
          <div>
            <div style={{ fontWeight: 600, color: theme.red, marginBottom: 3 }}>Run failed</div>
            <div style={{ color: theme.textDim }}>{run.error_message}</div>
          </div>
        </div>
      )}

      {/* Per-run provider analytics — not yet captured. */}
      <div>
        <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', marginBottom: 8 }}>
          <MicroLabel>Providers used</MicroLabel>
          <button
            type="button"
            onClick={onViewUsage}
            style={{ fontSize: 11.5, color: theme.accent, cursor: 'pointer', fontWeight: 500, background: 'transparent', border: 'none', padding: 0, font: 'inherit' }}
          >
            API usage →
          </button>
        </div>
        <div
          style={{
            padding: 16,
            background: theme.sub,
            border: `1px dashed ${theme.line}`,
            borderRadius: 8,
            color: theme.textMute,
            fontSize: 12,
            textAlign: 'center',
          }}
        >
          Per-run provider breakdown not yet captured. Total cost is shown above.
        </div>
      </div>

      {/* Actions */}
      <div style={{ display: 'flex', gap: 8, marginTop: 4, flexWrap: 'wrap' }}>
        {run.status === 'running' ? (
          <Btn primary icon={<Activity size={12} />} onClick={onViewLive}>
            View live
          </Btn>
        ) : (
          <Btn primary icon={<Users size={12} />} onClick={onOpenLeads}>
            Open leads
          </Btn>
        )}
        <Btn icon={<Download size={12} />} onClick={() => downloadTier1Export(run.id)}>
          Tier-1 CSV
        </Btn>
        <Btn icon={<FileText size={12} />} onClick={() => downloadRunLogs(run.id)}>
          Logs
        </Btn>
        {run.status !== 'running' && (
          <Btn icon={<Play size={12} />} onClick={() => { /* placeholder for now */ }}>
            Re-run
          </Btn>
        )}
      </div>
    </div>
  )
}

function DetailStat({ label, value, tone, mono }: { label: string; value: string; tone?: string; mono?: boolean }) {
  return (
    <div style={{ background: theme.sub, border: `1px solid ${theme.line}`, borderRadius: 8, padding: '10px 12px' }}>
      <div style={{ fontSize: 10.5, color: theme.textMute }}>{label}</div>
      <div
        style={{
          fontSize: 16,
          fontWeight: 600,
          marginTop: 2,
          color: tone || theme.text,
          fontFamily: mono ? theme.fontMono : 'inherit',
          letterSpacing: -0.3,
        }}
      >
        {value}
      </div>
    </div>
  )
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
