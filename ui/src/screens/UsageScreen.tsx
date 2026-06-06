// API usage — spend + performance dashboard across all providers.
//
// IMPORTANT: every number on this screen is DEMO data. The backend doesn't
// emit per-provider aggregates yet (calls/cost/hit-rate/latency/per-field
// fill). When those land server-side, the mock arrays below get swapped for
// fetches and the demo banner goes away.
//
// Layout matches design_handoff_nesource/source/prototype/screen-usage.jsx
// closely so the production cutover is a data-source swap, not a layout
// rewrite. The field-waterfall viz (per-field stacked bars with fail tails)
// lives at the bottom, replacing the prototype's split FieldFillBar grid.

import { useState } from 'react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Card, MicroLabel } from '../design/primitives'
import { usd } from '../utils/format'

// ── Demo data (unwire when backend aggregates ship) ──────────────────────

const PROVIDER_USAGE = [
  { name: 'Google Places', calls: 4218, hitRate: 100, latency: 142, cost: 168.72,
    trend: [12, 14, 11, 15, 13, 16, 18, 17, 19, 21, 18, 20, 22, 24], color: '#34d399' },
  { name: 'Apollo',        calls: 2814, hitRate: 71,  latency: 287, cost: 337.68,
    trend: [8, 10, 12, 11, 13, 14, 15, 13, 16, 17, 18, 16, 18, 20], color: '#60a5fa' },
  { name: 'Hunter',        calls: 1418, hitRate: 64,  latency: 198, cost: 113.44,
    trend: [5, 6, 7, 6, 8, 7, 9, 8, 10, 9, 11, 10, 12, 11], color: '#4ade80' },
  { name: 'OpenMart',      calls: 2104, hitRate: 81,  latency: 212, cost: 168.32,
    trend: [7, 8, 9, 11, 10, 12, 11, 13, 12, 14, 13, 15, 14, 16], color: '#fb7185' },
  { name: 'Sixtyfour',     calls: 712,  hitRate: 58,  latency: 412, cost: 128.16,
    trend: [3, 4, 3, 5, 4, 5, 4, 6, 5, 7, 6, 7, 6, 8], color: '#818cf8' },
  { name: 'FullEnrich',    calls: 1248, hitRate: 76,  latency: 318, cost: 274.56,
    trend: [4, 5, 6, 5, 7, 6, 8, 7, 9, 8, 10, 9, 11, 10], color: '#e879f9' },
  { name: 'Zyte',          calls: 3104, hitRate: 89,  latency: 1240, cost: 124.16,
    trend: [9, 10, 11, 12, 11, 13, 12, 14, 13, 15, 14, 16, 15, 17], color: '#fbbf24' },
  { name: 'Claude',        calls: 894,  hitRate: 92,  latency: 1820, cost: 35.76,
    trend: [2, 3, 2, 4, 3, 4, 3, 5, 4, 6, 5, 6, 5, 7], color: '#c084fc' },
] as const

type FieldWaterfallRow = {
  field: string
  group: 'Owner contact' | 'Company contact' | 'Firmographic'
  filled: number
  calls: number
  chain: Array<{ provider: string; share: number; color: string }>
  fail: number
}

const FIELD_WATERFALL: FieldWaterfallRow[] = [
  { field: 'owner_email', group: 'Owner contact', filled: 96, calls: 312,
    chain: [
      { provider: 'OpenMart',   share: 45, color: '#fb7185' },
      { provider: 'Apollo',     share: 28, color: '#60a5fa' },
      { provider: 'Hunter',     share: 14, color: '#4ade80' },
      { provider: 'Sixtyfour',  share: 7,  color: '#818cf8' },
      { provider: 'FullEnrich', share: 2,  color: '#e879f9' },
    ], fail: 4 },
  { field: 'owner_phone', group: 'Owner contact', filled: 81, calls: 312,
    chain: [
      { provider: 'Apollo',    share: 38, color: '#60a5fa' },
      { provider: 'Sixtyfour', share: 24, color: '#818cf8' },
      { provider: 'Hunter',    share: 10, color: '#4ade80' },
      { provider: 'Places',    share: 9,  color: '#34d399' },
    ], fail: 19 },
  { field: 'owner_linkedin', group: 'Owner contact', filled: 78, calls: 312,
    chain: [
      { provider: 'Apollo', share: 71, color: '#60a5fa' },
      { provider: 'Claude', share: 7,  color: '#c084fc' },
    ], fail: 22 },
  { field: 'owner_title', group: 'Owner contact', filled: 92, calls: 312,
    chain: [
      { provider: 'Apollo',   share: 58, color: '#60a5fa' },
      { provider: 'OpenMart', share: 24, color: '#fb7185' },
      { provider: 'Scrape',   share: 10, color: '#fb923c' },
    ], fail: 8 },
  { field: 'company_email', group: 'Company contact', filled: 88, calls: 312,
    chain: [
      { provider: 'Scrape', share: 51, color: '#fb923c' },
      { provider: 'Hunter', share: 22, color: '#4ade80' },
      { provider: 'Apollo', share: 11, color: '#60a5fa' },
      { provider: 'Claude', share: 4,  color: '#c084fc' },
    ], fail: 12 },
  { field: 'employees', group: 'Firmographic', filled: 99, calls: 312,
    chain: [
      { provider: 'Places',     share: 41, color: '#34d399' },
      { provider: 'FullEnrich', share: 32, color: '#e879f9' },
      { provider: 'OpenMart',   share: 18, color: '#fb7185' },
      { provider: 'Claude',     share: 8,  color: '#c084fc' },
    ], fail: 1 },
  { field: 'revenue', group: 'Firmographic', filled: 85, calls: 312,
    chain: [
      { provider: 'FullEnrich', share: 48, color: '#e879f9' },
      { provider: 'OpenMart',   share: 22, color: '#fb7185' },
      { provider: 'Claude',     share: 15, color: '#c084fc' },
    ], fail: 15 },
  { field: 'established', group: 'Firmographic', filled: 76, calls: 312,
    chain: [
      { provider: 'Places', share: 38, color: '#34d399' },
      { provider: 'Scrape', share: 18, color: '#fb923c' },
      { provider: 'Claude', share: 20, color: '#c084fc' },
    ], fail: 24 },
]

// ── Screen ───────────────────────────────────────────────────────────────

type Range = '24h' | '7d' | '30d' | '90d'

export function UsageScreen() {
  const [range, setRange] = useState<Range>('30d')

  const totalCalls = PROVIDER_USAGE.reduce((s, p) => s + p.calls, 0)
  const totalCost = PROVIDER_USAGE.reduce((s, p) => s + p.cost, 0)
  const avgHit = Math.round(PROVIDER_USAGE.reduce((s, p) => s + p.hitRate, 0) / PROVIDER_USAGE.length)

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb="Workspace"
        title="API usage"
        actions={<RangeTabs value={range} onChange={setRange} />}
      />

      <DemoBanner />

      <div style={{ flex: 1, padding: 24, overflow: 'auto', display: 'flex', flexDirection: 'column', gap: 18, minHeight: 0 }}>
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 12 }}>
          <Kpi label="Calls"        value={totalCalls.toLocaleString()} />
          <Kpi label="Cost"         value={usd(totalCost)} tone={theme.amber} />
          <Kpi label="Avg hit rate" value={`${avgHit}%`} tone={theme.green} />
          <Kpi label="Cost / qualified" value="$0.41" />
        </div>

        <Card title="Spend by provider · daily" subtitle={`${range} · stacked by provider · demo data`}>
          <StackedAreaChart />
        </Card>

        <Card padding={0}>
          <div style={{ padding: '14px 18px', borderBottom: `1px solid ${theme.line}` }}>
            <div style={{ fontSize: 13.5, fontWeight: 600 }}>Provider performance</div>
            <div style={{ fontSize: 11.5, color: theme.textMute, marginTop: 2 }}>
              Per-provider call volume, hit rate, latency, and unit economics.
            </div>
          </div>
          <ProviderHeader />
          {PROVIDER_USAGE.map((p) => <ProviderRow key={p.name} p={p} />)}
        </Card>

        <Card
          title="Field waterfall · fill rates"
          subtitle="Per DB field: which provider actually fills it + how often. The dashed tail is leads no provider could fill."
        >
          <FieldWaterfall />
        </Card>
      </div>
    </div>
  )
}

// ── Demo banner ──────────────────────────────────────────────────────────

function DemoBanner() {
  return (
    <div
      role="note"
      style={{
        margin: '16px 24px 0',
        padding: 10,
        background: theme.amberSoft,
        border: `1px solid ${theme.amber}44`,
        borderRadius: 6,
        color: theme.textDim,
        fontSize: 12,
        display: 'flex',
        alignItems: 'center',
        gap: 8,
      }}
    >
      <span style={{ color: theme.amber, fontWeight: 600 }}>Demo data</span>
      Per-provider aggregates aren't captured server-side yet. Numbers below come from the design prototype.
    </div>
  )
}

// ── Range tabs ───────────────────────────────────────────────────────────

function RangeTabs({ value, onChange }: { value: Range; onChange: (r: Range) => void }) {
  const items: Range[] = ['24h', '7d', '30d', '90d']
  return (
    <div
      role="tablist"
      aria-label="Time range"
      style={{ display: 'flex', gap: 3, padding: 3, background: theme.sub, border: `1px solid ${theme.line}`, borderRadius: 7 }}
    >
      {items.map((id) => {
        const active = value === id
        return (
          <button
            key={id}
            type="button"
            role="tab"
            aria-selected={active}
            onClick={() => onChange(id)}
            style={{
              padding: '4px 11px',
              fontSize: 11.5,
              borderRadius: 5,
              background: active ? theme.bg : 'transparent',
              color: active ? theme.text : theme.textDim,
              fontWeight: active ? 500 : 400,
              border: active ? `1px solid ${theme.line}` : '1px solid transparent',
              cursor: 'pointer',
              font: 'inherit',
            }}
          >
            {id}
          </button>
        )
      })}
    </div>
  )
}

// ── KPI ──────────────────────────────────────────────────────────────────

function Kpi({ label, value, tone }: { label: string; value: string; tone?: string }) {
  return (
    <div style={{ background: theme.panel, border: `1px solid ${theme.line}`, borderRadius: 10, padding: 16 }}>
      <div style={{ fontSize: 11.5, color: theme.textMute }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginTop: 4 }}>
        <span style={{ fontSize: 24, fontWeight: 600, letterSpacing: -0.6, color: tone || theme.text }}>
          {value}
        </span>
      </div>
    </div>
  )
}

// ── Provider table ──────────────────────────────────────────────────────

const PROVIDER_GRID = '32px 1.2fr 90px 80px 100px 100px 130px 90px'

function ProviderHeader() {
  return (
    <div
      style={{
        display: 'grid',
        gridTemplateColumns: PROVIDER_GRID,
        padding: '10px 18px',
        borderBottom: `1px solid ${theme.line}`,
        color: theme.textMute,
        fontSize: 10.5,
        textTransform: 'uppercase',
        letterSpacing: 0.5,
        fontWeight: 600,
      }}
    >
      <span />
      <span>Provider</span>
      <span style={{ textAlign: 'right' }}>Calls</span>
      <span style={{ textAlign: 'right' }}>Hit %</span>
      <span style={{ textAlign: 'right' }}>Latency</span>
      <span style={{ textAlign: 'right' }}>Cost</span>
      <span>Trend · 14d</span>
      <span style={{ textAlign: 'right' }}>$ / hit</span>
    </div>
  )
}

function ProviderRow({ p }: { p: typeof PROVIDER_USAGE[number] }) {
  const dollarPerHit = (p.cost / (p.calls * p.hitRate / 100)).toFixed(3)
  return (
    <div
      className="ns-row"
      style={{
        display: 'grid',
        gridTemplateColumns: PROVIDER_GRID,
        padding: '11px 18px',
        borderBottom: `1px solid ${theme.lineSoft}`,
        alignItems: 'center',
        fontSize: 12.5,
        cursor: 'default',
      }}
    >
      <span aria-hidden="true" style={{ width: 10, height: 10, borderRadius: 3, background: p.color, justifySelf: 'center' }} />
      <span style={{ fontWeight: 500 }}>{p.name}</span>
      <span style={{ textAlign: 'right', fontFamily: theme.fontMono, color: theme.text }}>
        {p.calls.toLocaleString()}
      </span>
      <span
        style={{
          textAlign: 'right',
          fontFamily: theme.fontMono,
          color: p.hitRate >= 80 ? theme.green : p.hitRate >= 65 ? theme.amber : theme.red,
        }}
      >
        {p.hitRate}%
      </span>
      <span
        style={{
          textAlign: 'right',
          fontFamily: theme.fontMono,
          color: p.latency < 300 ? theme.text : p.latency < 800 ? theme.amber : theme.red,
          fontSize: 11.5,
        }}
      >
        {p.latency}ms
      </span>
      <span style={{ textAlign: 'right', fontFamily: theme.fontMono, color: theme.amber }}>
        ${p.cost.toFixed(2)}
      </span>
      <Sparkline data={p.trend} color={p.color} />
      <span style={{ textAlign: 'right', fontFamily: theme.fontMono, color: theme.textDim }}>
        ${dollarPerHit}
      </span>
    </div>
  )
}

function Sparkline({ data, color }: { data: readonly number[]; color: string }) {
  const max = Math.max(...data)
  const min = Math.min(...data)
  const range = max - min || 1
  const W = 110
  const H = 28
  const stepX = W / (data.length - 1)
  const path = data
    .map((v, i) => {
      const x = i * stepX
      const y = H - ((v - min) / range) * H * 0.85 - 2
      return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`
    })
    .join(' ')
  const fillPath = `${path} L${W},${H} L0,${H} Z`
  return (
    <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`} aria-hidden="true">
      <path d={fillPath} fill={color} opacity="0.18" />
      <path d={path} stroke={color} strokeWidth="1.5" fill="none" strokeLinecap="round" />
    </svg>
  )
}

// ── Stacked-area daily-spend chart ──────────────────────────────────────
// 30 days of demo data deterministically generated from sin() over the
// per-provider totals so the bands keep a stable rendering between renders.

function StackedAreaChart() {
  const days = 30
  const series = PROVIDER_USAGE.map((p, idx) => {
    const arr: number[] = []
    for (let i = 0; i < days; i += 1) {
      arr.push((p.cost / days) * (0.85 + 0.5 * Math.sin((i + idx) * 0.3)))
    }
    return { name: p.name, color: p.color, values: arr }
  })
  const stacked = Array.from({ length: days }, (_, i) => {
    let acc = 0
    return series.map((s) => {
      const start = acc
      acc += s.values[i]
      return { y0: start, y1: acc, color: s.color }
    })
  })
  const maxY = Math.max(...stacked.map((d) => d[d.length - 1].y1))
  const W = 1200
  const H = 220
  const padL = 30
  const padR = 20
  const padT = 12
  const padB = 28
  const innerW = W - padL - padR
  const innerH = H - padT - padB
  const stepX = innerW / (days - 1)

  const paths = series.map((s, sIdx) => {
    let topD = ''
    for (let i = 0; i < days; i += 1) {
      const x = padL + i * stepX
      const y1 = padT + (1 - stacked[i][sIdx].y1 / maxY) * innerH
      topD += `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y1.toFixed(1)} `
    }
    let bottomD = ''
    for (let i = days - 1; i >= 0; i -= 1) {
      const x = padL + i * stepX
      const y0 = padT + (1 - stacked[i][sIdx].y0 / maxY) * innerH
      bottomD += `L${x.toFixed(1)},${y0.toFixed(1)} `
    }
    return { d: `${topD}${bottomD}Z`, color: s.color }
  })

  return (
    <div>
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" height={H}>
        {[0.25, 0.5, 0.75].map((p) => (
          <line
            key={p}
            x1={padL}
            x2={W - padR}
            y1={padT + innerH * p}
            y2={padT + innerH * p}
            stroke={theme.lineSoft}
            strokeWidth="1"
          />
        ))}
        {paths.map((p, i) => (
          <path key={i} d={p.d} fill={p.color} opacity="0.7" />
        ))}
        <line x1={padL} x2={W - padR} y1={padT + innerH} y2={padT + innerH} stroke={theme.line} strokeWidth="1" />
        {[0, 0.5, 1].map((p) => (
          <text
            key={p}
            x={padL - 6}
            y={padT + innerH * (1 - p) + 3}
            fontFamily={theme.fontMono}
            fontSize="9.5"
            fill={theme.textMute}
            textAnchor="end"
          >
            ${Math.round(maxY * p)}
          </text>
        ))}
      </svg>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, marginTop: 8 }}>
        {PROVIDER_USAGE.map((p) => (
          <span key={p.name} style={{ display: 'inline-flex', alignItems: 'center', gap: 5, fontSize: 11, color: theme.textDim }}>
            <span style={{ width: 10, height: 10, borderRadius: 2, background: p.color, opacity: 0.7 }} />
            {p.name}
          </span>
        ))}
      </div>
    </div>
  )
}

// ── Field waterfall viz ────────────────────────────────────────────────

function FieldWaterfall() {
  const groups: Array<FieldWaterfallRow['group']> = ['Owner contact', 'Company contact', 'Firmographic']
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 18 }}>
      <WaterfallLegend />
      {groups.map((g) => {
        const rows = FIELD_WATERFALL.filter((r) => r.group === g)
        if (rows.length === 0) return null
        return (
          <div key={g}>
            <MicroLabel>{g}</MicroLabel>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 6, marginTop: 10 }}>
              {rows.map((r) => <WaterfallRow key={r.field} row={r} />)}
            </div>
          </div>
        )
      })}
    </div>
  )
}

function WaterfallLegend() {
  return (
    <div
      style={{
        display: 'flex',
        alignItems: 'center',
        gap: 16,
        padding: '10px 14px',
        background: theme.sub,
        border: `1px solid ${theme.line}`,
        borderRadius: 6,
        fontSize: 11.5,
        color: theme.textDim,
        flexWrap: 'wrap',
      }}
    >
      <span>How to read:</span>
      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
        <span style={{ width: 12, height: 8, background: theme.accent, borderRadius: 2 }} />
        1st provider fills %
      </span>
      <span style={{ color: theme.textMute }}>→</span>
      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
        <span style={{ width: 12, height: 8, background: theme.textMute, borderRadius: 2, opacity: 0.6 }} />
        fallback fills more
      </span>
      <span style={{ color: theme.textMute }}>→</span>
      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
        <span style={{ width: 12, height: 8, background: theme.line, border: `1px dashed ${theme.textMute}`, borderRadius: 2 }} />
        nothing matched
      </span>
      <span style={{ marginLeft: 'auto', color: theme.textMute }}>
        Sample: last 7d · 1,147 leads enriched
      </span>
    </div>
  )
}

function WaterfallRow({ row }: { row: FieldWaterfallRow }) {
  const total = row.chain.reduce((s, c) => s + c.share, 0) + row.fail
  return (
    <div
      data-field={row.field}
      style={{
        display: 'grid',
        gridTemplateColumns: '140px 1fr 60px 70px',
        alignItems: 'center',
        gap: 12,
        padding: '8px 0',
        borderBottom: `1px solid ${theme.lineSoft}`,
      }}
    >
      <span style={{ fontFamily: theme.fontMono, fontSize: 12, color: theme.text }}>{row.field}</span>
      <div>
        <div style={{ display: 'flex', height: 22, borderRadius: 4, overflow: 'hidden', background: theme.bg }}>
          {row.chain.map((c, i) => {
            const pct = (c.share / total) * 100
            return (
              <div
                key={c.provider}
                style={{
                  width: `${pct}%`,
                  background: c.color,
                  display: 'flex',
                  alignItems: 'center',
                  justifyContent: 'center',
                  fontSize: 10,
                  color: '#0a0a0a',
                  fontWeight: 600,
                  fontFamily: theme.fontMono,
                  borderRight: i < row.chain.length - 1 ? `1px solid ${theme.bg}` : 'none',
                }}
              >
                {pct > 6 && <span>{Math.round(pct)}%</span>}
              </div>
            )
          })}
          {row.fail > 0 && (
            <div
              style={{
                width: `${(row.fail / total) * 100}%`,
                background: 'transparent',
                border: `1px dashed ${theme.textMute}`,
                borderLeftWidth: row.chain.length ? 1 : 0,
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'center',
                fontSize: 10,
                color: theme.textMute,
                fontFamily: theme.fontMono,
              }}
            >
              {(row.fail / total) * 100 > 6 && <span>{row.fail}%</span>}
            </div>
          )}
        </div>
        <div style={{ display: 'flex', gap: 4, marginTop: 5, flexWrap: 'wrap' }}>
          {row.chain.map((c, i) => (
            <span
              key={c.provider}
              style={{ display: 'inline-flex', alignItems: 'center', gap: 4, fontSize: 10, fontFamily: theme.fontMono, color: theme.textDim }}
            >
              <span style={{ color: theme.textMute }}>{i + 1}</span>
              <span style={{ width: 6, height: 6, borderRadius: 3, background: c.color }} />
              {c.provider}
              {i < row.chain.length - 1 && <span style={{ color: theme.textMute, marginLeft: 4 }}>→</span>}
            </span>
          ))}
          {row.fail > 0 && (
            <span
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: 4,
                fontSize: 10,
                fontFamily: theme.fontMono,
                color: theme.red,
                marginLeft: 4,
              }}
            >
              <span>↳</span>
              fail
            </span>
          )}
        </div>
      </div>
      <span
        style={{
          fontFamily: theme.fontMono,
          fontSize: 11.5,
          color: row.filled >= 90 ? theme.green : row.filled >= 75 ? theme.amber : theme.red,
          textAlign: 'right',
        }}
      >
        {row.filled}%
      </span>
      <span style={{ fontFamily: theme.fontMono, fontSize: 11, color: theme.textMute, textAlign: 'right' }}>
        {row.calls} calls
      </span>
    </div>
  )
}
