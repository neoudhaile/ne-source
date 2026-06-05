// New run screen.
//
// Three tabs:
//   · Search    — shows the current /api/config (industries, cities, filters)
//                 as read-only. Editing happens in Settings (one source of
//                 truth). Start run uses these settings.
//   · CSV       — drop zone wired to uploadCsv with per-user Notion creds.
//                 On success, jumps to live. Recent-uploads is a backend gap
//                 noted in the BACKLOG; rendered as a placeholder.
//   · Scheduled — backend doesn't support per-user scheduling yet; rendered
//                 as a clearly-labeled stub pointing at Settings.
//
// Right column: run-preview panel with a rough cost estimate (max leads ×
// ~$0.40/lead based on historical $0.30–$0.50/lead enrichment cost) + the
// enrichment waterfall in order. Real per-step cost lives server-side.

import { useEffect, useRef, useState } from 'react'
import { Play, Upload, Map as MapIcon, Calendar, Search, ArrowRight } from 'lucide-react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Btn, Card, MicroLabel } from '../design/primitives'
import { getConfig, triggerRun, uploadCsv } from '../api'
import { useAuth } from '../hooks/useAuth'
import { readNotionFromLocalStorage } from '../utils/notionCreds'
import { usd } from '../utils/format'
import type { Config } from '../types'
import type { ScreenProps } from './screen'

type Tab = 'search' | 'csv' | 'sched'

// Rough $/lead anchor — taken from recent runs (run #65: 21 inserted, $7.66
// cost ≈ $0.36/lead). Used only to render the run-preview headline; real cost
// is captured per-step server-side and surfaced in History → Cost.
const COST_PER_LEAD = 0.4

const WATERFALL_STEPS: Array<{ name: string; nominalCost: number }> = [
  { name: 'Google Places',     nominalCost: 0.04 },
  { name: 'Domain recovery',   nominalCost: 0.02 },
  { name: 'Website scrape',    nominalCost: 0.04 },
  { name: 'OpenMart',          nominalCost: 0.08 },
  { name: 'Apollo',            nominalCost: 0.12 },
  { name: 'Hunter',            nominalCost: 0.08 },
  { name: 'Sixtyfour',         nominalCost: 0.18 },
  { name: 'FullEnrich',        nominalCost: 0.22 },
  { name: 'Claude failsafe',   nominalCost: 0.04 },
]

export function NewRunScreen({ goto, route }: ScreenProps) {
  const { user } = useAuth()
  const initialTab = (route.params?.newTab as Tab) || 'search'
  const [tab, setTab] = useState<Tab>(initialTab)
  const [config, setConfig] = useState<Config | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [triggering, setTriggering] = useState(false)
  const [uploading, setUploading] = useState(false)
  const fileInputRef = useRef<HTMLInputElement>(null)

  useEffect(() => {
    let cancelled = false
    getConfig()
      .then((c) => { if (!cancelled) setConfig(c) })
      .catch((e: unknown) => { if (!cancelled) setError(e instanceof Error ? e.message : 'Failed to load config') })
    return () => { cancelled = true }
  }, [])

  async function handleStartRun() {
    setTriggering(true)
    setError(null)
    try {
      const creds = user ? readNotionFromLocalStorage(user.id) : {}
      await triggerRun(creds)
      goto('live')
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to start run')
    } finally {
      setTriggering(false)
    }
  }

  async function handleCsvUpload(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0]
    if (!file) return
    setUploading(true)
    setError(null)
    try {
      const creds = user ? readNotionFromLocalStorage(user.id) : {}
      const result = await uploadCsv(file, creds)
      if (result.run_id == null) {
        // CSV produced no new leads — surface result, stay put.
        setError(result.message || `Imported ${result.inserted}, skipped ${result.skipped}. No new leads to enrich.`)
        return
      }
      goto('live')
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'CSV upload failed')
    } finally {
      setUploading(false)
      if (fileInputRef.current) fileInputRef.current.value = ''
    }
  }

  const maxLeads = config?.max_leads_per_run ?? 0
  const estimatedCost = maxLeads * COST_PER_LEAD
  const queryCount = (config?.industries.length ?? 0) * (config?.cities.length ?? 0)

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb="Sourcing › New run"
        title="New sourcing run"
        actions={
          <>
            <Btn onClick={() => goto('config')}>Edit settings</Btn>
            <Btn
              primary
              icon={<Play size={12} />}
              disabled={triggering || !config}
              onClick={handleStartRun}
            >
              {triggering ? 'Starting…' : 'Start run'}
            </Btn>
          </>
        }
      />

      {error && (
        <div role="alert" style={{ margin: '16px 24px 0', padding: 12, background: theme.redSoft, border: `1px solid ${theme.red}44`, borderRadius: 6, color: theme.red, fontSize: 12.5 }}>
          {error}
        </div>
      )}

      <div
        style={{
          flex: 1,
          padding: '20px 24px',
          overflow: 'auto',
          display: 'grid',
          gridTemplateColumns: '1.4fr 1fr',
          gap: 20,
          minHeight: 0,
        }}
      >
        {/* Left column */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: 18, minHeight: 0 }}>
          <Tabs value={tab} onChange={setTab} />

          {tab === 'search' && (
            <SearchTab config={config} onEditSettings={() => goto('config')} />
          )}

          {tab === 'csv' && (
            <Card title="CSV upload" subtitle="Auto-maps columns">
              <input
                ref={fileInputRef}
                type="file"
                accept=".csv"
                onChange={handleCsvUpload}
                style={{ display: 'none' }}
                aria-label="Upload CSV"
              />
              <button
                type="button"
                onClick={() => fileInputRef.current?.click()}
                disabled={uploading}
                style={{
                  width: '100%',
                  border: `1px dashed ${theme.accent}66`,
                  background: `${theme.accent}0d`,
                  padding: 36,
                  borderRadius: 8,
                  textAlign: 'center',
                  cursor: uploading ? 'wait' : 'pointer',
                  color: theme.text,
                  font: 'inherit',
                }}
              >
                <div style={{ fontSize: 32, color: theme.accent }}>
                  <Upload size={28} />
                </div>
                <div style={{ fontSize: 13, color: theme.text, marginTop: 8, fontWeight: 500 }}>
                  {uploading ? 'Uploading…' : 'Drop a CSV here'}
                </div>
                <div style={{ fontSize: 11.5, color: theme.textMute, marginTop: 4 }}>
                  or click to browse · max 10MB · columns auto-mapped
                </div>
              </button>
              <div style={{ marginTop: 16 }}>
                <MicroLabel>Recent uploads</MicroLabel>
                <div
                  style={{
                    marginTop: 8,
                    padding: 12,
                    background: theme.sub,
                    border: `1px dashed ${theme.line}`,
                    borderRadius: 6,
                    color: theme.textMute,
                    fontSize: 11.5,
                    textAlign: 'center',
                  }}
                >
                  Upload history isn't recorded server-side yet.
                </div>
              </div>
            </Card>
          )}

          {tab === 'sched' && (
            <Card title="Scheduled runs">
              <div
                style={{
                  padding: 16,
                  background: theme.sub,
                  border: `1px dashed ${theme.line}`,
                  borderRadius: 6,
                  color: theme.textMute,
                  fontSize: 12.5,
                  textAlign: 'center',
                }}
              >
                Per-user scheduling isn't wired yet. The pipeline can be triggered
                from cron on the droplet — see Settings → Schedule once that lands.
              </div>
            </Card>
          )}
        </div>

        {/* Right column — Run preview */}
        <div
          style={{
            background: theme.panel,
            border: `1px solid ${theme.line}`,
            borderRadius: 10,
            padding: 18,
            display: 'flex',
            flexDirection: 'column',
            gap: 14,
            overflow: 'auto',
            minHeight: 0,
          }}
        >
          <div>
            <MicroLabel>Run preview</MicroLabel>
            <div style={{ fontSize: 20, fontWeight: 600, marginTop: 6, letterSpacing: -0.4 }}>
              ~{maxLeads.toLocaleString()} leads · ~{usd(estimatedCost)}
            </div>
            <div style={{ fontSize: 12, color: theme.textDim, marginTop: 2 }}>
              {queryCount} queries · est cost is rough
            </div>
          </div>
          <div style={{ height: 1, background: theme.line }} />
          <MicroLabel>Enrichment waterfall</MicroLabel>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 4, overflow: 'auto' }}>
            {WATERFALL_STEPS.map((s, i) => (
              <div
                key={s.name}
                style={{
                  display: 'flex',
                  alignItems: 'center',
                  gap: 10,
                  padding: '5px 8px',
                  background: theme.sub,
                  borderRadius: 5,
                  fontSize: 12,
                }}
              >
                <span
                  aria-hidden="true"
                  style={{
                    width: 16, height: 16, borderRadius: 8, background: theme.bg,
                    color: theme.textDim, fontSize: 10, fontFamily: theme.fontMono,
                    display: 'flex', alignItems: 'center', justifyContent: 'center',
                  }}
                >
                  {i + 1}
                </span>
                <span>{s.name}</span>
                <span style={{ marginLeft: 'auto', color: theme.textMute, fontFamily: theme.fontMono, fontSize: 11 }}>
                  {usd(s.nominalCost, 2)}
                </span>
              </div>
            ))}
          </div>
          <div
            style={{
              marginTop: 'auto',
              padding: 12,
              borderRadius: 8,
              background: theme.accentSoft,
              border: `1px solid ${theme.accent}55`,
              fontSize: 11.5,
              color: theme.text,
              display: 'flex',
              gap: 10,
            }}
          >
            <ArrowRight size={14} color={theme.accent} style={{ flexShrink: 0, marginTop: 1 }} />
            <span>
              Owner contact prioritized. System fields overwrite — rep-owned (Status,
              Next action) never get touched.
            </span>
          </div>
        </div>
      </div>
    </div>
  )
}

// ── Tabs ─────────────────────────────────────────────────────────────────

function Tabs({ value, onChange }: { value: Tab; onChange: (next: Tab) => void }) {
  const items: Array<{ id: Tab; label: string; Icon: typeof Search }> = [
    { id: 'search', label: 'Search',     Icon: Search },
    { id: 'csv',    label: 'CSV upload', Icon: Upload },
    { id: 'sched',  label: 'Scheduled',  Icon: Calendar },
  ]
  return (
    <div
      role="tablist"
      aria-label="New run mode"
      style={{
        display: 'flex',
        gap: 4,
        padding: 3,
        background: theme.sub,
        border: `1px solid ${theme.line}`,
        borderRadius: 7,
        width: 'fit-content',
      }}
    >
      {items.map(({ id, label, Icon }) => {
        const active = value === id
        return (
          <button
            key={id}
            type="button"
            role="tab"
            aria-selected={active}
            onClick={() => onChange(id)}
            style={{
              padding: '5px 12px',
              fontSize: 12.5,
              borderRadius: 5,
              background: active ? theme.bg : 'transparent',
              color: active ? theme.text : theme.textDim,
              fontWeight: active ? 500 : 400,
              border: active ? `1px solid ${theme.line}` : '1px solid transparent',
              cursor: 'pointer',
              display: 'inline-flex',
              alignItems: 'center',
              gap: 6,
              font: 'inherit',
            }}
          >
            <Icon size={12} />
            {label}
          </button>
        )
      })}
    </div>
  )
}

// ── Search tab content ──────────────────────────────────────────────────

function SearchTab({ config, onEditSettings }: { config: Config | null; onEditSettings: () => void }) {
  if (!config) {
    return (
      <Card title="Search settings">
        <div style={{ padding: 16, color: theme.textMute, fontSize: 12.5 }}>Loading…</div>
      </Card>
    )
  }
  return (
    <>
      <Card
        title="Industries"
        subtitle={`${config.industries.length} configured`}
      >
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
          {config.industries.length === 0 ? (
            <span style={{ color: theme.textMute, fontSize: 12.5 }}>
              No industries configured.{' '}
              <button
                type="button"
                onClick={onEditSettings}
                style={{ background: 'transparent', border: 'none', color: theme.accent, cursor: 'pointer', font: 'inherit', padding: 0 }}
              >
                Add some →
              </button>
            </span>
          ) : (
            config.industries.map((c) => (
              <span
                key={c}
                style={{
                  background: theme.accentSoft,
                  color: theme.accentText,
                  padding: '4px 10px',
                  borderRadius: 14,
                  fontSize: 12,
                }}
              >
                {c}
              </span>
            ))
          )}
        </div>
      </Card>

      <Card title="Cities" subtitle={`${config.cities.length} configured`}>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
          {config.cities.length === 0 ? (
            <span style={{ color: theme.textMute, fontSize: 12.5 }}>No cities configured.</span>
          ) : (
            config.cities.map((c) => (
              <span
                key={c}
                style={{
                  background: theme.sub,
                  color: theme.text,
                  padding: '4px 10px',
                  borderRadius: 14,
                  fontSize: 12,
                  display: 'inline-flex',
                  gap: 6,
                  alignItems: 'center',
                  border: `1px solid ${theme.line}`,
                }}
              >
                <MapIcon size={10} color={theme.cyan} />
                {c}
              </span>
            ))
          )}
        </div>
      </Card>

      <Card title="Filters">
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
          <FilterRow label="Min reviews"      value={String(config.min_reviews)} hint="0 – 500" />
          <FilterRow label="Min rating"       value={config.min_rating.toFixed(1)} hint="0.0 – 5.0" />
          <FilterRow label="Max leads / run"  value={String(config.max_leads_per_run)} hint="1 – 500" />
          <FilterRow label="Geo radius (mi)"  value={String(config.geo_radius_miles)} hint="1 – 200" />
        </div>
        <div style={{ marginTop: 12, fontSize: 11.5, color: theme.textMute }}>
          These are your saved settings.{' '}
          <button
            type="button"
            onClick={onEditSettings}
            style={{ background: 'transparent', border: 'none', color: theme.accent, cursor: 'pointer', font: 'inherit', padding: 0 }}
          >
            Edit in Settings →
          </button>
        </div>
      </Card>
    </>
  )
}

function FilterRow({ label, value, hint }: { label: string; value: string; hint: string }) {
  return (
    <div>
      <div style={{ fontSize: 11.5, color: theme.textDim, marginBottom: 5 }}>{label}</div>
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          background: theme.sub,
          border: `1px solid ${theme.line}`,
          borderRadius: 6,
          padding: '7px 10px',
        }}
      >
        <span style={{ fontSize: 13, fontFamily: theme.fontMono, color: theme.text }}>{value}</span>
        <span style={{ fontSize: 10.5, color: theme.textMute }}>{hint}</span>
      </div>
    </div>
  )
}
