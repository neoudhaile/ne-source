// Settings — left sub-nav + section dispatcher.
//
// Three groups, seven sub-sections. Four are wired to live data today:
//   · defaults  — /api/config GET/PUT for filter values
//   · sources   — /api/config GET/PUT for industries / cities chip lists
//   · notion    — per-user Notion creds in browser localStorage
//   · providers — read-only summary of the current enrichment waterfall
//
// Three are clearly-labeled stubs whose backends don't exist yet:
//   · webhooks · slack
//   · billing · usdc
//   · team · access
//
// `route.params.tab` deep-links a sub-section (e.g. NewRun's "Edit in
// Settings →" jumps straight to `defaults`).

import { useEffect, useMemo, useState } from 'react'
import {
  LayoutDashboard,
  List,
  Zap,
  Layers,
  Webhook,
  DollarSign,
  Users as UsersIcon,
  Plus,
  Trash2,
  Save,
  Check,
} from 'lucide-react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Btn, MicroLabel } from '../design/primitives'
import { getConfig, updateConfig } from '../api'
import { useAuth } from '../hooks/useAuth'
import {
  readNotionFromLocalStorage,
  writeNotionToLocalStorage,
} from '../utils/notionCreds'
import { usd } from '../utils/format'
import type { Config } from '../types'
import type { ScreenProps } from './screen'

type SectionId =
  | 'defaults'
  | 'sources'
  | 'providers'
  | 'notion'
  | 'webhooks'
  | 'billing'
  | 'team'

const SECTIONS: Array<{
  group: string
  items: Array<{ id: SectionId; label: string; Icon: typeof LayoutDashboard }>
}> = [
  {
    group: 'Pipeline',
    items: [
      { id: 'defaults',  label: 'Defaults',             Icon: LayoutDashboard },
      { id: 'sources',   label: 'Industries · Cities',  Icon: List },
      { id: 'providers', label: 'Enrichment providers', Icon: Zap },
    ],
  },
  {
    group: 'Integrations',
    items: [
      { id: 'notion',    label: 'Notion CRM',     Icon: Layers },
      { id: 'webhooks',  label: 'Webhooks · Slack', Icon: Webhook },
    ],
  },
  {
    group: 'Workspace',
    items: [
      { id: 'billing',   label: 'Billing · USDC',  Icon: DollarSign },
      { id: 'team',      label: 'Team · access',   Icon: UsersIcon },
    ],
  },
]

export function SettingsScreen({ route, goto: _goto }: ScreenProps) {
  const initial = (route.params?.tab as SectionId) || 'defaults'
  const [section, setSection] = useState<SectionId>(initial)

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header breadcrumb="Settings" title="Configuration" />
      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '220px 1fr', gridTemplateRows: 'minmax(0, 1fr)', minHeight: 0 }}>
        <SettingsNav value={section} onChange={setSection} />
        <div style={{ overflow: 'auto', padding: '24px 32px', display: 'flex', flexDirection: 'column', gap: 22, minHeight: 0 }}>
          {section === 'defaults'  && <DefaultsSection />}
          {section === 'sources'   && <SourcesSection />}
          {section === 'providers' && <ProvidersSection />}
          {section === 'notion'    && <NotionSection />}
          {section === 'webhooks'  && <StubSection title="Webhooks · Slack" note="Slack / webhook notifications aren't wired yet. Pipeline events are still surfaced live in the UI." />}
          {section === 'billing'   && <StubSection title="Billing · USDC" note="USDC top-up + transaction history aren't surfaced yet. Run cost is shown per-run in Run history and aggregated on Overview." />}
          {section === 'team'      && <StubSection title="Team · access" note="User management currently happens via scripts/seed_admin.py on the droplet. Onboarding UI is queued — see BACKLOG.md." />}
        </div>
      </div>
    </div>
  )
}

// ── Left sub-nav ────────────────────────────────────────────────────────

function SettingsNav({ value, onChange }: { value: SectionId; onChange: (id: SectionId) => void }) {
  return (
    <div
      style={{
        borderRight: `1px solid ${theme.line}`,
        padding: '20px 12px',
        display: 'flex',
        flexDirection: 'column',
        gap: 18,
        background: theme.bg,
        overflow: 'auto',
        minHeight: 0,
      }}
    >
      {SECTIONS.map((g) => (
        <div key={g.group}>
          <MicroLabel>{g.group}</MicroLabel>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 1, marginTop: 8 }}>
            {g.items.map(({ id, label, Icon }) => {
              const active = value === id
              return (
                <button
                  key={id}
                  type="button"
                  onClick={() => onChange(id)}
                  aria-current={active ? 'page' : undefined}
                  className={active ? '' : 'ns-hov'}
                  style={{
                    display: 'flex',
                    alignItems: 'center',
                    gap: 9,
                    padding: '6px 8px',
                    borderRadius: 5,
                    fontSize: 12.5,
                    cursor: 'pointer',
                    background: active ? theme.hover : 'transparent',
                    color: active ? theme.text : theme.textDim,
                    border: 'none',
                    textAlign: 'left',
                    font: 'inherit',
                    transition: 'background 80ms',
                  }}
                >
                  <span style={{ width: 14, color: active ? theme.accent : theme.textMute, display: 'inline-flex' }}>
                    <Icon size={12} />
                  </span>
                  {label}
                </button>
              )
            })}
          </div>
        </div>
      ))}
    </div>
  )
}

// ── Section header / card primitives ────────────────────────────────────

function SectionHeader({ title, subtitle }: { title: string; subtitle?: string }) {
  return (
    <div>
      <h2 style={{ margin: 0, fontSize: 18, fontWeight: 600, letterSpacing: -0.4, lineHeight: 1.2 }}>
        {title}
      </h2>
      {subtitle && <div style={{ fontSize: 12.5, color: theme.textDim, marginTop: 3 }}>{subtitle}</div>}
    </div>
  )
}

function SettingCard({ title, subtitle, children, padding = 18 }: { title?: string; subtitle?: string; children: React.ReactNode; padding?: number | string }) {
  return (
    <div style={{ background: theme.panel, border: `1px solid ${theme.line}`, borderRadius: 10, overflow: 'hidden' }}>
      {(title || subtitle) && (
        <div style={{ padding: '14px 18px', borderBottom: `1px solid ${theme.line}` }}>
          {title && <div style={{ fontSize: 13.5, fontWeight: 600 }}>{title}</div>}
          {subtitle && <div style={{ fontSize: 11.5, color: theme.textMute, marginTop: 2 }}>{subtitle}</div>}
        </div>
      )}
      <div style={{ padding }}>{children}</div>
    </div>
  )
}

// ── Defaults ────────────────────────────────────────────────────────────

function DefaultsSection() {
  const { config, setConfig, error, saving, saved, save } = useConfigForm()
  if (!config) return <SectionLoading />

  return (
    <>
      <SectionHeader title="Pipeline defaults" subtitle="Applied to every new search-driven run." />
      <SaveBar onSave={save} saving={saving} saved={saved} />
      {error && <AlertBanner message={error} />}
      <SettingCard title="Run filters" subtitle="Thresholds for the search pipeline.">
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 14 }}>
          <NumberInput
            label="Min reviews"
            value={config.min_reviews}
            onChange={(v) => setConfig({ ...config, min_reviews: v })}
            step={1}
            min={0}
            max={500}
            hint="0 – 500"
          />
          <NumberInput
            label="Min rating"
            value={config.min_rating}
            onChange={(v) => setConfig({ ...config, min_rating: v })}
            step={0.1}
            min={0}
            max={5}
            hint="0.0 – 5.0"
          />
          <NumberInput
            label="Geo radius (mi)"
            value={config.geo_radius_miles}
            onChange={(v) => setConfig({ ...config, geo_radius_miles: v })}
            step={1}
            min={1}
            max={200}
            hint="1 – 200"
          />
          <NumberInput
            label="Max leads / run"
            value={config.max_leads_per_run}
            onChange={(v) => setConfig({ ...config, max_leads_per_run: v })}
            step={1}
            min={1}
            max={500}
            hint="1 – 500"
          />
        </div>
      </SettingCard>
    </>
  )
}

// ── Sources (industries + cities) ───────────────────────────────────────

function SourcesSection() {
  const { config, setConfig, error, saving, saved, save } = useConfigForm()
  const [indDraft, setIndDraft] = useState('')
  const [cityDraft, setCityDraft] = useState('')
  if (!config) return <SectionLoading />

  return (
    <>
      <SectionHeader title="Industries & cities" subtitle="Used to build the search query grid for new runs." />
      <SaveBar onSave={save} saving={saving} saved={saved} />
      {error && <AlertBanner message={error} />}

      <SettingCard title="Industries" subtitle={`${config.industries.length} configured`}>
        <ChipList
          items={config.industries}
          onRemove={(i) => setConfig({ ...config, industries: config.industries.filter((x) => x !== i) })}
        />
        <AddInput
          value={indDraft}
          onChange={setIndDraft}
          placeholder="Add industry…"
          onAdd={() => {
            const v = indDraft.trim()
            if (v && !config.industries.includes(v)) {
              setConfig({ ...config, industries: [...config.industries, v] })
            }
            setIndDraft('')
          }}
        />
      </SettingCard>

      <SettingCard title="Cities · SoCal" subtitle={`${config.cities.length} configured`}>
        <ChipList
          items={config.cities}
          onRemove={(c) => setConfig({ ...config, cities: config.cities.filter((x) => x !== c) })}
          accent="city"
        />
        <AddInput
          value={cityDraft}
          onChange={setCityDraft}
          placeholder="Add city (e.g. Pasadena, CA)…"
          onAdd={() => {
            const v = cityDraft.trim()
            if (v && !config.cities.includes(v)) {
              setConfig({ ...config, cities: [...config.cities, v] })
            }
            setCityDraft('')
          }}
        />
      </SettingCard>
    </>
  )
}

// ── Providers (read-only) ───────────────────────────────────────────────

const WATERFALL_ROWS = [
  { name: 'Google Places',  kind: 'Discovery + maps',         cost: 0.04 },
  { name: 'Domain recovery', kind: 'Website lookup',           cost: 0.02 },
  { name: 'Website scrape', kind: 'Direct + Zyte fallback',   cost: 0.04 },
  { name: 'OpenMart',       kind: 'Ownership signals',         cost: 0.08 },
  { name: 'Apollo',         kind: 'Owner contact',             cost: 0.12 },
  { name: 'Hunter',         kind: 'Email verification',        cost: 0.08 },
  { name: 'Sixtyfour',      kind: 'Owner contact fallback',    cost: 0.18 },
  { name: 'FullEnrich',     kind: 'Revenue + firmographics',   cost: 0.22 },
  { name: 'Claude failsafe', kind: 'Non-contact field inference', cost: 0.04 },
]

function ProvidersSection() {
  return (
    <>
      <SectionHeader
        title="Enrichment providers"
        subtitle="Each step only fills empty fields. Order is fixed in pipeline/enrichment.py; the add/reorder UI ships in a follow-up."
      />
      <SettingCard title="Waterfall order" padding={0}>
        {WATERFALL_ROWS.map((p, i) => (
          <div
            key={p.name}
            style={{
              display: 'grid',
              gridTemplateColumns: '30px 1.4fr 1fr 80px',
              padding: '12px 16px',
              borderBottom: i < WATERFALL_ROWS.length - 1 ? `1px solid ${theme.lineSoft}` : 'none',
              alignItems: 'center',
              gap: 12,
              fontSize: 12.5,
            }}
          >
            <span style={{ fontFamily: theme.fontMono, color: theme.textMute }}>{String(i + 1).padStart(2, '0')}</span>
            <span style={{ fontWeight: 500 }}>{p.name}</span>
            <span style={{ color: theme.textDim, fontSize: 12 }}>{p.kind}</span>
            <span style={{ color: theme.amber, fontFamily: theme.fontMono, fontSize: 11.5, textAlign: 'right' }}>
              {usd(p.cost, 2)} / call
            </span>
          </div>
        ))}
      </SettingCard>
    </>
  )
}

// ── Notion (browser localStorage) ───────────────────────────────────────

function NotionSection() {
  const { user } = useAuth()
  const userId = user?.id ?? 0
  const initial = useMemo(() => readNotionFromLocalStorage(userId), [userId])
  const [apiKey, setApiKey] = useState(initial.notion_api_key ?? '')
  const [dbId, setDbId] = useState(initial.notion_database_id ?? '')
  const [show, setShow] = useState(false)
  const [saved, setSaved] = useState(false)

  function save() {
    writeNotionToLocalStorage(userId, { notion_api_key: apiKey, notion_database_id: dbId })
    setSaved(true)
    window.setTimeout(() => setSaved(false), 1600)
  }

  return (
    <>
      <SectionHeader
        title="Notion CRM"
        subtitle="Per-user creds live ONLY in this browser. They travel only in the run-trigger request body and are never persisted server-side."
      />
      <SaveBar onSave={save} saved={saved} />
      <SettingCard title="Connection" subtitle="Each new run uses these creds to push enriched leads to your Notion database.">
        <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, background: theme.sub, borderRadius: 6, padding: '8px 10px', border: `1px solid ${theme.line}` }}>
            <span style={{ fontSize: 12, color: theme.textDim, width: 90 }}>API key</span>
            <input
              type={show ? 'text' : 'password'}
              value={apiKey}
              onChange={(e) => setApiKey(e.target.value)}
              placeholder="secret_…"
              autoComplete="off"
              spellCheck={false}
              aria-label="Notion API key"
              style={{
                flex: 1,
                background: theme.bg,
                border: `1px solid ${theme.line}`,
                borderRadius: 5,
                padding: '5px 10px',
                color: theme.text,
                fontSize: 12.5,
                fontFamily: theme.fontMono,
                outline: 'none',
              }}
            />
            <button
              type="button"
              onClick={() => setShow((s) => !s)}
              style={{ background: 'transparent', border: 'none', color: theme.textMute, cursor: 'pointer', fontSize: 11.5, padding: 4, font: 'inherit' }}
            >
              {show ? 'hide' : 'show'}
            </button>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, background: theme.sub, borderRadius: 6, padding: '8px 10px', border: `1px solid ${theme.line}` }}>
            <span style={{ fontSize: 12, color: theme.textDim, width: 90 }}>Database ID</span>
            <input
              type="text"
              value={dbId}
              onChange={(e) => setDbId(e.target.value)}
              placeholder="32-char Notion database ID"
              autoComplete="off"
              spellCheck={false}
              aria-label="Notion database id"
              style={{
                flex: 1,
                background: theme.bg,
                border: `1px solid ${theme.line}`,
                borderRadius: 5,
                padding: '5px 10px',
                color: theme.text,
                fontSize: 12.5,
                fontFamily: theme.fontMono,
                outline: 'none',
              }}
            />
          </div>
          <div style={{ fontSize: 11.5, color: theme.textMute, marginTop: 4 }}>
            Need a database? Run <code style={{ color: theme.textDim }}>scripts/create_notion_database.py</code> with your key.
          </div>
        </div>
      </SettingCard>
    </>
  )
}

// ── Stub section ────────────────────────────────────────────────────────

function StubSection({ title, note }: { title: string; note: string }) {
  return (
    <>
      <SectionHeader title={title} subtitle="Not yet wired." />
      <div
        style={{
          padding: 24,
          background: theme.sub,
          border: `1px dashed ${theme.line}`,
          borderRadius: 8,
          color: theme.textDim,
          fontSize: 12.5,
        }}
      >
        {note}
      </div>
    </>
  )
}

// ── Form bits ───────────────────────────────────────────────────────────

function SectionLoading() {
  return <div style={{ padding: 40, color: theme.textMute, fontSize: 12.5 }}>Loading…</div>
}

function SaveBar({ onSave, saving, saved }: { onSave: () => void; saving?: boolean; saved?: boolean }) {
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 10, justifyContent: 'flex-end' }}>
      {saved && (
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5, fontSize: 11.5, color: theme.green }}>
          <Check size={12} /> Saved
        </span>
      )}
      <Btn primary icon={<Save size={12} />} onClick={onSave} disabled={saving}>
        {saving ? 'Saving…' : 'Save changes'}
      </Btn>
    </div>
  )
}

function AlertBanner({ message }: { message: string }) {
  return (
    <div
      role="alert"
      style={{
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

function NumberInput({
  label, value, onChange, step, min, max, hint,
}: {
  label: string
  value: number
  onChange: (v: number) => void
  step?: number
  min?: number
  max?: number
  hint?: string
}) {
  return (
    <div>
      <div style={{ fontSize: 11.5, color: theme.textDim, marginBottom: 5 }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', background: theme.sub, border: `1px solid ${theme.line}`, borderRadius: 6, padding: '6px 10px' }}>
        <input
          type="number"
          value={value}
          step={step}
          min={min}
          max={max}
          onChange={(e) => onChange(parseFloat(e.target.value))}
          aria-label={label}
          style={{
            flex: 1,
            background: 'transparent',
            border: 'none',
            outline: 'none',
            color: theme.text,
            fontSize: 13,
            fontFamily: theme.fontMono,
          }}
        />
        {hint && <span style={{ fontSize: 10.5, color: theme.textMute, marginLeft: 8 }}>{hint}</span>}
      </div>
    </div>
  )
}

function ChipList({
  items,
  onRemove,
  accent,
}: {
  items: string[]
  onRemove: (item: string) => void
  accent?: 'city'
}) {
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
      {items.length === 0 && (
        <span style={{ color: theme.textMute, fontSize: 12.5 }}>None configured.</span>
      )}
      {items.map((c) => (
        <span
          key={c}
          style={{
            background: theme.sub,
            color: theme.text,
            border: `1px solid ${theme.line}`,
            padding: '4px 10px',
            borderRadius: 14,
            fontSize: 12,
            display: 'inline-flex',
            gap: 6,
            alignItems: 'center',
          }}
        >
          {accent === 'city' && <span style={{ color: theme.cyan, fontSize: 10 }}>📍</span>}
          {c}
          <button
            type="button"
            aria-label={`Remove ${c}`}
            onClick={() => onRemove(c)}
            style={{ background: 'transparent', border: 'none', color: theme.textMute, cursor: 'pointer', padding: 0, display: 'inline-flex', alignItems: 'center' }}
          >
            <Trash2 size={11} />
          </button>
        </span>
      ))}
    </div>
  )
}

function AddInput({
  value,
  onChange,
  onAdd,
  placeholder,
}: {
  value: string
  onChange: (v: string) => void
  onAdd: () => void
  placeholder: string
}) {
  return (
    <div style={{ marginTop: 12, display: 'flex', gap: 8 }}>
      <input
        value={value}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={(e) => { if (e.key === 'Enter') onAdd() }}
        placeholder={placeholder}
        aria-label={placeholder}
        style={{
          flex: 1,
          background: theme.sub,
          border: `1px solid ${theme.line}`,
          borderRadius: 6,
          padding: '7px 12px',
          color: theme.text,
          fontSize: 13,
          fontFamily: 'inherit',
          outline: 'none',
        }}
      />
      <Btn icon={<Plus size={12} />} onClick={onAdd}>Add</Btn>
    </div>
  )
}

// ── Config form state ───────────────────────────────────────────────────

function useConfigForm() {
  const [config, setConfig] = useState<Config | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [saving, setSaving] = useState(false)
  const [saved, setSaved] = useState(false)

  useEffect(() => {
    let cancelled = false
    getConfig()
      .then((c) => { if (!cancelled) setConfig(c) })
      .catch((e: unknown) => { if (!cancelled) setError(e instanceof Error ? e.message : 'Failed to load config') })
    return () => { cancelled = true }
  }, [])

  async function save() {
    if (!config) return
    setSaving(true)
    setError(null)
    try {
      const next = await updateConfig({
        industries: config.industries,
        cities: config.cities,
        min_reviews: config.min_reviews,
        min_rating: config.min_rating,
        geo_radius_miles: config.geo_radius_miles,
        max_leads_per_run: config.max_leads_per_run,
      })
      setConfig(next)
      setSaved(true)
      window.setTimeout(() => setSaved(false), 1600)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to save config')
    } finally {
      setSaving(false)
    }
  }

  return { config, setConfig, error, saving, saved, save }
}
