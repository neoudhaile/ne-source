// Lead detail.
//
// Fetches GET /api/leads/{id} on mount. The screen is split into two columns
// matching the prototype:
//
//   Main column — system-owned (the pipeline writes these every run):
//     · 4 MiniFacts (Employees / Revenue / Established / Rating)
//     · Owner contact card (Name / Email / Phone / LinkedIn) with a
//       ProviderBadge per field pulled from enrichment_meta[field].source
//     · Company contact card (Website / Phone / Email / Address)
//     · Tier reasoning card
//
//   Right aside — rep-owned (the pipeline NEVER writes these). The Status /
//   Disposition / Last contacted / Next action / Assigned-to fields are not
//   in the smb_leads schema yet; they live in Notion today. The aside renders
//   the right slot so the UI shape is accurate, but each cell shows an empty
//   state pointing at Notion until the workflow-columns migration lands
//   (BACKLOG: in-app leads dashboard).

import { useEffect, useState } from 'react'
import { Mail, Phone, ExternalLink, Globe, ArrowLeft, AlertTriangle } from 'lucide-react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Btn, Card, MicroLabel, MiniFact, ProviderBadge, TierBadge } from '../design/primitives'
import { getLead } from '../api'
import type { DBLead } from '../types'
import { shortDate } from '../utils/format'
import { sourceToProviderName, sourceLabel } from '../utils/sources'
import type { ScreenProps } from './screen'

type LeadMeta = Record<string, { source?: string; provider?: string }>

export function LeadDetailScreen({ route, goto }: ScreenProps) {
  const leadId = Number(route.params?.leadId)
  const [lead, setLead] = useState<DBLead | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    if (!Number.isFinite(leadId)) {
      setError('No lead id in route.')
      return
    }
    let cancelled = false
    getLead(leadId)
      .then((row) => {
        if (cancelled) return
        setLead(row as unknown as DBLead)
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setError(e instanceof Error ? e.message : 'Failed to load lead')
      })
    return () => { cancelled = true }
  }, [leadId])

  if (error) {
    return (
      <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
        <Header
          breadcrumb="CRM › Leads"
          title="Lead detail"
          actions={<Btn icon={<ArrowLeft size={12} />} onClick={() => goto('crm')}>Back to CRM</Btn>}
        />
        <div role="alert" style={{ margin: 24, padding: 12, background: theme.redSoft, border: `1px solid ${theme.red}44`, borderRadius: 6, color: theme.red, fontSize: 12.5 }}>
          {error}
        </div>
      </div>
    )
  }

  if (!lead) {
    return (
      <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
        <Header breadcrumb="CRM › Leads" title="Lead detail" />
        <div style={{ padding: 40, color: theme.textMute, fontSize: 12.5, textAlign: 'center' }}>Loading…</div>
      </div>
    )
  }

  const meta = (lead.enrichment_meta ?? {}) as LeadMeta

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb={
          <span>
            CRM ›{' '}
            <button
              type="button"
              onClick={() => goto('crm')}
              style={{ background: 'transparent', border: 'none', color: theme.accent, cursor: 'pointer', font: 'inherit', padding: 0 }}
            >
              Leads
            </button>{' '}
            › <span>#{lead.id}</span>
          </span>
        }
        title={lead.company || 'Unknown company'}
        subtitle={
          <div style={{ display: 'inline-flex', gap: 8 }}>
            {lead.tier && <TierBadge tier={lead.tier as 'tier_1' | 'tier_2' | 'tier_3'} />}
          </div>
        }
        actions={
          <>
            <Btn icon={<ArrowLeft size={12} />} onClick={() => goto('crm')}>
              Back to CRM
            </Btn>
            {lead.owner_email && (
              <Btn icon={<Mail size={12} />} onClick={() => window.open(`mailto:${lead.owner_email}`)}>
                Email
              </Btn>
            )}
            {lead.owner_phone && (
              <Btn icon={<Phone size={12} />} onClick={() => window.open(`tel:${lead.owner_phone}`)}>
                Call
              </Btn>
            )}
            {lead.google_maps_url && (
              <Btn primary icon={<ExternalLink size={12} />} onClick={() => window.open(lead.google_maps_url!, '_blank')}>
                Open in Maps
              </Btn>
            )}
          </>
        }
      />

      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '1.4fr 1fr', gridTemplateRows: 'minmax(0, 1fr)', minHeight: 0 }}>
        {/* Main column — system-owned */}
        <div style={{ padding: 24, overflow: 'auto', display: 'flex', flexDirection: 'column', gap: 16, minHeight: 0 }}>
          {/* MiniFacts */}
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 10 }}>
            <MiniFact label="Employees"   value={lead.employee_count != null ? String(lead.employee_count) : '—'} />
            <MiniFact label="Revenue"     value={lead.revenue_estimate || '—'} />
            <MiniFact label="Established" value={lead.year_established != null ? String(lead.year_established) : '—'} />
            <MiniFact label="Industry"    value={lead.industry || '—'} />
          </div>

          {/* Owner contact */}
          <Card title="Owner contact" subtitle="Person — never merged with company">
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
              <FieldRow label="Name"     value={lead.owner_name}     source={meta.owner_name?.source} />
              <FieldRow label="Email"    value={lead.owner_email}    source={meta.owner_email?.source} />
              <FieldRow label="Phone"    value={lead.owner_phone}    source={meta.owner_phone?.source} />
              <FieldRow label="LinkedIn" value={lead.owner_linkedin} source={meta.owner_linkedin?.source} wide />
            </div>
          </Card>

          {/* Company contact */}
          <Card title="Company contact">
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
              <FieldRow label="Website" value={(lead as unknown as { website?: string }).website || null} source={(meta as Record<string, { source?: string }>).website?.source} icon={<Globe size={12} />} />
              <FieldRow label="Phone"   value={lead.company_phone} source={(meta as Record<string, { source?: string }>).company_phone?.source} />
              <FieldRow label="Email"   value={lead.company_email} source={(meta as Record<string, { source?: string }>).company_email?.source} />
              <FieldRow label="City"    value={lead.city} source={null} />
            </div>
          </Card>

          {/* Tier reasoning */}
          <Card title="Tier reasoning" subtitle={lead.tier ? `Final: ${formatTier(lead.tier)}` : undefined}>
            <div style={{ fontSize: 12.5, color: theme.text, lineHeight: 1.6 }}>
              {lead.tier_reason || 'No tier reasoning recorded.'}
            </div>
          </Card>
        </div>

        {/* Rep-owned aside */}
        <RepOwnedAside />
      </div>
    </div>
  )
}

// ── Field row ────────────────────────────────────────────────────────────

function FieldRow({
  label,
  value,
  source,
  wide,
  icon,
}: {
  label: string
  value: string | null | undefined
  source?: string | null
  wide?: boolean
  icon?: React.ReactNode
}) {
  const provider = sourceToProviderName(source ?? null)
  const fallback = source && !provider ? sourceLabel(source) : null
  return (
    <div style={{ gridColumn: wide ? '1 / span 2' : 'auto' }} data-field={label.toLowerCase()}>
      <div style={{ fontSize: 11, color: theme.textMute, marginBottom: 3 }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
        {icon && <span style={{ color: theme.textMute, display: 'inline-flex' }}>{icon}</span>}
        <span style={{ fontSize: 12.5, color: value ? theme.text : theme.textMute }}>
          {value || '—'}
        </span>
        {provider && <ProviderBadge name={provider} />}
        {fallback && !provider && (
          <span
            style={{
              fontSize: 10,
              padding: '1px 7px',
              borderRadius: 9,
              background: theme.sub,
              color: theme.textDim,
              border: `1px solid ${theme.line}`,
            }}
          >
            {fallback}
          </span>
        )}
      </div>
    </div>
  )
}

// ── Rep-owned aside ──────────────────────────────────────────────────────

function RepOwnedAside() {
  return (
    <div
      style={{
        borderLeft: `1px solid ${theme.line}`,
        padding: 22,
        overflow: 'auto',
        display: 'flex',
        flexDirection: 'column',
        gap: 14,
        minHeight: 0,
      }}
    >
      <div>
        <MicroLabel>Rep-owned</MicroLabel>
        <div style={{ fontSize: 10.5, color: theme.textMute, marginTop: 3 }}>
          System never overwrites
        </div>
      </div>

      <div
        role="note"
        style={{
          padding: 12,
          background: theme.amberSoft,
          border: `1px solid ${theme.amber}44`,
          borderRadius: 6,
          fontSize: 11.5,
          color: theme.textDim,
          display: 'flex',
          gap: 10,
          alignItems: 'flex-start',
        }}
      >
        <AlertTriangle size={14} color={theme.amber} style={{ flexShrink: 0, marginTop: 1 }} />
        <div>
          Status / Disposition / Last contacted / Next action / Assigned-to live in
          Notion today. Editing them in-app is queued — the workflow-columns migration
          ships in a follow-up.
        </div>
      </div>

      <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
        <RepRow label="Status" />
        <RepRow label="Disposition" />
        <RepRow label="Assigned to" />
        <RepRow label="Last contacted" />
        <RepRow label="Next action" />
      </div>

      <div style={{ height: 1, background: theme.line, margin: '4px 0' }} />
      <MicroLabel>Call log</MicroLabel>
      <div style={{ fontSize: 11.5, color: theme.textMute, padding: '8px 12px', background: theme.sub, border: `1px solid ${theme.line}`, borderRadius: 6 }}>
        Not captured in-app yet.
      </div>
    </div>
  )
}

function RepRow({ label }: { label: string }) {
  return (
    <div
      style={{
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        padding: '7px 10px',
        background: theme.sub,
        border: `1px solid ${theme.line}`,
        borderRadius: 6,
      }}
    >
      <span style={{ fontSize: 11.5, color: theme.textMute }}>{label}</span>
      <span style={{ fontSize: 12, color: theme.textMute, fontStyle: 'italic' }}>—</span>
    </div>
  )
}

// ── Helpers ──────────────────────────────────────────────────────────────

function formatTier(tier: string): string {
  if (tier === 'tier_1') return 'Tier 1'
  if (tier === 'tier_2') return 'Tier 2'
  if (tier === 'tier_3') return 'Tier 3'
  return tier
}

// `shortDate` is imported above and may be re-exported as needed by future
// call-log work. Touch it so the linter doesn't complain about an unused
// import while the call-log is stubbed.
void shortDate
