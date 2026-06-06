// CRM — the table reps work out of.
//
// Loads /api/leads in pages of CRM_PAGE_SIZE. Filter chips switch on Tier
// (system-owned, real data). The prototype's Hot / Qualified / Contacted
// / Nurture / New / DQ chips depend on rep-owned columns that don't exist
// in smb_leads yet; this screen surfaces a single "Status (Notion)" column
// per row with an em-dash + Notion-link badge, matching the LeadDetail
// rep-owned disclaimer. When the workflow-columns migration lands those
// chips come back driven by real data.

import { useEffect, useMemo, useState } from 'react'
import { Search, Plus, ExternalLink } from 'lucide-react'
import { theme } from '../theme'
import { Header } from '../design/Header'
import { Btn, TierBadge } from '../design/primitives'
import { getLeads } from '../api'
import type { DBLead } from '../types'
import type { ScreenProps } from './screen'

const CRM_PAGE_SIZE = 200

type TierFilter = 'all' | 'tier_1' | 'tier_2' | 'tier_3'

const TIER_FILTERS: Array<{ id: TierFilter; label: string }> = [
  { id: 'all',    label: 'All' },
  { id: 'tier_1', label: 'Tier 1' },
  { id: 'tier_2', label: 'Tier 2' },
  { id: 'tier_3', label: 'Tier 3' },
]

export function CrmScreen({ goto }: ScreenProps) {
  const [leads, setLeads] = useState<DBLead[]>([])
  const [loading, setLoading] = useState(true)
  const [loadingMore, setLoadingMore] = useState(false)
  const [hasMore, setHasMore] = useState(true)
  const [filter, setFilter] = useState<TierFilter>('all')
  const [search, setSearch] = useState('')
  const [error, setError] = useState<string | null>(null)

  // Initial load.
  useEffect(() => {
    let cancelled = false
    setLoading(true)
    getLeads(CRM_PAGE_SIZE, 0)
      .then((rows) => {
        if (cancelled) return
        setLeads(rows as unknown as DBLead[])
        setHasMore(rows.length === CRM_PAGE_SIZE)
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setError(e instanceof Error ? e.message : 'Failed to load leads')
      })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
  }, [])

  async function loadMore() {
    setLoadingMore(true)
    try {
      const more = await getLeads(CRM_PAGE_SIZE, leads.length)
      setLeads((prev) => [...prev, ...(more as unknown as DBLead[])])
      setHasMore(more.length === CRM_PAGE_SIZE)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to load more leads')
    } finally {
      setLoadingMore(false)
    }
  }

  const counts = useMemo(() => {
    const c: Record<TierFilter, number> = { all: leads.length, tier_1: 0, tier_2: 0, tier_3: 0 }
    for (const l of leads) {
      if (l.tier === 'tier_1') c.tier_1 += 1
      else if (l.tier === 'tier_2') c.tier_2 += 1
      else if (l.tier === 'tier_3') c.tier_3 += 1
    }
    return c
  }, [leads])

  const filtered = useMemo(() => {
    let rows = filter === 'all' ? leads : leads.filter((l) => l.tier === filter)
    const q = search.trim().toLowerCase()
    if (q) {
      rows = rows.filter((l) =>
        (l.company || '').toLowerCase().includes(q) ||
        (l.owner_name || '').toLowerCase().includes(q) ||
        (l.industry || '').toLowerCase().includes(q) ||
        (l.city || '').toLowerCase().includes(q),
      )
    }
    return rows
  }, [leads, filter, search])

  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, minHeight: 0 }}>
      <Header
        breadcrumb="CRM"
        title="Leads"
        subtitle={
          <span style={{ fontSize: 11.5, color: theme.textMute, background: theme.sub, padding: '2px 8px', borderRadius: 4 }}>
            {filtered.length} of {leads.length}
          </span>
        }
        actions={
          <>
            <Btn icon={<Plus size={12} />} onClick={() => goto('new', { newTab: 'csv' })}>
              Add via CSV
            </Btn>
            <Btn primary onClick={() => goto('new')}>New run</Btn>
          </>
        }
      />

      {error && (
        <div role="alert" style={{ margin: '16px 24px 0', padding: 12, background: theme.redSoft, border: `1px solid ${theme.red}44`, borderRadius: 6, color: theme.red, fontSize: 12.5 }}>
          {error}
        </div>
      )}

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
          aria-label="Tier filter"
          style={{
            display: 'flex',
            gap: 3,
            padding: 3,
            background: theme.sub,
            border: `1px solid ${theme.line}`,
            borderRadius: 7,
          }}
        >
          {TIER_FILTERS.map(({ id, label }) => {
            const active = filter === id
            return (
              <button
                key={id}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => setFilter(id)}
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
                {label} <span style={{ color: theme.textMute, fontSize: 10.5 }}>{counts[id]}</span>
              </button>
            )
          })}
        </div>
        <div style={{ marginLeft: 'auto', display: 'flex', gap: 8, alignItems: 'center' }}>
          <div
            style={{
              background: theme.sub,
              border: `1px solid ${theme.line}`,
              borderRadius: 6,
              padding: '5px 10px',
              display: 'flex',
              alignItems: 'center',
              gap: 6,
            }}
          >
            <Search size={12} color={theme.textMute} />
            <input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search company / owner / industry / city"
              aria-label="Search leads"
              style={{
                background: 'transparent',
                border: 'none',
                outline: 'none',
                color: theme.text,
                fontSize: 12,
                fontFamily: 'inherit',
                width: 260,
              }}
            />
          </div>
        </div>
      </div>

      {/* Table */}
      <div style={{ flex: 1, overflow: 'auto', minHeight: 0 }}>
        {loading ? (
          <div style={{ padding: 40, textAlign: 'center', color: theme.textMute, fontSize: 12.5 }}>Loading leads…</div>
        ) : filtered.length === 0 ? (
          <div style={{ padding: 40, textAlign: 'center', color: theme.textMute, fontSize: 12.5 }}>
            No leads match.
          </div>
        ) : (
          <>
            <HeaderRow />
            {filtered.map((l) => (
              <DataRow key={l.id} lead={l} onClick={() => goto('detail', { leadId: l.id })} />
            ))}
            {hasMore && (
              <div style={{ padding: 16, textAlign: 'center', borderTop: `1px solid ${theme.lineSoft}` }}>
                <Btn onClick={loadMore} disabled={loadingMore}>
                  {loadingMore ? 'Loading…' : `Load more (${leads.length} loaded)`}
                </Btn>
              </div>
            )}
          </>
        )}
      </div>
    </div>
  )
}

// ── Table rows ──────────────────────────────────────────────────────────

const GRID =
  '1.4fr 1fr 50px 1fr 1.1fr 1.1fr 80px 0.9fr'

function HeaderRow() {
  return (
    <div
      style={{
        display: 'grid',
        gridTemplateColumns: GRID,
        gap: 12,
        padding: '10px 24px',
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
      <span>Industry · City</span>
      <span>Tier</span>
      <span>Owner</span>
      <span>Phone</span>
      <span>Email</span>
      <span>Revenue</span>
      <span>Status</span>
    </div>
  )
}

function DataRow({ lead, onClick }: { lead: DBLead; onClick: () => void }) {
  return (
    <div
      className="ns-row"
      onClick={onClick}
      data-leadid={lead.id}
      style={{
        display: 'grid',
        gridTemplateColumns: GRID,
        gap: 12,
        padding: '10px 24px',
        borderBottom: `1px solid ${theme.lineSoft}`,
        alignItems: 'center',
        fontSize: 12.5,
        cursor: 'pointer',
      }}
    >
      <Cell>{lead.company || '—'}</Cell>
      <Cell muted>
        {(lead.industry || '—')}{lead.city ? ` · ${lead.city}` : ''}
      </Cell>
      <span>{lead.tier ? <TierBadge tier={lead.tier as 'tier_1' | 'tier_2' | 'tier_3'} /> : <span style={{ color: theme.textMute }}>—</span>}</span>
      <Cell>{lead.owner_name || '—'}</Cell>
      <Cell mono>{lead.owner_phone || '—'}</Cell>
      <Cell muted small>{lead.owner_email || '—'}</Cell>
      <Cell mono small>{lead.revenue_estimate || '—'}</Cell>
      <NotionStatusCell />
    </div>
  )
}

function Cell({
  children,
  muted,
  mono,
  small,
}: {
  children: React.ReactNode
  muted?: boolean
  mono?: boolean
  small?: boolean
}) {
  return (
    <span
      style={{
        color: muted ? theme.textDim : theme.text,
        fontFamily: mono ? theme.fontMono : 'inherit',
        fontSize: small ? 11.5 : 'inherit',
        overflow: 'hidden',
        textOverflow: 'ellipsis',
        whiteSpace: 'nowrap',
      }}
    >
      {children}
    </span>
  )
}

function NotionStatusCell() {
  return (
    <span
      title="Status is managed in Notion until the in-app workflow-columns migration ships."
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 5,
        fontSize: 11,
        color: theme.textMute,
        background: theme.sub,
        padding: '2px 8px',
        borderRadius: 4,
        border: `1px solid ${theme.line}`,
        justifySelf: 'start',
      }}
    >
      <ExternalLink size={10} />
      Notion
    </span>
  )
}
