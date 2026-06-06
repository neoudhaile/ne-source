// Helpers for the LiveRunScreen — pure functions over PipelineEvent[].
//
// All exports are deterministic over inputs so they can be unit-tested
// independently of the screen / WebSocket plumbing.

import type { PipelineEvent } from '../types'
import type { FeedEvent, FeedKind } from '../design/primitives'

// ── Stage mapping ─────────────────────────────────────────────────────────
// Maps the latest event to a 0-based index into PIPELINE_STAGES =
//   [source, normalize, tier, enrich, recover, verify, export]
// -1 = not started, 7 = all stages done.
//
// Normalize and Verify don't have dedicated event types in the backend
// emitter today — the screen displays them in the DAG but they pass-through
// (i.e. show as "done" once the next stage activates).

const STAGE_SOURCE = 0
const STAGE_TIER = 2
const STAGE_ENRICH = 3
const STAGE_RECOVER = 4
const STAGE_EXPORT = 6
const STAGE_DONE = 7

export function activeStageFromEvents(events: PipelineEvent[]): number {
  let stage = -1
  for (const e of events) {
    switch (e.type) {
      case 'start':
      case 'search':
      case 'results':
      case 'geo':
      case 'normalizing':
      case 'inserting':
      case 'insert':
      case 'skip_dupe':
      case 'progress':
      case 'search_capped':
      case 'csv_imported':
        if (stage < STAGE_SOURCE) stage = STAGE_SOURCE
        break
      case 'tier_start':
      case 'tier_lead':
      case 'tier_skip':
      case 'lead_removed':
      case 'tier_done':
        if (stage < STAGE_TIER) stage = STAGE_TIER
        break
      case 'enrich_start':
      case 'enrich_lead':
      case 'enrich_step_start':
      case 'enrich_step_done':
      case 'enrich_step_skip':
      case 'enrich_step_error':
      case 'enrich_done':
      case 'enrich_error':
        if (stage < STAGE_ENRICH) stage = STAGE_ENRICH
        // Bump to Recover when a domain/scrape step fires inside enrich.
        if (e.type === 'enrich_step_start' && /domain recovery|website scrape/i.test(e.step || '')) {
          if (stage < STAGE_RECOVER) stage = STAGE_RECOVER
        }
        break
      case 'export_start':
      case 'export_lead':
      case 'export_skip':
      case 'export_done':
      case 'export_error':
        if (stage < STAGE_EXPORT) stage = STAGE_EXPORT
        break
      case 'done':
        stage = STAGE_DONE
        break
    }
  }
  return stage
}

// ── Stage counts ─────────────────────────────────────────────────────────
// Numbers under each stage circle. Derived from running totals seen so far.

export function stageCounts(events: PipelineEvent[]): number[] {
  const counts = [0, 0, 0, 0, 0, 0, 0]
  let inserted = 0
  let tieredKept = 0
  let enrichedDone = 0
  let exported = 0
  for (const e of events) {
    if (e.type === 'insert' && e.lead_id != null) inserted += 1
    if (e.type === 'tier_lead' && e.tier && e.tier !== 'hard_remove') tieredKept += 1
    if (e.type === 'enrich_lead') enrichedDone += 1
    if (e.type === 'export_lead') exported += 1
  }
  counts[0] = inserted
  counts[1] = inserted
  counts[2] = tieredKept
  counts[3] = enrichedDone
  counts[4] = enrichedDone
  counts[5] = enrichedDone
  counts[6] = exported
  return counts
}

// ── Event → FeedCard ─────────────────────────────────────────────────────
// Converts a PipelineEvent to a FeedCard shape. Returns null for noisy
// internal events the activity feed shouldn't render.

const KIND_BY_TYPE: Record<string, FeedKind> = {
  start: 'info',
  csv_imported: 'info',
  enrich_start: 'info',
  export_start: 'info',
  tier_start: 'info',
  paused: 'warn',
  resumed: 'info',
  insufficient_funds: 'warn',
  done: 'success',
  enrich_done: 'success',
  tier_done: 'success',
  export_done: 'success',
  insert: 'success',
  tier_lead: 'lead',
  lead_removed: 'warn',
  enrich_lead: 'lead',
  export_lead: 'lead',
  enrich_step_done: 'verbose',
  enrich_step_start: 'verbose',
  enrich_step_skip: 'verbose',
  search: 'verbose',
  results: 'verbose',
  progress: 'verbose',
  skip_dupe: 'verbose',
  error: 'error',
  enrich_error: 'error',
  export_error: 'error',
  enrich_step_error: 'error',
}

const HIDE_TYPES = new Set(['normalizing', 'inserting', 'geo'])

export function eventToFeed(e: PipelineEvent): FeedEvent | null {
  if (HIDE_TYPES.has(e.type)) return null
  const kind = KIND_BY_TYPE[e.type] ?? 'verbose'
  const msg = formatEventMessage(e)
  if (!msg) return null
  return { kind, msg }
}

function formatEventMessage(e: PipelineEvent): string {
  switch (e.type) {
    case 'start':
      return e.industries?.[0] === 'csv_import'
        ? 'CSV import pipeline started'
        : `Pipeline started — ${e.industries?.length ?? 0} industries × ${e.cities?.length ?? 0} cities`
    case 'csv_imported':
      return `CSV import ready — ${e.count ?? 0} leads queued`
    case 'tier_start':
      return `Tiering ${e.count ?? 0} leads…`
    case 'tier_lead':
      return `${e.company ?? 'lead'} → ${tierLabel(e.tier)}${e.tier_reason ? ` · ${e.tier_reason}` : ''}`
    case 'lead_removed':
      return `Removed ${e.company ?? 'lead'}${e.tier_reason ? ` · ${e.tier_reason}` : ''}`
    case 'tier_done':
      return `Tiering complete — ${e.kept ?? 0} kept, ${e.removed ?? 0} removed`
    case 'search':
      return `Searching: ${e.query ?? '?'} in ${e.city ?? '?'} (${e.index ?? 0}/${e.total ?? 0})`
    case 'results':
      return `Found ${e.count ?? 0} results`
    case 'insert':
      return `+ ${e.company ?? 'lead'}${e.distance_miles != null ? ` — ${e.distance_miles} mi` : ''}`
    case 'skip_dupe':
      return `~ ${e.company ?? 'lead'} — duplicate`
    case 'progress':
      return `Batch done (${e.index ?? 0}/${e.total ?? 0})`
    case 'enrich_start':
      return `Enriching ${e.count ?? 0} leads…`
    case 'enrich_step_start':
      return `⟳ ${e.company ?? 'lead'} → ${e.step ?? '?'}`
    case 'enrich_step_done':
      return `✓ ${e.company ?? 'lead'} → ${e.step ?? '?'} (${e.elapsed ?? 0}s, $${(e.cost ?? 0).toFixed(3)})${(e.fields_filled || []).length ? ' — ' + (e.fields_filled || []).join(', ') : ''}`
    case 'enrich_step_skip':
      return `· ${e.company ?? 'lead'} → ${e.step ?? '?'}${e.detail ? ` — ${e.detail}` : ''}`
    case 'enrich_step_error':
      return `✗ ${e.company ?? 'lead'} → ${e.step ?? '?'}: ${e.error ?? 'error'}`
    case 'enrich_lead':
      return `Enriched ${e.company ?? 'lead'} (${e.index ?? 0}/${e.total ?? 0})`
    case 'enrich_done':
      return e.message || `Enrichment complete — ${e.count ?? 0} leads`
    case 'export_start':
      return `Exporting ${e.count ?? 0} leads to Notion…`
    case 'export_lead':
      return `Exported ${e.company ?? 'lead'} (${e.index ?? 0}/${e.total ?? 0})`
    case 'export_skip':
      return `Skipped ${e.company ?? 'lead'}${e.reason ? ` · ${e.reason}` : ''}`
    case 'export_done':
      return `Notion export complete — ${e.exported ?? 0} exported, ${e.skipped ?? 0} skipped, ${e.errors ?? 0} errors`
    case 'export_error':
      return `Notion export error: ${e.error ?? e.message ?? '?'}`
    case 'paused':
      return 'Run paused'
    case 'resumed':
      return 'Run resumed'
    case 'insufficient_funds':
      return e.message ?? 'Insufficient funds'
    case 'done':
      return `Run complete — ${e.inserted ?? 0} inserted`
    case 'error':
      return `Error: ${e.message ?? '?'}`
    default:
      return ''
  }
}

function tierLabel(tier: string | undefined): string {
  if (tier === 'tier_1') return 'Tier 1'
  if (tier === 'tier_2') return 'Tier 2'
  if (tier === 'tier_3') return 'Tier 3'
  return tier ?? '?'
}

// ── Lead row aggregation ─────────────────────────────────────────────────
// Minimal per-lead state for the streaming leads table on LiveRunScreen.

export type StreamingLead = {
  id: number
  company: string
  city: string
  industry: string
  tier: string | null
  tierReason: string | null
  ownerName: string | null
  totalCost: number
  enriched: boolean
}

function emptyLead(
  id: number,
  company: string,
  city: string,
  industry: string,
  ownerName: string | null = null,
): StreamingLead {
  return {
    id,
    company,
    city,
    industry,
    tier: null,
    tierReason: null,
    ownerName,
    totalCost: 0,
    enriched: false,
  }
}

export function aggregateLeads(events: PipelineEvent[]): StreamingLead[] {
  const map = new Map<number, StreamingLead>()
  for (const e of events) {
    if (e.type === 'insert' && e.lead_id != null) {
      const ownerName = (e.field_values?.owner_name as string | undefined) ?? null
      map.set(e.lead_id, emptyLead(e.lead_id, e.company ?? '', e.city ?? '', e.industry ?? '', ownerName))
    } else if (e.type === 'tier_lead' && e.lead_id != null) {
      const row = map.get(e.lead_id)
      if (row) {
        row.tier = e.tier ?? null
        row.tierReason = e.tier_reason ?? null
      }
    } else if (e.type === 'lead_removed' && e.lead_id != null) {
      map.delete(e.lead_id)
    } else if (e.type === 'enrich_step_done' && e.lead_id != null) {
      const row = map.get(e.lead_id)
      if (row) {
        row.totalCost += e.cost ?? 0
        const own = e.field_values?.owner_name
        if (own && !row.ownerName) row.ownerName = String(own)
      }
    } else if (e.type === 'enrich_lead' && e.lead_id != null) {
      const row = map.get(e.lead_id)
      if (row) row.enriched = true
    }
  }
  return [...map.values()]
}
