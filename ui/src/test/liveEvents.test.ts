import { describe, it, expect } from 'vitest'
import {
  activeStageFromEvents,
  stageCounts,
  eventToFeed,
  aggregateLeads,
} from '../utils/liveEvents'
import type { PipelineEvent } from '../types'

const ev = (e: PipelineEvent): PipelineEvent => e

describe('activeStageFromEvents', () => {
  it('returns -1 for the empty stream', () => {
    expect(activeStageFromEvents([])).toBe(-1)
  })

  it('parks at Source (0) for search/insert events', () => {
    expect(activeStageFromEvents([
      ev({ type: 'start' }),
      ev({ type: 'search', query: 'HVAC', city: 'Pasadena' }),
      ev({ type: 'insert', lead_id: 1 }),
    ])).toBe(0)
  })

  it('jumps to Tier (2) on tier_start', () => {
    expect(activeStageFromEvents([
      ev({ type: 'start' }),
      ev({ type: 'tier_start', count: 10 }),
    ])).toBe(2)
  })

  it('jumps to Enrich (3) on enrich_start', () => {
    expect(activeStageFromEvents([
      ev({ type: 'start' }),
      ev({ type: 'tier_start' }),
      ev({ type: 'enrich_start' }),
    ])).toBe(3)
  })

  it('bumps to Recover (4) when a domain-recovery step fires', () => {
    expect(activeStageFromEvents([
      ev({ type: 'enrich_start' }),
      ev({ type: 'enrich_step_start', step: 'Domain recovery' }),
    ])).toBe(4)
  })

  it('jumps to Export (6) on export_start', () => {
    expect(activeStageFromEvents([
      ev({ type: 'enrich_done' }),
      ev({ type: 'export_start' }),
    ])).toBe(6)
  })

  it('returns DONE (7) after done', () => {
    expect(activeStageFromEvents([
      ev({ type: 'export_done' }),
      ev({ type: 'done' }),
    ])).toBe(7)
  })

  it('never regresses to an earlier stage', () => {
    expect(activeStageFromEvents([
      ev({ type: 'enrich_start' }),
      // A late tier_lead shouldn't yank the active stage backwards.
      ev({ type: 'tier_lead', lead_id: 1, tier: 'tier_2' }),
    ])).toBe(3)
  })
})

describe('stageCounts', () => {
  it('zeros for the empty stream', () => {
    expect(stageCounts([])).toEqual([0, 0, 0, 0, 0, 0, 0])
  })

  it('counts inserts/tier_lead/enrich_lead/export_lead', () => {
    const c = stageCounts([
      ev({ type: 'insert', lead_id: 1 }),
      ev({ type: 'insert', lead_id: 2 }),
      ev({ type: 'tier_lead', lead_id: 1, tier: 'tier_1' }),
      ev({ type: 'tier_lead', lead_id: 2, tier: 'tier_2' }),
      ev({ type: 'enrich_lead', lead_id: 1 }),
      ev({ type: 'export_lead', lead_id: 1 }),
    ])
    expect(c[0]).toBe(2)
    expect(c[2]).toBe(2)
    expect(c[3]).toBe(1)
    expect(c[6]).toBe(1)
  })

  it('skips hard_remove tier events from the tier count', () => {
    const c = stageCounts([
      ev({ type: 'tier_lead', lead_id: 1, tier: 'hard_remove' }),
      ev({ type: 'tier_lead', lead_id: 2, tier: 'tier_1' }),
    ])
    expect(c[2]).toBe(1)
  })
})

describe('eventToFeed', () => {
  it('returns null for noisy internal events', () => {
    expect(eventToFeed(ev({ type: 'normalizing' }))).toBeNull()
    expect(eventToFeed(ev({ type: 'inserting' }))).toBeNull()
    expect(eventToFeed(ev({ type: 'geo' }))).toBeNull()
  })

  it('maps tier_lead to a "lead" kind FeedEvent', () => {
    const f = eventToFeed(ev({ type: 'tier_lead', company: 'Pacific Crest HVAC', tier: 'tier_1' }))
    expect(f?.kind).toBe('lead')
    expect(f?.msg).toContain('Pacific Crest HVAC')
    expect(f?.msg).toContain('Tier 1')
  })

  it('maps "done" to a success FeedEvent', () => {
    const f = eventToFeed(ev({ type: 'done', inserted: 312 }))
    expect(f?.kind).toBe('success')
    expect(f?.msg).toContain('312')
  })

  it('maps errors to error kind', () => {
    expect(eventToFeed(ev({ type: 'error', message: 'boom' }))?.kind).toBe('error')
    expect(eventToFeed(ev({ type: 'export_error', message: 'oops' }))?.kind).toBe('error')
  })

  it('paused -> warn, resumed -> info', () => {
    expect(eventToFeed(ev({ type: 'paused' }))?.kind).toBe('warn')
    expect(eventToFeed(ev({ type: 'resumed' }))?.kind).toBe('info')
  })
})

describe('aggregateLeads', () => {
  it('accumulates one row per inserted lead', () => {
    const leads = aggregateLeads([
      ev({ type: 'insert', lead_id: 1, company: 'Lead A', city: 'Pasadena', industry: 'HVAC' }),
      ev({ type: 'insert', lead_id: 2, company: 'Lead B', city: 'Anaheim', industry: 'Pools' }),
    ])
    expect(leads).toHaveLength(2)
    expect(leads[0].company).toBe('Lead A')
    expect(leads[1].industry).toBe('Pools')
  })

  it('attaches tier + reason from tier_lead', () => {
    const leads = aggregateLeads([
      ev({ type: 'insert', lead_id: 1, company: 'A' }),
      ev({ type: 'tier_lead', lead_id: 1, tier: 'tier_1', tier_reason: 'family-owned' }),
    ])
    expect(leads[0].tier).toBe('tier_1')
    expect(leads[0].tierReason).toBe('family-owned')
  })

  it('removes a row on lead_removed', () => {
    const leads = aggregateLeads([
      ev({ type: 'insert', lead_id: 1, company: 'A' }),
      ev({ type: 'insert', lead_id: 2, company: 'B' }),
      ev({ type: 'lead_removed', lead_id: 1 }),
    ])
    expect(leads).toHaveLength(1)
    expect(leads[0].id).toBe(2)
  })

  it('accumulates per-lead cost from enrich_step_done', () => {
    const leads = aggregateLeads([
      ev({ type: 'insert', lead_id: 1, company: 'A' }),
      ev({ type: 'enrich_step_done', lead_id: 1, cost: 0.04, step: 'Google Places' }),
      ev({ type: 'enrich_step_done', lead_id: 1, cost: 0.12, step: 'Apollo' }),
    ])
    expect(leads[0].totalCost).toBeCloseTo(0.16)
  })

  it('marks enriched=true on enrich_lead', () => {
    const leads = aggregateLeads([
      ev({ type: 'insert', lead_id: 1, company: 'A' }),
      ev({ type: 'enrich_lead', lead_id: 1 }),
    ])
    expect(leads[0].enriched).toBe(true)
  })

  it('back-fills ownerName from a later enrich_step_done if not seeded on insert', () => {
    const leads = aggregateLeads([
      ev({ type: 'insert', lead_id: 1, company: 'A' }),
      ev({ type: 'enrich_step_done', lead_id: 1, cost: 0, field_values: { owner_name: 'Marcus Reyes' } }),
    ])
    expect(leads[0].ownerName).toBe('Marcus Reyes')
  })
})
