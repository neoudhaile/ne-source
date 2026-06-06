import { describe, it, expect, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import {
  PipelineDag,
  MiniStages,
  PIPELINE_STAGES,
  type StageId,
} from '../design/PipelineDag'

const STAGE_LABELS = ['Source', 'Normalize', 'Tier', 'Enrich', 'Recover', 'Verify', 'Export']

describe('PIPELINE_STAGES', () => {
  it('is 7 stages in pipeline order', () => {
    expect(PIPELINE_STAGES.map((s) => s.id)).toEqual([
      'source', 'normalize', 'tier', 'enrich', 'recover', 'verify', 'export',
    ])
    expect(PIPELINE_STAGES.map((s) => s.label)).toEqual(STAGE_LABELS)
  })
})

describe('PipelineDag', () => {
  it('renders all 7 stage labels and sub-labels (full size)', () => {
    render(<PipelineDag active={3} />)
    for (const label of STAGE_LABELS) {
      expect(screen.getByText(label)).toBeInTheDocument()
    }
    // Sub-labels — full size shows them, compact hides them.
    expect(screen.getByText('Google Places')).toBeInTheDocument()
    expect(screen.getByText('Notion CRM')).toBeInTheDocument()
  })

  it('hides sub-labels in compact mode', () => {
    render(<PipelineDag active={3} compact />)
    expect(screen.queryByText('Google Places')).not.toBeInTheDocument()
    expect(screen.queryByText('Notion CRM')).not.toBeInTheDocument()
    // Labels remain.
    expect(screen.getByText('Enrich')).toBeInTheDocument()
  })

  it('marks the active stage with data-state="active" and earlier stages "done"', () => {
    const { container } = render(<PipelineDag active={3} />)
    const active = container.querySelector('[data-state="active"]')
    expect(active).not.toBeNull()
    expect(active?.getAttribute('data-stage')).toBe('enrich')
    const done = Array.from(container.querySelectorAll('[data-state="done"]')).map(
      (el) => el.getAttribute('data-stage'),
    )
    expect(done).toEqual(['source', 'normalize', 'tier'])
    const future = Array.from(container.querySelectorAll('[data-state="future"]')).map(
      (el) => el.getAttribute('data-stage'),
    )
    expect(future).toEqual(['recover', 'verify', 'export'])
  })

  it('renders all stages as future when active is out of range', () => {
    const { container } = render(<PipelineDag active={-1} />)
    const future = container.querySelectorAll('[data-state="future"]')
    expect(future.length).toBe(7)
    expect(container.querySelectorAll('[data-state="done"]').length).toBe(0)
    expect(container.querySelectorAll('[data-state="active"]').length).toBe(0)
  })

  it('renders counts under each stage when provided', () => {
    render(<PipelineDag active={3} counts={[312, 308, 290, 247, 224, 200, 184]} />)
    for (const n of [312, 308, 290, 247, 224, 200, 184]) {
      expect(screen.getByText(String(n))).toBeInTheDocument()
    }
  })

  it('fires onStageClick with the clicked stage id', async () => {
    const onStageClick = vi.fn<(id: StageId) => void>()
    const { container } = render(<PipelineDag active={3} onStageClick={onStageClick} />)
    const tier = container.querySelector('[data-stage="tier"]')
    expect(tier).not.toBeNull()
    await userEvent.click(tier!)
    expect(onStageClick).toHaveBeenCalledWith('tier')
  })

  it('exposes role=img with an accessible label', () => {
    render(<PipelineDag active={0} />)
    expect(screen.getByRole('img', { name: 'Pipeline stages' })).toBeInTheDocument()
  })
})

describe('MiniStages', () => {
  it('renders all 7 stage labels', () => {
    render(<MiniStages active={3} />)
    for (const label of STAGE_LABELS) {
      expect(screen.getByText(label)).toBeInTheDocument()
    }
  })

  it('renders counts when provided', () => {
    render(<MiniStages active={3} counts={[312, 308, 290, 247, 224, 200, 184]} />)
    expect(screen.getByText('247')).toBeInTheDocument()
    expect(screen.getByText('184')).toBeInTheDocument()
  })

  it('marks active/done/future state per stage', () => {
    const { container } = render(<MiniStages active={3} />)
    const active = container.querySelector('[data-state="active"]')
    expect(active?.getAttribute('data-stage')).toBe('enrich')
    const done = Array.from(container.querySelectorAll('[data-state="done"]')).map(
      (el) => el.getAttribute('data-stage'),
    )
    expect(done).toEqual(['source', 'normalize', 'tier'])
  })
})
