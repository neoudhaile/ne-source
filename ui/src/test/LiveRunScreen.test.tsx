import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { LiveRunScreen } from '../screens/LiveRunScreen'
import type { PipelineEvent, StatusResponse } from '../types'

vi.mock('../api', () => ({
  getStatus: vi.fn(),
  pauseRun: vi.fn(),
  resumeRun: vi.fn(),
}))
import { getStatus, pauseRun, resumeRun } from '../api'

// Stub usePipelineSocket so tests can drive `events` synchronously.
let mockEvents: PipelineEvent[] = []
vi.mock('../hooks/usePipelineSocket', () => ({
  usePipelineSocket: () => ({
    events: mockEvents,
    isRunning: true,
    connect: vi.fn(),
    activeRunIdRef: { current: null },
  }),
}))

const emptyRoute = { route: { screen: 'live' as const, params: {} } }
const noActiveRun: StatusResponse = { active_runs: [], next_run_at: null }
const oneRun: StatusResponse = {
  active_runs: [{
    run_id: 68,
    user_id: 1,
    started_at: new Date(Date.now() - 14 * 60 * 1000).toISOString(),
    is_paused: false,
  }],
  next_run_at: null,
}

beforeEach(() => {
  mockEvents = []
  vi.mocked(getStatus).mockResolvedValue(noActiveRun)
  vi.mocked(pauseRun).mockResolvedValue(oneRun)
  vi.mocked(resumeRun).mockResolvedValue(oneRun)
})

describe('LiveRunScreen — empty state', () => {
  it('renders "No active run" when /api/status returns empty', async () => {
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('No active run')).toBeInTheDocument())
  })

  it('"New run" CTA navigates to new', async () => {
    const goto = vi.fn()
    render(<LiveRunScreen goto={goto} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('button', { name: /New run/ })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: /New run/ }))
    expect(goto).toHaveBeenCalledWith('new')
  })
})

describe('LiveRunScreen — active run header', () => {
  it('shows the run id heading + Running LiveDot', async () => {
    vi.mocked(getStatus).mockResolvedValue(oneRun)
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Run #68' })).toBeInTheDocument())
    expect(screen.getByText(/Running · 14m elapsed/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Pause/ })).toBeInTheDocument()
  })

  it('flips to paused tone when status.is_paused=true', async () => {
    vi.mocked(getStatus).mockResolvedValue({
      ...oneRun,
      active_runs: [{ ...oneRun.active_runs[0], is_paused: true }],
    })
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText(/Paused/)).toBeInTheDocument())
    expect(screen.getByRole('button', { name: /Resume/ })).toBeInTheDocument()
  })

  it('honors route.params.runId when it matches an active run', async () => {
    vi.mocked(getStatus).mockResolvedValue({
      active_runs: [
        { ...oneRun.active_runs[0], run_id: 99 },
        oneRun.active_runs[0], // run_id 68
      ],
      next_run_at: null,
    })
    render(<LiveRunScreen goto={vi.fn()} route={{ screen: 'live', params: { runId: 68 } }} />)
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Run #68' })).toBeInTheDocument())
  })
})

describe('LiveRunScreen — pause/resume', () => {
  it('Pause click calls pauseRun(runId)', async () => {
    vi.mocked(getStatus).mockResolvedValue(oneRun)
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('button', { name: /Pause/ })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: /Pause/ }))
    expect(pauseRun).toHaveBeenCalledWith(68)
  })

  it('Resume click calls resumeRun(runId) when run is paused', async () => {
    vi.mocked(getStatus).mockResolvedValue({
      active_runs: [{ ...oneRun.active_runs[0], is_paused: true }],
      next_run_at: null,
    })
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('button', { name: /Resume/ })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: /Resume/ }))
    expect(resumeRun).toHaveBeenCalledWith(68)
  })
})

describe('LiveRunScreen — DAG + feed + leads from events', () => {
  it('renders waiting-for-events state when no events have arrived', async () => {
    vi.mocked(getStatus).mockResolvedValue(oneRun)
    mockEvents = []
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Waiting for events…')).toBeInTheDocument())
    expect(screen.getByText('Leads will appear here as the pipeline ingests them.')).toBeInTheDocument()
  })

  it('streams a lead row from an insert event + flips it when tier_lead arrives', async () => {
    vi.mocked(getStatus).mockResolvedValue(oneRun)
    mockEvents = [
      { type: 'start', industries: ['HVAC'], cities: ['Pasadena'], total_queries: 1 },
      { type: 'insert', lead_id: 1, company: 'Pacific Crest HVAC', city: 'Pasadena', industry: 'HVAC' },
      { type: 'tier_lead', lead_id: 1, tier: 'tier_1', tier_reason: 'family-owned', company: 'Pacific Crest HVAC' },
    ]
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    expect(screen.getByText('T1')).toBeInTheDocument()
    expect(screen.getByText('1 so far')).toBeInTheDocument()
  })

  it('sums spent cost across enrich_step_done events', async () => {
    vi.mocked(getStatus).mockResolvedValue(oneRun)
    mockEvents = [
      { type: 'insert', lead_id: 1, company: 'A' },
      { type: 'enrich_step_done', lead_id: 1, step: 'Apollo', cost: 0.12 },
      { type: 'enrich_step_done', lead_id: 1, step: 'Hunter', cost: 0.08 },
    ]
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText(/\$0\.20 spent/)).toBeInTheDocument())
  })

  it('clicking a streaming lead navigates to detail', async () => {
    vi.mocked(getStatus).mockResolvedValue(oneRun)
    mockEvents = [
      { type: 'insert', lead_id: 1, company: 'Pacific Crest HVAC' },
    ]
    const goto = vi.fn()
    render(<LiveRunScreen goto={goto} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    await userEvent.click(screen.getByText('Pacific Crest HVAC'))
    expect(goto).toHaveBeenCalledWith('detail', { leadId: 1 })
  })
})

describe('LiveRunScreen — error', () => {
  it('shows the alert banner when getStatus rejects', async () => {
    vi.mocked(getStatus).mockRejectedValue(new Error('Boom'))
    render(<LiveRunScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Boom'))
  })
})
