import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { HomeScreen } from '../screens/HomeScreen'
import type { RunRecord, Stats, StatusResponse } from '../types'

// Mock the api layer so tests don't hit a backend.
vi.mock('../api', () => ({
  getStats: vi.fn(),
  getRuns: vi.fn(),
  getStatus: vi.fn(),
}))
import { getStats, getRuns, getStatus } from '../api'

const mockStats: Stats = {
  total_leads: 5553,
  by_industry: [{ industry: 'HVAC', count: 100 }],
  by_ownership_type: [{ ownership_type: 'FAMILY', count: 50 }],
}

const now = new Date()
const isoDaysAgo = (d: number) => new Date(now.getTime() - d * 24 * 60 * 60 * 1000).toISOString()

const recentRuns: RunRecord[] = [
  {
    id: 68,
    started_at: isoDaysAgo(1),
    finished_at: isoDaysAgo(1),
    status: 'completed',
    inserted: 312,
    skipped_geo: 18,
    skipped_dupe: 6,
    total_leads: 5553,
    error_message: null,
    triggered_by: 'ui',
    cost: 4.81,
  },
  {
    id: 67,
    started_at: isoDaysAgo(3),
    finished_at: isoDaysAgo(3),
    status: 'completed',
    inserted: 184,
    skipped_geo: 28,
    skipped_dupe: 12,
    total_leads: 5241,
    error_message: null,
    triggered_by: 'ui',
    cost: 5.92,
  },
  {
    id: 66,
    started_at: isoDaysAgo(20), // outside 7d window
    finished_at: isoDaysAgo(20),
    status: 'completed',
    inserted: 100,
    skipped_geo: 0,
    skipped_dupe: 0,
    total_leads: 5057,
    error_message: null,
    triggered_by: 'ui',
    cost: 2.0,
  },
]

const emptyRoute = { route: { screen: 'home' as const, params: {} } }

beforeEach(() => {
  vi.mocked(getStats).mockResolvedValue(mockStats)
  vi.mocked(getRuns).mockResolvedValue(recentRuns)
  vi.mocked(getStatus).mockResolvedValue({ active_runs: [], next_run_at: null })
})

describe('HomeScreen KPIs', () => {
  it('renders total-leads count from /api/stats once loaded', async () => {
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('5,553')).toBeInTheDocument())
  })

  it('counts only runs from the last 7 days', async () => {
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    // 3 mock runs; 2 are inside the 7d window.
    await waitFor(() => expect(screen.getByText('2')).toBeInTheDocument())
  })

  it('sums inserted across last-7d runs', async () => {
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    // 312 + 184 = 496
    await waitFor(() => expect(screen.getByText('496')).toBeInTheDocument())
  })

  it('sums spend across last-7d runs and formats as USD', async () => {
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    // 4.81 + 5.92 = 10.73
    await waitFor(() => expect(screen.getByText('$10.73')).toBeInTheDocument())
  })
})

describe('HomeScreen active-run card', () => {
  it('shows the empty state when no active runs', async () => {
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Nothing running')).toBeInTheDocument())
  })

  it('shows the run id + LiveDot when an active run exists', async () => {
    vi.mocked(getStatus).mockResolvedValue({
      active_runs: [{
        run_id: 68,
        user_id: 1,
        started_at: new Date(now.getTime() - 14 * 60 * 1000).toISOString(),
        is_paused: false,
      }],
      next_run_at: null,
    } satisfies StatusResponse)
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText(/Run #68 · 14m elapsed/)).toBeInTheDocument())
    expect(screen.getByText('Running')).toBeInTheDocument()
  })

  it('shows the paused tone + "Paused" label when the run is paused', async () => {
    vi.mocked(getStatus).mockResolvedValue({
      active_runs: [{
        run_id: 68,
        user_id: 1,
        started_at: now.toISOString(),
        is_paused: true,
      }],
      next_run_at: null,
    } satisfies StatusResponse)
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Paused')).toBeInTheDocument())
  })

  it('"View run" CTA navigates to the live screen', async () => {
    const goto = vi.fn()
    vi.mocked(getStatus).mockResolvedValue({
      active_runs: [{
        run_id: 68,
        user_id: 1,
        started_at: now.toISOString(),
        is_paused: false,
      }],
      next_run_at: null,
    } satisfies StatusResponse)
    render(<HomeScreen goto={goto} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('button', { name: 'View run →' })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: 'View run →' }))
    expect(goto).toHaveBeenCalledWith('live')
  })
})

describe('HomeScreen header CTAs', () => {
  it('"Upload CSV" navigates to New run with newTab=csv', async () => {
    const goto = vi.fn()
    render(<HomeScreen goto={goto} {...emptyRoute} />)
    await userEvent.click(screen.getByRole('button', { name: 'Upload CSV' }))
    expect(goto).toHaveBeenCalledWith('new', { newTab: 'csv' })
  })

  it('"New run" navigates to New run', async () => {
    const goto = vi.fn()
    render(<HomeScreen goto={goto} {...emptyRoute} />)
    await userEvent.click(screen.getByRole('button', { name: 'New run' }))
    expect(goto).toHaveBeenCalledWith('new')
  })
})

describe('HomeScreen activity feed', () => {
  it('renders one FeedCard per recent run (up to 8)', async () => {
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText(/Run #68 — 312 inserted/)).toBeInTheDocument())
    expect(screen.getByText(/Run #67 — 184 inserted/)).toBeInTheDocument()
  })

  it('"See all →" navigates to history', async () => {
    const goto = vi.fn()
    render(<HomeScreen goto={goto} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('See all →')).toBeInTheDocument())
    await userEvent.click(screen.getByText('See all →'))
    expect(goto).toHaveBeenCalledWith('history')
  })

  it('uses the error kind for failed runs', async () => {
    vi.mocked(getRuns).mockResolvedValue([
      {
        id: 99,
        started_at: isoDaysAgo(1),
        finished_at: isoDaysAgo(1),
        status: 'failed',
        inserted: 12,
        skipped_geo: 0,
        skipped_dupe: 0,
        total_leads: null,
        error_message: 'Apollo 429',
        triggered_by: 'ui',
        cost: 0.4,
      },
    ])
    const { container } = render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText(/Run #99 failed — Apollo 429/)).toBeInTheDocument())
    expect(container.querySelector('[data-feedkind="error"]')).not.toBeNull()
  })
})

describe('HomeScreen error handling', () => {
  it('shows a red banner when /api/stats fails', async () => {
    vi.mocked(getStats).mockRejectedValue(new Error('Boom'))
    render(<HomeScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Boom'))
  })
})
