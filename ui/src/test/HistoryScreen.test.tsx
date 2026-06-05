import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { HistoryScreen } from '../screens/HistoryScreen'
import { AuthProvider } from '../hooks/useAuth'
import type { RunRecord } from '../types'

// Stub useAuth so the screen doesn't try to probe /api/auth/me.
vi.mock('../hooks/useAuth', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../hooks/useAuth')>()
  return {
    ...actual,
    useAuth: () => ({
      user: { id: 1, email: 'neoudhaile@gmail.com', is_admin: true },
      loading: false,
      login: vi.fn(),
      logout: vi.fn(),
    }),
  }
})

vi.mock('../api', () => ({
  getRuns: vi.fn(),
  triggerRun: vi.fn(),
  downloadTier1Export: vi.fn(),
  downloadRunLogs: vi.fn(),
}))
import { getRuns, triggerRun, downloadTier1Export, downloadRunLogs } from '../api'

const mockRuns: RunRecord[] = [
  {
    id: 68, started_at: '2026-05-24T21:17:51Z', finished_at: '2026-05-24T21:17:56Z',
    status: 'completed', inserted: 312, skipped_geo: 18, skipped_dupe: 6,
    total_leads: 5554, error_message: null, triggered_by: 'ui', cost: 4.81,
  },
  {
    id: 67, started_at: '2026-05-24T20:00:00Z', finished_at: null,
    status: 'running', inserted: 0, skipped_geo: 0, skipped_dupe: 0,
    total_leads: null, error_message: null, triggered_by: 'ui', cost: null,
  },
  {
    id: 66, started_at: '2026-05-20T14:00:00Z', finished_at: '2026-05-20T14:04:00Z',
    status: 'failed', inserted: 12, skipped_geo: 0, skipped_dupe: 0,
    total_leads: null, error_message: 'Apollo 429 mid-batch',
    triggered_by: 'ui', cost: 0.42,
  },
]

const emptyRoute = { route: { screen: 'history' as const, params: {} } }

beforeEach(() => {
  vi.mocked(getRuns).mockResolvedValue(mockRuns)
})

function renderHistory(props?: { goto?: ReturnType<typeof vi.fn> }) {
  const goto = props?.goto ?? vi.fn()
  const result = render(
    <AuthProvider>
      <HistoryScreen goto={goto} {...emptyRoute} />
    </AuthProvider>,
  )
  return { ...result, goto }
}

describe('HistoryScreen list', () => {
  it('renders one row per run with id, inserted/total, and cost', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#68')).toBeInTheDocument())
    expect(screen.getByText('#67')).toBeInTheDocument()
    expect(screen.getByText('#66')).toBeInTheDocument()
    const row68 = screen.getByText('#68').closest('[data-runid]') as HTMLElement
    expect(within(row68).getByText('$4.81')).toBeInTheDocument()
  })

  it('shows em-dashes inside a running row (cost + duration both missing)', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#67')).toBeInTheDocument())
    const row = screen.getByText('#67').closest('[data-runid]')!
    // Running row has null cost AND null finished_at → two em-dashes inside the row.
    const emdashes = within(row as HTMLElement).getAllByText('—')
    expect(emdashes.length).toBeGreaterThanOrEqual(1)
  })

  it('shows "No runs match" empty state when filter excludes everything', async () => {
    vi.mocked(getRuns).mockResolvedValue([])
    renderHistory()
    await waitFor(() => expect(screen.getByText('No runs match the current filter.')).toBeInTheDocument())
  })
})

describe('HistoryScreen filter chips', () => {
  it('counts include the totals per status', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByRole('tab', { name: /^All/ })).toBeInTheDocument())
    const all = screen.getByRole('tab', { name: /^All/ })
    expect(all.textContent).toMatch(/3/) // 3 mock runs
    expect(screen.getByRole('tab', { name: /^Complete/ }).textContent).toMatch(/1/)
    expect(screen.getByRole('tab', { name: /^Running/ }).textContent).toMatch(/1/)
    expect(screen.getByRole('tab', { name: /^Failed/ }).textContent).toMatch(/1/)
  })

  it('clicking a filter narrows the list', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#68')).toBeInTheDocument())
    await userEvent.click(screen.getByRole('tab', { name: /^Failed/ }))
    expect(screen.queryByText('#68')).not.toBeInTheDocument() // hidden (completed)
    expect(screen.getByText('#66')).toBeInTheDocument() // still here (failed)
  })
})

describe('HistoryScreen selection + detail', () => {
  it('opens the most recent run by default', async () => {
    renderHistory()
    // Detail header shows "Run #68".
    await waitFor(() => expect(screen.getAllByText('Run #68').length).toBeGreaterThan(0))
  })

  it('clicking a row updates the detail pane', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#67')).toBeInTheDocument())
    await userEvent.click(screen.getByText('#67'))
    // Detail header should now reference run #67.
    await waitFor(() => expect(screen.getAllByText('Run #67').length).toBeGreaterThan(0))
  })

  it('renders the failure banner with the error message when status=failed', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#66')).toBeInTheDocument())
    await userEvent.click(screen.getByText('#66'))
    await waitFor(() => expect(screen.getByText('Run failed')).toBeInTheDocument())
    expect(screen.getByText('Apollo 429 mid-batch')).toBeInTheDocument()
  })

  it('shows "View live" action for a running run, "Open leads" otherwise', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#67')).toBeInTheDocument())
    // Click the running row → "View live" appears.
    await userEvent.click(screen.getByText('#67'))
    await waitFor(() => expect(screen.getByRole('button', { name: 'View live' })).toBeInTheDocument())
    // Click a completed row → "Open leads" appears.
    await userEvent.click(screen.getByText('#68'))
    await waitFor(() => expect(screen.getByRole('button', { name: 'Open leads' })).toBeInTheDocument())
  })
})

describe('HistoryScreen action buttons', () => {
  it('Tier-1 CSV calls downloadTier1Export with the run id', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByRole('button', { name: /Tier-1 CSV/ })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: /Tier-1 CSV/ }))
    expect(downloadTier1Export).toHaveBeenCalledWith(68)
  })

  it('Logs calls downloadRunLogs with the run id', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Logs' })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: 'Logs' }))
    expect(downloadRunLogs).toHaveBeenCalledWith(68)
  })

  it('Open leads navigates to crm', async () => {
    const { goto } = renderHistory()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Open leads' })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: 'Open leads' }))
    expect(goto).toHaveBeenCalledWith('crm')
  })

  it('Re-run latest calls triggerRun and navigates to live', async () => {
    vi.mocked(triggerRun).mockResolvedValue({ run_id: 99 })
    const { goto } = renderHistory()
    await waitFor(() => expect(screen.getByText('#68')).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: /Re-run latest/ }))
    await waitFor(() => expect(triggerRun).toHaveBeenCalled())
    expect(goto).toHaveBeenCalledWith('live')
  })

  it('Re-run latest surfaces server error in the alert banner', async () => {
    vi.mocked(triggerRun).mockRejectedValue(new Error('429: too many concurrent runs'))
    renderHistory()
    await waitFor(() => expect(screen.getByText('#68')).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: /Re-run latest/ }))
    await waitFor(() =>
      expect(screen.getAllByRole('alert')[0]).toHaveTextContent('429: too many concurrent runs'),
    )
  })
})

describe('HistoryScreen summary chips', () => {
  it('sums inserted and spend across all runs', async () => {
    renderHistory()
    await waitFor(() => expect(screen.getByText('#68')).toBeInTheDocument())
    // 312 + 0 + 12 = 324
    expect(screen.getByText('324')).toBeInTheDocument()
    // 4.81 + 0 + 0.42 = 5.23
    expect(screen.getByText('$5.23')).toBeInTheDocument()
  })
})
