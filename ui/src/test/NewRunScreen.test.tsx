import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { NewRunScreen } from '../screens/NewRunScreen'
import { AuthProvider } from '../hooks/useAuth'
import type { Config } from '../types'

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
  getConfig: vi.fn(),
  triggerRun: vi.fn(),
  uploadCsv: vi.fn(),
}))
import { getConfig, triggerRun, uploadCsv } from '../api'

const mockConfig: Config = {
  industries: ['HVAC', 'Pool Service'],
  cities: ['Pasadena, CA', 'Anaheim, CA'],
  min_reviews: 20,
  min_rating: 4.0,
  geo_radius_miles: 25,
  max_leads_per_run: 200,
}

const routeFor = (newTab?: 'search' | 'csv' | 'sched') =>
  ({ screen: 'new' as const, params: newTab ? { newTab } : {} })

beforeEach(() => {
  vi.mocked(getConfig).mockResolvedValue(mockConfig)
})

function renderScreenWith(opts?: { goto?: ReturnType<typeof vi.fn>; tab?: 'search' | 'csv' | 'sched' }) {
  const goto = opts?.goto ?? vi.fn()
  const result = render(
    <AuthProvider>
      <NewRunScreen goto={goto} route={routeFor(opts?.tab)} />
    </AuthProvider>,
  )
  return { ...result, goto }
}

describe('NewRunScreen — tabs', () => {
  it('Search tab is active by default', () => {
    renderScreenWith()
    expect(screen.getByRole('tab', { name: /Search/ })).toHaveAttribute('aria-selected', 'true')
  })

  it('honors route.params.newTab=csv', () => {
    renderScreenWith({ tab: 'csv' })
    expect(screen.getByRole('tab', { name: /CSV upload/ })).toHaveAttribute('aria-selected', 'true')
  })

  it('clicking a tab swaps the content', async () => {
    renderScreenWith()
    await userEvent.click(screen.getByRole('tab', { name: /CSV upload/ }))
    expect(screen.getByText('Drop a CSV here')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('tab', { name: /Scheduled/ }))
    expect(screen.getByText(/Per-user scheduling isn't wired/)).toBeInTheDocument()
  })
})

describe('NewRunScreen — Search tab content', () => {
  it('renders the user’s industries and cities from /api/config', async () => {
    renderScreenWith()
    await waitFor(() => expect(screen.getByText('HVAC')).toBeInTheDocument())
    expect(screen.getByText('Pool Service')).toBeInTheDocument()
    expect(screen.getByText('Pasadena, CA')).toBeInTheDocument()
  })

  it('renders the filter values mono', async () => {
    renderScreenWith()
    await waitFor(() => expect(screen.getByText('20')).toBeInTheDocument())   // min_reviews
    expect(screen.getByText('4.0')).toBeInTheDocument()                       // min_rating
    expect(screen.getByText('200')).toBeInTheDocument()                       // max_leads
    expect(screen.getByText('25')).toBeInTheDocument()                        // geo_radius
  })

  it('"Edit in Settings →" jumps to the config screen', async () => {
    const { goto } = renderScreenWith()
    await waitFor(() => expect(screen.getByText('Edit in Settings →')).toBeInTheDocument())
    await userEvent.click(screen.getByText('Edit in Settings →'))
    expect(goto).toHaveBeenCalledWith('config')
  })
})

describe('NewRunScreen — Run preview', () => {
  it('renders the estimated lead count and cost from config', async () => {
    renderScreenWith()
    // 200 leads × $0.40 = $80
    await waitFor(() => expect(screen.getByText(/~200 leads · ~\$80\.00/)).toBeInTheDocument())
  })

  it('renders the enrichment waterfall list', async () => {
    renderScreenWith()
    await waitFor(() => expect(screen.getByText('Google Places')).toBeInTheDocument())
    expect(screen.getByText('OpenMart')).toBeInTheDocument()
    expect(screen.getByText('Claude failsafe')).toBeInTheDocument()
  })
})

describe('NewRunScreen — Start run action', () => {
  it('Start run calls triggerRun and navigates to live', async () => {
    vi.mocked(triggerRun).mockResolvedValue({ run_id: 99 })
    const { goto } = renderScreenWith()
    await waitFor(() => expect(screen.getByRole('button', { name: /Start run/ })).not.toBeDisabled())
    await userEvent.click(screen.getByRole('button', { name: /Start run/ }))
    await waitFor(() => expect(triggerRun).toHaveBeenCalled())
    expect(goto).toHaveBeenCalledWith('live')
  })

  it('surfaces 429 errors from triggerRun in the alert banner', async () => {
    vi.mocked(triggerRun).mockRejectedValue(new Error('429: max concurrent runs'))
    renderScreenWith()
    await waitFor(() => expect(screen.getByRole('button', { name: /Start run/ })).not.toBeDisabled())
    await userEvent.click(screen.getByRole('button', { name: /Start run/ }))
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('429: max concurrent runs'))
  })
})

describe('NewRunScreen — CSV upload', () => {
  it('uploads + jumps to live on success', async () => {
    vi.mocked(uploadCsv).mockResolvedValue({
      run_id: 77,
      inserted: 10,
      skipped: 2,
      total: 12,
      mapping: {},
      message: null,
    })
    const { goto } = renderScreenWith({ tab: 'csv' })
    const file = new File(['col1,col2\nval1,val2'], 'leads.csv', { type: 'text/csv' })
    const input = screen.getByLabelText('Upload CSV')
    await userEvent.upload(input, file)
    await waitFor(() => expect(uploadCsv).toHaveBeenCalled())
    expect(goto).toHaveBeenCalledWith('live')
  })

  it('stays put + shows the message when no new leads imported', async () => {
    vi.mocked(uploadCsv).mockResolvedValue({
      run_id: null,
      inserted: 0,
      skipped: 12,
      total: 12,
      mapping: {},
      message: 'All rows duplicate.',
    })
    const { goto } = renderScreenWith({ tab: 'csv' })
    const file = new File(['x'], 'dupes.csv', { type: 'text/csv' })
    await userEvent.upload(screen.getByLabelText('Upload CSV'), file)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('All rows duplicate.'))
    expect(goto).not.toHaveBeenCalledWith('live')
  })

  it('shows the server error when upload fails', async () => {
    vi.mocked(uploadCsv).mockRejectedValue(new Error('Boom: 500'))
    renderScreenWith({ tab: 'csv' })
    const file = new File(['x'], 'broken.csv', { type: 'text/csv' })
    await userEvent.upload(screen.getByLabelText('Upload CSV'), file)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Boom: 500'))
  })
})
