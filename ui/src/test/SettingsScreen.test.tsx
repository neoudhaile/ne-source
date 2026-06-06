import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { SettingsScreen } from '../screens/SettingsScreen'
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
  updateConfig: vi.fn(),
}))
import { getConfig, updateConfig } from '../api'

const mockConfig: Config = {
  industries: ['HVAC', 'Pool Service'],
  cities: ['Pasadena, CA', 'Anaheim, CA'],
  min_reviews: 20,
  min_rating: 4.0,
  geo_radius_miles: 25,
  max_leads_per_run: 200,
}

const routeFor = (tab?: string) => ({ screen: 'config' as const, params: tab ? { tab } : {} })

function renderSettings(tab?: string) {
  return render(
    <AuthProvider>
      <SettingsScreen goto={vi.fn()} route={routeFor(tab)} />
    </AuthProvider>,
  )
}

beforeEach(() => {
  vi.mocked(getConfig).mockResolvedValue(mockConfig)
  vi.mocked(updateConfig).mockResolvedValue(mockConfig)
  window.localStorage.clear()
})

describe('SettingsScreen — sub-nav', () => {
  it('defaults to the Defaults section', async () => {
    renderSettings()
    expect(await screen.findByText('Pipeline defaults')).toBeInTheDocument()
  })

  it('honors route.params.tab=notion', async () => {
    renderSettings('notion')
    expect(await screen.findByRole('heading', { name: 'Notion CRM' })).toBeInTheDocument()
  })

  it('clicking a sub-nav item swaps the section', async () => {
    renderSettings()
    await userEvent.click(screen.getByRole('button', { name: /Industries · Cities/ }))
    expect(await screen.findByText('Industries & cities')).toBeInTheDocument()
  })

  it('the active sub-nav item carries aria-current=page', async () => {
    renderSettings('notion')
    const item = screen.getByRole('button', { name: /Notion CRM/ })
    expect(item).toHaveAttribute('aria-current', 'page')
  })
})

describe('SettingsScreen — Defaults', () => {
  it('pre-fills the form from /api/config', async () => {
    renderSettings()
    await waitFor(() => expect(screen.getByLabelText('Min reviews')).toHaveValue(20))
    expect(screen.getByLabelText('Min rating')).toHaveValue(4)
    expect(screen.getByLabelText('Geo radius (mi)')).toHaveValue(25)
    expect(screen.getByLabelText('Max leads / run')).toHaveValue(200)
  })

  it('Save changes calls updateConfig with edited values', async () => {
    vi.mocked(updateConfig).mockResolvedValue({ ...mockConfig, min_reviews: 50 })
    renderSettings()
    await waitFor(() => expect(screen.getByLabelText('Min reviews')).toHaveValue(20))
    const input = screen.getByLabelText('Min reviews')
    await userEvent.clear(input)
    await userEvent.type(input, '50')
    await userEvent.click(screen.getByRole('button', { name: /Save changes/ }))
    await waitFor(() =>
      expect(updateConfig).toHaveBeenCalledWith(expect.objectContaining({ min_reviews: 50 })),
    )
  })

  it('surfaces an updateConfig rejection in the alert banner', async () => {
    vi.mocked(updateConfig).mockRejectedValue(new Error('Forbidden'))
    renderSettings()
    await waitFor(() => expect(screen.getByLabelText('Min reviews')).toHaveValue(20))
    await userEvent.click(screen.getByRole('button', { name: /Save changes/ }))
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Forbidden'))
  })
})

describe('SettingsScreen — Sources', () => {
  it('renders the configured industries and cities', async () => {
    renderSettings('sources')
    await waitFor(() => expect(screen.getByText('HVAC')).toBeInTheDocument())
    expect(screen.getByText('Pool Service')).toBeInTheDocument()
    expect(screen.getByText('Pasadena, CA')).toBeInTheDocument()
  })

  it('removing an industry filters it out of the chip list', async () => {
    renderSettings('sources')
    await waitFor(() => expect(screen.getByText('HVAC')).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: 'Remove HVAC' }))
    expect(screen.queryByText('HVAC')).not.toBeInTheDocument()
    expect(screen.getByText('Pool Service')).toBeInTheDocument()
  })

  it('typing an industry + clicking Add adds it', async () => {
    renderSettings('sources')
    await waitFor(() => expect(screen.getByText('HVAC')).toBeInTheDocument())
    const input = screen.getByLabelText('Add industry…')
    await userEvent.type(input, 'Plumbing')
    await userEvent.click(screen.getAllByRole('button', { name: /Add/ })[0])
    expect(screen.getByText('Plumbing')).toBeInTheDocument()
  })

  it('Save changes posts the full chip set', async () => {
    renderSettings('sources')
    await waitFor(() => expect(screen.getByText('HVAC')).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: 'Remove HVAC' }))
    await userEvent.click(screen.getByRole('button', { name: /Save changes/ }))
    await waitFor(() =>
      expect(updateConfig).toHaveBeenCalledWith(expect.objectContaining({
        industries: ['Pool Service'],
      })),
    )
  })
})

describe('SettingsScreen — Providers', () => {
  it('renders the read-only waterfall list', async () => {
    renderSettings('providers')
    expect(await screen.findByRole('heading', { name: 'Enrichment providers' })).toBeInTheDocument()
    expect(screen.getByText('Google Places')).toBeInTheDocument()
    expect(screen.getByText('OpenMart')).toBeInTheDocument()
    expect(screen.getByText('Claude failsafe')).toBeInTheDocument()
  })

  it('shows nominal cost per call mono-styled', async () => {
    renderSettings('providers')
    await screen.findByRole('heading', { name: 'Enrichment providers' })
    expect(screen.getAllByText('$0.04 / call').length).toBeGreaterThan(0)
    expect(screen.getByText('$0.22 / call')).toBeInTheDocument()
  })
})

describe('SettingsScreen — Notion CRM', () => {
  it('pre-fills from localStorage scoped to the user', async () => {
    window.localStorage.setItem('nesource.notion.apiKey:1', 'secret_pre_existing')
    window.localStorage.setItem('nesource.notion.databaseId:1', 'db_abc_123')
    renderSettings('notion')
    const apiInput = await screen.findByLabelText('Notion API key')
    const dbInput = screen.getByLabelText('Notion database id')
    expect(apiInput).toHaveValue('secret_pre_existing')
    expect(dbInput).toHaveValue('db_abc_123')
  })

  it('Save writes to localStorage under the user-scoped keys', async () => {
    renderSettings('notion')
    const apiInput = await screen.findByLabelText('Notion API key')
    await userEvent.type(apiInput, 'secret_xyz')
    await userEvent.type(screen.getByLabelText('Notion database id'), 'db_new')
    await userEvent.click(screen.getByRole('button', { name: /Save changes/ }))
    expect(window.localStorage.getItem('nesource.notion.apiKey:1')).toBe('secret_xyz')
    expect(window.localStorage.getItem('nesource.notion.databaseId:1')).toBe('db_new')
  })

  it('show/hide toggle flips the API key input type', async () => {
    renderSettings('notion')
    const apiInput = await screen.findByLabelText('Notion API key')
    expect(apiInput).toHaveAttribute('type', 'password')
    await userEvent.click(screen.getByRole('button', { name: 'show' }))
    expect(apiInput).toHaveAttribute('type', 'text')
    await userEvent.click(screen.getByRole('button', { name: 'hide' }))
    expect(apiInput).toHaveAttribute('type', 'password')
  })
})

describe('SettingsScreen — stubs', () => {
  it.each([
    ['webhooks', 'Webhooks · Slack'],
    ['billing',  'Billing · USDC'],
    ['team',     'Team · access'],
  ])('renders the %s placeholder', async (tab, title) => {
    renderSettings(tab)
    expect(await screen.findByRole('heading', { name: title })).toBeInTheDocument()
    expect(screen.getByText('Not yet wired.')).toBeInTheDocument()
  })
})
