import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { CrmScreen } from '../screens/CrmScreen'
import type { DBLead } from '../types'

vi.mock('../api', () => ({
  getLeads: vi.fn(),
}))
import { getLeads } from '../api'

const mockLead = (overrides: Partial<DBLead> = {}): DBLead => ({
  id: 1,
  company: 'Lead A',
  city: 'Pasadena',
  industry: 'HVAC',
  tier: 'tier_1',
  tier_reason: null,
  run_id: 1,
  google_maps_url: null,
  owner_name: 'Owner A',
  company_email: null,
  company_phone: null,
  owner_email: 'a@example.com',
  owner_phone: '+1 (626) 555-0142',
  owner_linkedin: null,
  employee_count: null,
  key_staff: null,
  year_established: null,
  services_offered: null,
  company_description: null,
  revenue_estimate: '$1M',
  certifications: null,
  review_summary: null,
  facebook_url: null,
  yelp_url: null,
  enrichment_meta: null,
  generated_subject: null,
  generated_email: null,
  ...overrides,
})

const mockLeads: DBLead[] = [
  mockLead({ id: 1, company: 'Pacific Crest HVAC', tier: 'tier_1', industry: 'HVAC', city: 'Pasadena', owner_name: 'Marcus Reyes' }),
  mockLead({ id: 2, company: 'Sunbelt Pool Care', tier: 'tier_2', industry: 'Pool Service', city: 'Anaheim', owner_name: 'Diego Martinez' }),
  mockLead({ id: 3, company: 'Verdant Grounds', tier: 'tier_3', industry: 'Landscaping', city: 'Riverside', owner_name: 'Sarah Chen' }),
]

const emptyRoute = { route: { screen: 'crm' as const, params: {} } }

beforeEach(() => {
  vi.mocked(getLeads).mockResolvedValue(mockLeads as unknown as Record<string, unknown>[])
})

describe('CrmScreen list', () => {
  it('shows "Loading leads…" before the fetch resolves', async () => {
    vi.mocked(getLeads).mockImplementation(() => new Promise(() => {})) // never resolves
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    expect(await screen.findByText('Loading leads…')).toBeInTheDocument()
  })

  it('renders one row per lead with company, industry+city, owner', async () => {
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    expect(screen.getByText('Sunbelt Pool Care')).toBeInTheDocument()
    expect(screen.getByText('Verdant Grounds')).toBeInTheDocument()
    expect(screen.getByText('Marcus Reyes')).toBeInTheDocument()
    expect(screen.getByText('HVAC · Pasadena')).toBeInTheDocument()
  })

  it('clicking a row navigates to detail with leadId', async () => {
    const goto = vi.fn()
    render(<CrmScreen goto={goto} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    await userEvent.click(screen.getByText('Pacific Crest HVAC'))
    expect(goto).toHaveBeenCalledWith('detail', { leadId: 1 })
  })

  it('shows empty state when there are no rows after filtering', async () => {
    vi.mocked(getLeads).mockResolvedValue([])
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('No leads match.')).toBeInTheDocument())
  })
})

describe('CrmScreen tier filter', () => {
  it('counts each tier across the loaded set', async () => {
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('tab', { name: /^All/ })).toBeInTheDocument())
    expect(screen.getByRole('tab', { name: /^All/ }).textContent).toMatch(/3/)
    expect(screen.getByRole('tab', { name: /^Tier 1/ }).textContent).toMatch(/1/)
    expect(screen.getByRole('tab', { name: /^Tier 2/ }).textContent).toMatch(/1/)
    expect(screen.getByRole('tab', { name: /^Tier 3/ }).textContent).toMatch(/1/)
  })

  it('clicking a tier chip narrows the table', async () => {
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    await userEvent.click(screen.getByRole('tab', { name: /^Tier 1/ }))
    expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument()
    expect(screen.queryByText('Sunbelt Pool Care')).not.toBeInTheDocument()
    expect(screen.queryByText('Verdant Grounds')).not.toBeInTheDocument()
  })
})

describe('CrmScreen search', () => {
  it('filters rows on company / owner / industry / city case-insensitively', async () => {
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    const input = screen.getByLabelText('Search leads')
    await userEvent.type(input, 'sunbelt')
    expect(screen.queryByText('Pacific Crest HVAC')).not.toBeInTheDocument()
    expect(screen.getByText('Sunbelt Pool Care')).toBeInTheDocument()

    await userEvent.clear(input)
    await userEvent.type(input, 'landscaping')
    expect(screen.queryByText('Sunbelt Pool Care')).not.toBeInTheDocument()
    expect(screen.getByText('Verdant Grounds')).toBeInTheDocument()
  })
})

describe('CrmScreen pagination', () => {
  it('shows "Load more" only when the initial fetch returned a full page', async () => {
    // Less than CRM_PAGE_SIZE (200) → hasMore=false → no button.
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    expect(screen.queryByRole('button', { name: /Load more/ })).not.toBeInTheDocument()
  })

  it('shows + clicks "Load more" when initial returns a full page', async () => {
    // 200 mock rows → expect Load more
    const full = Array.from({ length: 200 }, (_, i) => mockLead({ id: i + 1, company: `Lead ${i + 1}` }))
    vi.mocked(getLeads).mockResolvedValueOnce(full as unknown as Record<string, unknown>[])
    const second = Array.from({ length: 5 }, (_, i) => mockLead({ id: 1000 + i, company: `Extra ${i + 1}` }))
    vi.mocked(getLeads).mockResolvedValueOnce(second as unknown as Record<string, unknown>[])

    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Lead 1')).toBeInTheDocument())
    const btn = screen.getByRole('button', { name: /Load more/ })
    await userEvent.click(btn)
    await waitFor(() => expect(screen.getByText('Extra 1')).toBeInTheDocument())
    expect(getLeads).toHaveBeenCalledWith(200, 200)
  })
})

describe('CrmScreen status column', () => {
  it('renders a Notion chip per row in place of the rep-owned status', async () => {
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByText('Pacific Crest HVAC')).toBeInTheDocument())
    // 3 mock rows → 3 Notion chips.
    const chips = screen.getAllByText('Notion')
    expect(chips).toHaveLength(3)
  })
})

describe('CrmScreen error', () => {
  it('shows the error banner when getLeads rejects', async () => {
    vi.mocked(getLeads).mockRejectedValue(new Error('Boom'))
    render(<CrmScreen goto={vi.fn()} {...emptyRoute} />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Boom'))
  })
})
