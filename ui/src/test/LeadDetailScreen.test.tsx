import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { LeadDetailScreen } from '../screens/LeadDetailScreen'
import type { DBLead } from '../types'

vi.mock('../api', () => ({
  getLead: vi.fn(),
}))
import { getLead } from '../api'

const baseLead: DBLead = {
  id: 39036,
  company: 'Pacific Crest HVAC',
  city: 'Pasadena',
  industry: 'HVAC',
  tier: 'tier_1',
  tier_reason: 'Owner-operated, 12 yrs, 18 staff, family ownership signals',
  run_id: 65,
  google_maps_url: 'https://maps.google.com/?cid=123',
  owner_name: 'Marcus Reyes',
  company_email: 'info@paccresthvac.com',
  company_phone: '+1 (626) 555-0188',
  owner_email: 'marcus@paccresthvac.com',
  owner_phone: '+1 (626) 555-0142',
  owner_linkedin: 'https://linkedin.com/in/marcus-reyes-hvac',
  employee_count: 18,
  key_staff: null,
  year_established: 2011,
  services_offered: null,
  company_description: null,
  revenue_estimate: '$2.4M',
  certifications: null,
  review_summary: null,
  facebook_url: null,
  yelp_url: null,
  enrichment_meta: {
    owner_email:    { source: 'hunter' },
    owner_phone:    { source: 'sixtyfour' },
    owner_name:     { source: 'openmart' },
    owner_linkedin: { source: 'apollo' },
    company_phone:  { source: 'google_places' },
  },
  generated_subject: null,
  generated_email: null,
}

const routeFor = (leadId: number | string) =>
  ({ screen: 'detail' as const, params: { leadId } })

beforeEach(() => {
  vi.mocked(getLead).mockResolvedValue(baseLead as unknown as Record<string, unknown>)
})

describe('LeadDetailScreen header', () => {
  it('renders the company as the heading and breadcrumb #id', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Pacific Crest HVAC' })).toBeInTheDocument())
    expect(screen.getByText('#39036')).toBeInTheDocument()
  })

  it('breadcrumb "Leads" link navigates to CRM', async () => {
    const goto = vi.fn()
    render(<LeadDetailScreen goto={goto} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByRole('button', { name: 'Leads' })).toBeInTheDocument())
    await userEvent.click(screen.getByRole('button', { name: 'Leads' }))
    expect(goto).toHaveBeenCalledWith('crm')
  })

  it('shows the TierBadge when tier is set', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByText('T1')).toBeInTheDocument())
  })

  it('exposes Email/Call/Open-in-Maps actions when the data is present', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByRole('button', { name: /Email/ })).toBeInTheDocument())
    expect(screen.getByRole('button', { name: /Call/ })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Open in Maps/ })).toBeInTheDocument()
  })

  it('hides actions whose source data is missing', async () => {
    vi.mocked(getLead).mockResolvedValue({ ...baseLead, owner_email: null, owner_phone: null, google_maps_url: null })
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Pacific Crest HVAC' })).toBeInTheDocument())
    expect(screen.queryByRole('button', { name: /Email/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Call/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Open in Maps/ })).not.toBeInTheDocument()
  })
})

describe('LeadDetailScreen MiniFacts', () => {
  it('renders employees, revenue, established, industry', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByText('18')).toBeInTheDocument())
    expect(screen.getByText('$2.4M')).toBeInTheDocument()
    expect(screen.getByText('2011')).toBeInTheDocument()
    expect(screen.getByText('HVAC')).toBeInTheDocument()
  })

  it('falls back to em-dash for null facts', async () => {
    vi.mocked(getLead).mockResolvedValue({
      ...baseLead,
      employee_count: null,
      revenue_estimate: null,
      year_established: null,
      industry: '',
    })
    const { container } = render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Pacific Crest HVAC' })).toBeInTheDocument())
    // At least 4 em-dashes for the 4 missing facts.
    const emdashes = container.querySelectorAll('div')
    let count = 0
    emdashes.forEach((el) => { if (el.textContent === '—') count += 1 })
    expect(count).toBeGreaterThanOrEqual(4)
  })
})

describe('LeadDetailScreen owner contact', () => {
  it('renders each owner field with its ProviderBadge', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByText('marcus@paccresthvac.com')).toBeInTheDocument())
    // ProviderBadge by display name.
    expect(screen.getByText('Hunter')).toBeInTheDocument()      // owner_email source
    expect(screen.getByText('Sixtyfour')).toBeInTheDocument()   // owner_phone source
    expect(screen.getByText('OpenMart')).toBeInTheDocument()    // owner_name source
    expect(screen.getByText('Apollo')).toBeInTheDocument()      // owner_linkedin source
  })

  it('shows em-dash + no badge when a field is missing', async () => {
    vi.mocked(getLead).mockResolvedValue({
      ...baseLead,
      owner_name: null,
      enrichment_meta: { owner_email: { source: 'hunter' } },
    })
    const { container } = render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(container.querySelector('[data-field="name"]')).not.toBeNull())
    const nameField = container.querySelector('[data-field="name"]') as HTMLElement
    expect(nameField.textContent).toContain('—')
  })
})

describe('LeadDetailScreen rep-owned aside', () => {
  it('renders the disclaimer note + stub rows', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(39036)} />)
    await waitFor(() => expect(screen.getByRole('note')).toBeInTheDocument())
    expect(screen.getByRole('note').textContent).toMatch(/Notion/)
    for (const label of ['Status', 'Disposition', 'Assigned to', 'Last contacted', 'Next action']) {
      expect(screen.getByText(label)).toBeInTheDocument()
    }
    expect(screen.getByText('Not captured in-app yet.')).toBeInTheDocument()
  })
})

describe('LeadDetailScreen error / no-id', () => {
  it('shows an alert when leadId is missing', async () => {
    render(<LeadDetailScreen goto={vi.fn()} route={{ screen: 'detail', params: {} }} />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('No lead id in route.'))
  })

  it('shows the server error message when getLead rejects', async () => {
    vi.mocked(getLead).mockRejectedValue(new Error('Lead not found'))
    render(<LeadDetailScreen goto={vi.fn()} route={routeFor(99999)} />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Lead not found'))
  })
})
