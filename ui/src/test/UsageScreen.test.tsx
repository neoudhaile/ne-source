import { describe, it, expect } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { UsageScreen } from '../screens/UsageScreen'

describe('UsageScreen — demo banner', () => {
  it('renders an amber demo-data banner so numbers below are not mistaken for live aggregates', () => {
    render(<UsageScreen />)
    const banner = screen.getByRole('note')
    expect(banner).toHaveTextContent('Demo data')
    expect(banner.textContent).toMatch(/aren't captured server-side yet/)
  })
})

describe('UsageScreen — KPIs', () => {
  it('renders all four KPI cards with derived totals', () => {
    render(<UsageScreen />)
    // "Calls" + "Cost" appear in KPI cards AND in the provider table header.
    expect(screen.getAllByText('Calls').length).toBeGreaterThanOrEqual(1)
    expect(screen.getAllByText('Cost').length).toBeGreaterThanOrEqual(1)
    expect(screen.getByText('Avg hit rate')).toBeInTheDocument()
    expect(screen.getByText('Cost / qualified')).toBeInTheDocument()
    // Totals: 4218 + 2814 + 1418 + 2104 + 712 + 1248 + 3104 + 894 = 16,512
    expect(screen.getByText('16,512')).toBeInTheDocument()
    // Cost sum: 168.72 + 337.68 + 113.44 + 168.32 + 128.16 + 274.56 + 124.16 + 35.76 = 1350.80
    expect(screen.getByText('$1350.80')).toBeInTheDocument()
  })
})

describe('UsageScreen — range tabs', () => {
  it('renders 24h / 7d / 30d / 90d with 30d active by default', () => {
    render(<UsageScreen />)
    expect(screen.getByRole('tab', { name: '24h' })).toHaveAttribute('aria-selected', 'false')
    expect(screen.getByRole('tab', { name: '30d' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: '90d' })).toHaveAttribute('aria-selected', 'false')
  })

  it('clicking a tab moves the aria-selected flag', async () => {
    render(<UsageScreen />)
    await userEvent.click(screen.getByRole('tab', { name: '7d' }))
    expect(screen.getByRole('tab', { name: '7d' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: '30d' })).toHaveAttribute('aria-selected', 'false')
  })
})

describe('UsageScreen — provider table', () => {
  it('lists each provider with hit% and cost', () => {
    render(<UsageScreen />)
    // Provider names appear in the table AND the chart legend below.
    expect(screen.getAllByText('Google Places').length).toBeGreaterThanOrEqual(1)
    expect(screen.getAllByText('Apollo').length).toBeGreaterThanOrEqual(1)
    expect(screen.getAllByText('Claude').length).toBeGreaterThanOrEqual(1)
    expect(screen.getByText('100%')).toBeInTheDocument() // Google Places hit rate
    expect(screen.getByText('$337.68')).toBeInTheDocument() // Apollo cost
  })
})

describe('UsageScreen — field waterfall', () => {
  it('groups fields by Owner contact / Company contact / Firmographic', () => {
    render(<UsageScreen />)
    expect(screen.getByText('Owner contact')).toBeInTheDocument()
    expect(screen.getByText('Company contact')).toBeInTheDocument()
    expect(screen.getByText('Firmographic')).toBeInTheDocument()
  })

  it('renders one waterfall row per field with the fill-percent', () => {
    const { container } = render(<UsageScreen />)
    expect(container.querySelector('[data-field="owner_email"]')).not.toBeNull()
    expect(container.querySelector('[data-field="owner_phone"]')).not.toBeNull()
    expect(container.querySelector('[data-field="company_email"]')).not.toBeNull()
    expect(container.querySelector('[data-field="employees"]')).not.toBeNull()
    expect(container.querySelector('[data-field="revenue"]')).not.toBeNull()
  })

  it('includes the legend explaining the bar segments', () => {
    render(<UsageScreen />)
    expect(screen.getByText(/How to read/)).toBeInTheDocument()
    expect(screen.getByText(/1st provider fills/)).toBeInTheDocument()
    expect(screen.getByText(/fallback fills more/)).toBeInTheDocument()
    expect(screen.getByText(/nothing matched/)).toBeInTheDocument()
  })
})
