import { describe, it, expect, vi, beforeEach } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import App from '../App'
import { AuthProvider } from '../hooks/useAuth'
import { _clearPersistedRouteForTests } from '../hooks/useRoute'

// Mock useAuth so App renders without a real session probe. The AuthProvider
// itself is bypassed in favor of a synchronous in-test context value.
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

describe('App shell', () => {
  beforeEach(() => {
    _clearPersistedRouteForTests()
  })

  it('renders the sidebar with all 7 nav items', () => {
    render(
      <AuthProvider>
        <App />
      </AuthProvider>,
    )
    for (const label of ['Overview', 'New run', 'Live runs', 'CRM', 'Run history', 'API usage', 'Settings']) {
      expect(screen.getByRole('button', { name: new RegExp(`^${label}`) })).toBeInTheDocument()
    }
  })

  it('starts on the Overview screen by default', () => {
    render(
      <AuthProvider>
        <App />
      </AuthProvider>,
    )
    expect(screen.getByRole('heading', { name: 'Overview' })).toBeInTheDocument()
  })

  it('clicking a nav item switches the rendered screen', async () => {
    render(
      <AuthProvider>
        <App />
      </AuthProvider>,
    )
    await userEvent.click(screen.getByRole('button', { name: /^CRM/ }))
    // Header title "Leads" appears on the CRM screen.
    expect(screen.getByRole('heading', { name: 'Leads' })).toBeInTheDocument()
  })

  it('renders the user chip with initials derived from the email', () => {
    render(
      <AuthProvider>
        <App />
      </AuthProvider>,
    )
    expect(screen.getByText('NE')).toBeInTheDocument()
    expect(screen.getByText('neoudhaile')).toBeInTheDocument()
    // Admin role shown.
    expect(screen.getByText('Admin')).toBeInTheDocument()
  })

  it('clicking the Lead-detail sub-route keeps CRM nav highlighted', async () => {
    render(
      <AuthProvider>
        <App />
      </AuthProvider>,
    )
    // Drive into CRM, then simulate detail by using the route hook directly via localStorage.
    window.localStorage.setItem(
      'nesource.route',
      JSON.stringify({ screen: 'detail', params: { leadId: 'L-3401' } }),
    )
    // Re-render to read the new persisted route.
    render(
      <AuthProvider>
        <App />
      </AuthProvider>,
    )
    const crm = screen.getAllByRole('button', { name: /^CRM/ })
    // Multiple Sidebars exist after second render — the latest one must mark CRM active.
    expect(crm[crm.length - 1]).toHaveAttribute('aria-current', 'page')
  })
})
