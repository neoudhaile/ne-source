import { describe, it, expect, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Sidebar, initialsFor, nameFor, navHighlightFor } from '../design/Sidebar'
import { Header } from '../design/Header'

const u = { initials: 'NH', name: 'neoudhaile', role: 'Acquisitions' }

const NAV_LABELS = [
  'Overview',
  'New run',
  'Live runs',
  'CRM',
  'Run history',
  'API usage',
  'Settings',
] as const

// ── Sidebar ──────────────────────────────────────────────────────────────

describe('Sidebar nav', () => {
  it('renders all 7 nav items by label', () => {
    render(<Sidebar active="home" onNavigate={() => {}} user={u} onLogout={() => {}} />)
    for (const label of NAV_LABELS) {
      expect(screen.getByRole('button', { name: new RegExp(`^${label}`) })).toBeInTheDocument()
    }
  })

  it('marks the active nav item with aria-current=page', () => {
    render(<Sidebar active="crm" onNavigate={() => {}} user={u} onLogout={() => {}} />)
    const crm = screen.getByRole('button', { name: /^CRM/ })
    expect(crm).toHaveAttribute('aria-current', 'page')
    const overview = screen.getByRole('button', { name: /^Overview/ })
    expect(overview).not.toHaveAttribute('aria-current')
  })

  it('fires onNavigate with the clicked item id', async () => {
    const onNavigate = vi.fn()
    render(<Sidebar active="home" onNavigate={onNavigate} user={u} onLogout={() => {}} />)
    await userEvent.click(screen.getByRole('button', { name: /^Live runs/ }))
    expect(onNavigate).toHaveBeenCalledWith('live')
  })

  it('renders badges on the items provided', () => {
    render(
      <Sidebar
        active="home"
        onNavigate={() => {}}
        user={u}
        onLogout={() => {}}
        badges={{ live: 1, crm: 247 }}
      />,
    )
    const live = screen.getByRole('button', { name: /^Live runs/ })
    const crm = screen.getByRole('button', { name: /^CRM/ })
    expect(live.textContent).toContain('1')
    expect(crm.textContent).toContain('247')
  })

  it('renders no badge when none provided for that item', () => {
    render(<Sidebar active="home" onNavigate={() => {}} user={u} onLogout={() => {}} />)
    const settings = screen.getByRole('button', { name: /^Settings/ })
    // Only label, no trailing number badge
    expect(settings.textContent?.trim()).toBe('Settings')
  })
})

describe('Sidebar user chip', () => {
  it('renders the user initials, name, and role', () => {
    render(<Sidebar active="home" onNavigate={() => {}} user={u} onLogout={() => {}} />)
    expect(screen.getByText('NH')).toBeInTheDocument()
    expect(screen.getByText('neoudhaile')).toBeInTheDocument()
    expect(screen.getByText('Acquisitions')).toBeInTheDocument()
  })

  it('fires onLogout when the chip is clicked', async () => {
    const onLogout = vi.fn()
    render(<Sidebar active="home" onNavigate={() => {}} user={u} onLogout={onLogout} />)
    await userEvent.click(screen.getByRole('button', { name: /Sign out/ }))
    expect(onLogout).toHaveBeenCalledOnce()
  })

  it('omits the role line when role is undefined', () => {
    render(
      <Sidebar
        active="home"
        onNavigate={() => {}}
        user={{ initials: 'NH', name: 'neoudhaile' }}
        onLogout={() => {}}
      />,
    )
    expect(screen.queryByText('Acquisitions')).not.toBeInTheDocument()
  })
})

describe('Sidebar demo badge', () => {
  it('omits the DEMO banner when isDemo is undefined', () => {
    render(<Sidebar active="home" onNavigate={() => {}} user={u} onLogout={() => {}} />)
    expect(screen.queryByLabelText('Demo account')).not.toBeInTheDocument()
  })

  it('shows the DEMO banner when isDemo is true', () => {
    render(
      <Sidebar
        active="home"
        onNavigate={() => {}}
        user={{ ...u, isDemo: true }}
        onLogout={() => {}}
      />,
    )
    const banner = screen.getByLabelText('Demo account')
    expect(banner).toBeInTheDocument()
    expect(banner.textContent).toMatch(/DEMO/)
    expect(banner.textContent).toMatch(/no real API cost/)
  })
})

describe('Sidebar saved searches', () => {
  it('omits the saved-searches section when empty', () => {
    render(<Sidebar active="home" onNavigate={() => {}} user={u} onLogout={() => {}} />)
    expect(screen.queryByText('Saved searches')).not.toBeInTheDocument()
  })

  it('renders saved-searches items when provided', () => {
    render(
      <Sidebar
        active="home"
        onNavigate={() => {}}
        user={u}
        onLogout={() => {}}
        savedSearches={['HVAC · SoCal', 'Pool service · OC']}
      />,
    )
    expect(screen.getByText('Saved searches')).toBeInTheDocument()
    expect(screen.getByText('HVAC · SoCal')).toBeInTheDocument()
    expect(screen.getByText('Pool service · OC')).toBeInTheDocument()
  })
})

// ── Sidebar helpers ──────────────────────────────────────────────────────

describe('initialsFor', () => {
  it.each([
    ['neoudhaile@gmail.com',     'NE'],
    ['rigel@broerenandco.com',   'RI'],
    ['ne.oud@example.com',       'NO'],
    ['ne-oud@example.com',       'NO'],
    ['ne_oud@example.com',       'NO'],
    ['a@b.com',                  'A'],
  ])('derives %s -> %s', (email, expected) => {
    expect(initialsFor(email)).toBe(expected)
  })
})

describe('nameFor', () => {
  it('extracts the email local-part as a display name', () => {
    expect(nameFor('neoudhaile@gmail.com')).toBe('neoudhaile')
    expect(nameFor('rigel@broerenandco.com')).toBe('rigel')
  })
})

describe('navHighlightFor', () => {
  it('keeps CRM highlighted while the Lead-detail sub-route is active', () => {
    expect(navHighlightFor('detail')).toBe('crm')
  })
  it('returns the active id otherwise', () => {
    expect(navHighlightFor('home')).toBe('home')
    expect(navHighlightFor('live')).toBe('live')
    expect(navHighlightFor('config')).toBe('config')
  })
})

// ── Header ───────────────────────────────────────────────────────────────

describe('Header', () => {
  it('renders the title', () => {
    render(<Header title="Overview" />)
    expect(screen.getByText('Overview')).toBeInTheDocument()
  })

  it('renders the breadcrumb above the title when provided', () => {
    render(<Header breadcrumb="Acquisitions · Sourcing" title="Overview" />)
    expect(screen.getByText('Acquisitions · Sourcing')).toBeInTheDocument()
  })

  it('renders the subtitle slot next to the title', () => {
    render(<Header title="Overview" subtitle={<span data-testid="sub">Q2 · YTD</span>} />)
    expect(screen.getByTestId('sub')).toBeInTheDocument()
  })

  it('renders the actions slot on the right', () => {
    render(<Header title="Overview" actions={<button>New run</button>} />)
    expect(screen.getByRole('button', { name: 'New run' })).toBeInTheDocument()
  })

  it('omits breadcrumb element when not provided', () => {
    render(<Header title="Overview" />)
    expect(screen.queryByText(/·/)).not.toBeInTheDocument()
  })
})
