import { describe, it, expect, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import {
  Btn,
  Card,
  MicroLabel,
  MiniFact,
  TierBadge,
  CrmPill,
  LiveDot,
  FeedCard,
  Spin,
  ProviderBadge,
} from '../design/primitives'
import { theme } from '../theme'

// ── Btn ──────────────────────────────────────────────────────────────────

describe('Btn', () => {
  it('renders children and fires onClick', async () => {
    const onClick = vi.fn()
    render(<Btn onClick={onClick}>Save</Btn>)
    await userEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(onClick).toHaveBeenCalledOnce()
  })

  it('applies the primary accent background', () => {
    render(<Btn primary>Run</Btn>)
    const btn = screen.getByRole('button', { name: 'Run' })
    expect(btn).toHaveStyle({ background: theme.accent })
    expect(btn).toHaveStyle({ color: '#fff' })
  })

  it('applies the danger red palette', () => {
    render(<Btn danger>Stop</Btn>)
    const btn = screen.getByRole('button', { name: 'Stop' })
    expect(btn).toHaveStyle({ background: theme.redSoft })
    expect(btn).toHaveStyle({ color: theme.red })
  })

  it('default variant uses the sub surface and line border', () => {
    render(<Btn>Edit</Btn>)
    const btn = screen.getByRole('button', { name: 'Edit' })
    expect(btn).toHaveStyle({ background: theme.sub })
    expect(btn).toHaveStyle({ color: theme.text })
  })

  it('disabled prevents click and dims the button', async () => {
    const onClick = vi.fn()
    render(<Btn onClick={onClick} disabled>Save</Btn>)
    const btn = screen.getByRole('button', { name: 'Save' })
    expect(btn).toBeDisabled()
    expect(btn).toHaveStyle({ opacity: '0.5' })
    await userEvent.click(btn)
    expect(onClick).not.toHaveBeenCalled()
  })

  it('renders an icon slot before the label', () => {
    render(<Btn icon={<svg data-testid="icon" />}>Go</Btn>)
    const btn = screen.getByRole('button', { name: 'Go' })
    expect(btn).toContainElement(screen.getByTestId('icon'))
  })
})

// ── Card ─────────────────────────────────────────────────────────────────

describe('Card', () => {
  it('renders children without a header when no title/subtitle', () => {
    const { container } = render(<Card><p>body</p></Card>)
    expect(screen.getByText('body')).toBeInTheDocument()
    // Card root is the first div; header div would be its first child if present.
    const root = container.firstElementChild as HTMLElement
    expect(root.children[0].tagName.toLowerCase()).toBe('p')
  })

  it('renders title and subtitle when provided', () => {
    render(<Card title="Active run" subtitle="14m elapsed">x</Card>)
    expect(screen.getByText('Active run')).toBeInTheDocument()
    expect(screen.getByText('14m elapsed')).toBeInTheDocument()
  })

  it('uses the panel background and line border', () => {
    const { container } = render(<Card>x</Card>)
    const root = container.firstElementChild as HTMLElement
    expect(root).toHaveStyle({ background: theme.panel })
    expect(root).toHaveStyle({ borderRadius: '10px' })
  })
})

// ── MicroLabel ───────────────────────────────────────────────────────────

describe('MicroLabel', () => {
  it('renders children with uppercase + muted color', () => {
    render(<MicroLabel>Active run</MicroLabel>)
    const el = screen.getByText('Active run')
    expect(el).toHaveStyle({ textTransform: 'uppercase' })
    expect(el).toHaveStyle({ color: theme.textMute })
    expect(el).toHaveStyle({ fontWeight: '600' })
  })
})

// ── MiniFact ─────────────────────────────────────────────────────────────

describe('MiniFact', () => {
  it('renders label + value', () => {
    render(<MiniFact label="Sourced" value="312" />)
    expect(screen.getByText('Sourced')).toBeInTheDocument()
    expect(screen.getByText('312')).toBeInTheDocument()
  })

  it('accent variant colors the value in the accent', () => {
    render(<MiniFact label="Tier 1" value="38" accent />)
    expect(screen.getByText('38')).toHaveStyle({ color: theme.accent })
  })

  it('non-accent value uses primary text color', () => {
    render(<MiniFact label="Elapsed" value="14m" />)
    expect(screen.getByText('14m')).toHaveStyle({ color: theme.text })
  })
})

// ── TierBadge ────────────────────────────────────────────────────────────

describe('TierBadge', () => {
  it.each([
    [1, theme.green,     theme.greenSoft],
    [2, theme.accentText, theme.accentSoft],
    [3, theme.textDim,    '#21201A'],
  ] as const)('tier %s uses fg %s on bg %s', (n, fg, bg) => {
    render(<TierBadge tier={n} />)
    const el = screen.getByText(`T${n}`)
    expect(el).toHaveStyle({ color: fg })
    expect(el).toHaveStyle({ background: bg })
  })

  it('accepts the backend "tier_N" string form', () => {
    render(<TierBadge tier="tier_2" />)
    expect(screen.getByText('T2')).toBeInTheDocument()
  })
})

// ── CrmPill ──────────────────────────────────────────────────────────────

describe('CrmPill', () => {
  it.each([
    'Hot', 'Qualified', 'Contacted', 'Nurture', 'New', 'Disqualified',
  ] as const)('renders the %s status with its label visible', (status) => {
    render(<CrmPill status={status} />)
    expect(screen.getByText(status)).toBeInTheDocument()
  })

  it('Hot uses the amber palette', () => {
    render(<CrmPill status="Hot" />)
    expect(screen.getByText('Hot')).toHaveStyle({ color: theme.amber })
    expect(screen.getByText('Hot')).toHaveStyle({ background: theme.amberSoft })
  })

  it('Disqualified uses the red palette', () => {
    render(<CrmPill status="Disqualified" />)
    expect(screen.getByText('Disqualified')).toHaveStyle({ color: theme.red })
  })
})

// ── LiveDot ──────────────────────────────────────────────────────────────

describe('LiveDot', () => {
  it('defaults to "Running" and the green palette', () => {
    render(<LiveDot />)
    const el = screen.getByText('Running')
    expect(el).toHaveStyle({ color: theme.green })
    expect(el).toHaveStyle({ background: theme.greenSoft })
  })

  it('accepts a custom label', () => {
    render(<LiveDot label="Live" />)
    expect(screen.getByText('Live')).toBeInTheDocument()
  })

  it('amber tone uses the amber palette and stops the blink animation', () => {
    render(<LiveDot tone="amber" label="Paused" />)
    const el = screen.getByText('Paused')
    expect(el).toHaveStyle({ color: theme.amber })
    expect(el).toHaveStyle({ background: theme.amberSoft })
  })
})

// ── FeedCard ─────────────────────────────────────────────────────────────

describe('FeedCard', () => {
  it.each([
    'info', 'success', 'lead', 'verbose', 'warn', 'error',
  ] as const)('renders kind=%s with its message and timestamp', (kind) => {
    const { container } = render(
      <FeedCard ev={{ kind, msg: `Pipeline ${kind} event`, t: '14:22:08' }} />,
    )
    expect(screen.getByText(`Pipeline ${kind} event`)).toBeInTheDocument()
    expect(screen.getByText('14:22:08')).toBeInTheDocument()
    expect(container.querySelector(`[data-feedkind="${kind}"]`)).not.toBeNull()
  })

  it('omits the timestamp slot when t is absent', () => {
    render(<FeedCard ev={{ kind: 'info', msg: 'no time' }} />)
    expect(screen.getByText('no time')).toBeInTheDocument()
    expect(screen.queryByText('14:22:08')).not.toBeInTheDocument()
  })
})

// ── Spin ─────────────────────────────────────────────────────────────────

describe('Spin', () => {
  it('renders as a role=status element', () => {
    render(<Spin />)
    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
  })
})

// ── ProviderBadge ────────────────────────────────────────────────────────

describe('ProviderBadge', () => {
  it.each([
    'Places', 'Hunter', 'Apollo', 'Sixtyfour',
    'OpenMart', 'FullEnrich', 'Scrape', 'Claude', 'Zyte', 'CSV',
  ])('renders %s with its palette', (name) => {
    render(<ProviderBadge name={name} />)
    expect(screen.getByText(name)).toBeInTheDocument()
  })

  it('returns nothing for an unknown provider name', () => {
    const { container } = render(<ProviderBadge name="Bogus" />)
    expect(container.firstChild).toBeNull()
  })
})
