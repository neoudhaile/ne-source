// 220px left nav: logo + workspace · 7 nav items · saved searches · user chip.
// Active state highlights the matching ScreenId. The Lead-detail sub-route
// keeps "CRM" highlighted in the nav (`detail` resolves to `crm` upstream).

import {
  useState,
  type MouseEventHandler,
} from 'react'
import {
  LayoutDashboard,
  Plus,
  Activity,
  Users,
  History,
  Zap,
  Settings,
  type LucideIcon,
} from 'lucide-react'
import { theme } from '../theme'
import type { ScreenId } from './routes'

export type SidebarUser = {
  initials: string
  name: string
  role?: string
  isDemo?: boolean
}

export type SidebarProps = {
  active: ScreenId
  onNavigate: (id: ScreenId) => void
  user: SidebarUser
  onLogout: () => void
  // Counts to render in the right gutter of specific nav items
  // (e.g. live=1 → pulsing "1" on Live runs; crm=247 → "247" on CRM).
  badges?: Partial<Record<ScreenId, number | string>>
  // Optional canned-search list. Display only — clicking is a no-op until
  // saved-search persistence ships server-side.
  savedSearches?: string[]
  workspaceName?: string
}

type NavMeta = { id: ScreenId; label: string; Icon: LucideIcon }

const NAV: NavMeta[] = [
  { id: 'home',    label: 'Overview',    Icon: LayoutDashboard },
  { id: 'new',     label: 'New run',     Icon: Plus },
  { id: 'live',    label: 'Live runs',   Icon: Activity },
  { id: 'crm',     label: 'CRM',         Icon: Users },
  { id: 'history', label: 'Run history', Icon: History },
  { id: 'usage',   label: 'API usage',   Icon: Zap },
  { id: 'config',  label: 'Settings',    Icon: Settings },
]

export function Sidebar({
  active,
  onNavigate,
  user,
  onLogout,
  badges = {},
  savedSearches = [],
  workspaceName = 'Broeren Haile',
}: SidebarProps) {
  return (
    <div
      style={{
        width: 220,
        background: theme.bg,
        borderRight: `1px solid ${theme.line}`,
        display: 'flex',
        flexDirection: 'column',
        padding: '14px 10px',
        flexShrink: 0,
      }}
    >
      {/* Logo + workspace */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 9, padding: '4px 8px 16px' }}>
        <div
          aria-hidden="true"
          style={{
            width: 22, height: 22, borderRadius: 6,
            background: `linear-gradient(135deg, ${theme.accent} 0%, ${theme.pink} 100%)`,
            display: 'flex', alignItems: 'center', justifyContent: 'center',
            fontSize: 11, fontWeight: 700, color: '#fff',
          }}
        >
          N
        </div>
        <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.1, minWidth: 0 }}>
          <span style={{ fontSize: 13.5, fontWeight: 600, letterSpacing: -0.3 }}>Ne'Source</span>
          <span style={{ fontSize: 11, color: theme.textMute, marginTop: 2 }}>{workspaceName}</span>
        </div>
      </div>

      {/* Nav */}
      <nav style={{ display: 'flex', flexDirection: 'column', gap: 1 }} aria-label="Primary">
        {NAV.map((item) => (
          <NavItem
            key={item.id}
            item={item}
            active={active === item.id}
            badge={badges[item.id]}
            onClick={() => onNavigate(item.id)}
          />
        ))}
      </nav>

      {/* Saved searches (display-only stub) */}
      {savedSearches.length > 0 && (
        <div style={{ marginTop: 18, padding: '0 8px' }}>
          <div
            style={{
              fontSize: 10.5,
              letterSpacing: 0.6,
              color: theme.textMute,
              textTransform: 'uppercase',
              fontWeight: 600,
              marginBottom: 8,
            }}
          >
            Saved searches
          </div>
          {savedSearches.map((s) => (
            <div
              key={s}
              className="ns-hov"
              style={{
                display: 'flex', alignItems: 'center', gap: 8,
                padding: '4px 4px', borderRadius: 4,
                color: theme.textDim, fontSize: 12.5,
                cursor: 'pointer',
              }}
            >
              <span
                aria-hidden="true"
                style={{ width: 4, height: 4, borderRadius: 2, background: theme.textMute }}
              />
              {s}
            </div>
          ))}
        </div>
      )}

      {/* Demo-mode badge (when applicable) — above the user chip. */}
      {user.isDemo && (
        <div
          aria-label="Demo account"
          style={{
            marginTop: 'auto',
            padding: '6px 10px',
            background: theme.amberSoft,
            border: `1px solid ${theme.amber}44`,
            borderRadius: 6,
            color: theme.amber,
            fontSize: 11,
            fontWeight: 600,
            letterSpacing: 0.4,
            textAlign: 'center',
            marginBottom: 6,
          }}
        >
          DEMO ACCOUNT — no real API cost
        </div>
      )}

      {/* User chip — pinned to bottom (or below the demo banner when shown). */}
      <button
        type="button"
        onClick={onLogout}
        className="ns-hov"
        title="Sign out"
        aria-label={`Sign out (${user.name})`}
        style={{
          marginTop: user.isDemo ? 0 : 'auto',
          display: 'flex',
          alignItems: 'center',
          gap: 8,
          padding: 8,
          borderRadius: 6,
          background: theme.sub,
          border: 'none',
          textAlign: 'left',
          cursor: 'pointer',
          color: theme.text,
          font: 'inherit',
        }}
      >
        <div
          aria-hidden="true"
          style={{
            width: 22, height: 22, borderRadius: 11,
            background: theme.accentSoft,
            color: theme.accentText,
            fontWeight: 600,
            display: 'flex', alignItems: 'center', justifyContent: 'center',
            fontSize: 11,
          }}
        >
          {user.initials}
        </div>
        <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.15, minWidth: 0 }}>
          <span style={{ fontSize: 12, color: theme.text, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {user.name}
          </span>
          {user.role && (
            <span style={{ fontSize: 10.5, color: theme.textMute }}>{user.role}</span>
          )}
        </div>
      </button>
    </div>
  )
}

type NavItemProps = {
  item: NavMeta
  active: boolean
  badge?: number | string
  onClick: MouseEventHandler<HTMLButtonElement>
}

function NavItem({ item, active, badge, onClick }: NavItemProps) {
  const [hover, setHover] = useState(false)
  const Icon = item.Icon
  return (
    <button
      type="button"
      onClick={onClick}
      onMouseEnter={() => setHover(true)}
      onMouseLeave={() => setHover(false)}
      aria-current={active ? 'page' : undefined}
      style={{
        display: 'flex',
        alignItems: 'center',
        gap: 9,
        padding: '6px 8px',
        borderRadius: 5,
        cursor: 'pointer',
        background: active ? theme.hover : hover ? theme.lineSoft : 'transparent',
        color: active ? theme.text : theme.textDim,
        fontSize: 13,
        border: 'none',
        textAlign: 'left',
        font: 'inherit',
        width: '100%',
        transition: 'background 80ms',
      }}
    >
      <span
        aria-hidden="true"
        style={{
          width: 14,
          color: active ? theme.accent : theme.textMute,
          flexShrink: 0,
          display: 'inline-flex',
          alignItems: 'center',
        }}
      >
        <Icon size={14} />
      </span>
      <span style={{ whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis', flex: 1 }}>
        {item.label}
      </span>
      {badge !== undefined && (
        <span
          style={{
            marginLeft: 'auto',
            fontSize: 10.5,
            color: theme.textMute,
            background: theme.sub,
            padding: '1px 6px',
            borderRadius: 4,
            flexShrink: 0,
          }}
        >
          {badge}
        </span>
      )}
    </button>
  )
}

// ── Helpers ─────────────────────────────────────────────────────────────

/**
 * Derive 1-2 char initials from a user record. Uses the part before "@" in the
 * email, splits on `.`/`-`/`_`/space, and joins the first character of the
 * first two segments uppercase. Fallback: first two letters of the email's
 * local part.
 */
export function initialsFor(email: string): string {
  const local = (email.split('@')[0] || email).trim()
  if (!local) return '·'
  const parts = local.split(/[._\-\s]+/).filter(Boolean)
  if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase()
  return local.slice(0, 2).toUpperCase()
}

export function nameFor(email: string): string {
  return email.split('@')[0] || email
}

/**
 * Maps `detail` (Lead detail sub-route) back to `crm` so the Sidebar keeps the
 * CRM nav item highlighted while a lead is open.
 */
export function navHighlightFor(active: ScreenId): ScreenId {
  return active === 'detail' ? 'crm' : active
}
