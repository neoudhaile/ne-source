// Design primitives for the Linear-modern redesign.
//
// Each component is a thin port of the prototype's shell.jsx (see
// design_handoff_nesource/source/prototype/shell.jsx). Inline styles consume
// tokens from src/theme.ts; Tailwind is intentionally avoided here so the
// palette has exactly one source of truth.
//
// Text-glyph icons in the prototype (◇, ✓, etc.) are replaced with Lucide
// where they're load-bearing (nav, buttons, feed-card kinds), per the
// design handoff's Fidelity note.

import {
  useState,
  type CSSProperties,
  type ReactNode,
  type MouseEventHandler,
} from 'react'
import {
  Info,
  Check,
  AlertTriangle,
  X,
  Sparkles,
  Minus,
  type LucideIcon,
} from 'lucide-react'
import { theme, providerBadges, anim, type ProviderName } from '../theme'

// ── Btn ───────────────────────────────────────────────────────────────────
// Default = secondary (sub bg, line border, text color).
// `primary` = accent bg, white text, shadow.
// `danger` = redSoft bg, red text.

export type BtnProps = {
  children: ReactNode
  onClick?: MouseEventHandler<HTMLButtonElement>
  primary?: boolean
  danger?: boolean
  size?: 'sm' | 'md'
  icon?: ReactNode
  disabled?: boolean
  type?: 'button' | 'submit'
  title?: string
}

export function Btn({
  children,
  onClick,
  primary,
  danger,
  size = 'md',
  icon,
  disabled,
  type = 'button',
  title,
}: BtnProps) {
  const [hover, setHover] = useState(false)
  const [active, setActive] = useState(false)
  const padding = size === 'sm' ? '5px 10px' : '6px 12px'
  const fontSize = size === 'sm' ? 12 : 12.5
  const baseBg = primary ? theme.accent : danger ? theme.redSoft : theme.sub
  const fg = primary ? '#fff' : danger ? theme.red : theme.text
  const bg = primary
    ? (active ? theme.accentDark : theme.accent)
    : (hover ? theme.hover : baseBg)
  const border = primary ? 'none' : `1px solid ${theme.line}`
  const shadow = primary
    ? `0 1px 2px ${theme.accent}66, inset 0 1px 0 rgba(255,255,255,0.12)`
    : 'none'
  return (
    <button
      type={type}
      title={title}
      onClick={onClick}
      disabled={disabled}
      onMouseEnter={() => setHover(true)}
      onMouseLeave={() => { setHover(false); setActive(false) }}
      onMouseDown={() => setActive(true)}
      onMouseUp={() => setActive(false)}
      style={{
        padding, fontSize, fontWeight: 500,
        background: bg, color: fg, border, borderRadius: 6,
        cursor: disabled ? 'not-allowed' : 'pointer',
        opacity: disabled ? 0.5 : 1,
        display: 'inline-flex', alignItems: 'center', gap: 6,
        letterSpacing: -0.1,
        transition: 'background 90ms, transform 90ms',
        transform: active ? 'translateY(0.5px)' : 'none',
        boxShadow: shadow,
        fontFamily: 'inherit',
      }}
    >
      {icon && <span style={{ display: 'inline-flex', alignItems: 'center' }}>{icon}</span>}
      {children}
    </button>
  )
}

// ── Card ──────────────────────────────────────────────────────────────────

export type CardProps = {
  title?: ReactNode
  subtitle?: ReactNode
  children?: ReactNode
  padding?: number | string
  style?: CSSProperties
}

export function Card({ title, subtitle, children, padding = 16, style }: CardProps) {
  return (
    <div
      style={{
        background: theme.panel,
        border: `1px solid ${theme.line}`,
        borderRadius: 10,
        padding,
        ...style,
      }}
    >
      {(title || subtitle) && (
        <div
          style={{
            display: 'flex',
            alignItems: 'baseline',
            justifyContent: 'space-between',
            marginBottom: 12,
          }}
        >
          {title && <span style={{ fontSize: 13.5, fontWeight: 600 }}>{title}</span>}
          {subtitle && (
            <span style={{ fontSize: 11.5, color: theme.textMute }}>{subtitle}</span>
          )}
        </div>
      )}
      {children}
    </div>
  )
}

// ── MicroLabel ────────────────────────────────────────────────────────────

export function MicroLabel({ children }: { children: ReactNode }) {
  return (
    <div
      style={{
        fontSize: 10.5,
        letterSpacing: 0.6,
        color: theme.textMute,
        textTransform: 'uppercase',
        fontWeight: 600,
      }}
    >
      {children}
    </div>
  )
}

// ── MiniFact ──────────────────────────────────────────────────────────────

export type MiniFactProps = {
  label: ReactNode
  value: ReactNode
  accent?: boolean
}

export function MiniFact({ label, value, accent }: MiniFactProps) {
  return (
    <div
      style={{
        background: theme.sub,
        border: `1px solid ${theme.line}`,
        borderRadius: 8,
        padding: '10px 12px',
      }}
    >
      <div style={{ fontSize: 11, color: theme.textMute }}>{label}</div>
      <div
        style={{
          fontSize: 17,
          fontWeight: 600,
          marginTop: 2,
          color: accent ? theme.accent : theme.text,
          letterSpacing: -0.3,
        }}
      >
        {value}
      </div>
    </div>
  )
}

// ── TierBadge ─────────────────────────────────────────────────────────────
// Tier values come from the backend as strings ('tier_1' | 'tier_2' | 'tier_3'
// | 'hard_remove'). hard_remove is dropped server-side before any UI sees it,
// so this only handles 1–3. Accepts numeric or normalized string for the
// caller's convenience.

export type Tier = 1 | 2 | 3
export type TierLike = Tier | 'tier_1' | 'tier_2' | 'tier_3'

const tierColors: Record<Tier, { bg: string; fg: string }> = {
  1: { bg: theme.greenSoft, fg: theme.green },
  2: { bg: theme.accentSoft, fg: theme.accentText },
  3: { bg: '#21201A', fg: theme.textDim },
}

function normalizeTier(t: TierLike): Tier {
  if (typeof t === 'number') return t
  if (t === 'tier_1') return 1
  if (t === 'tier_2') return 2
  return 3
}

export function TierBadge({ tier }: { tier: TierLike }) {
  const n = normalizeTier(tier)
  const c = tierColors[n]
  return (
    <span
      style={{
        background: c.bg,
        color: c.fg,
        fontSize: 10.5,
        padding: '2px 7px',
        borderRadius: 10,
        fontWeight: 600,
        justifySelf: 'start',
      }}
    >
      T{n}
    </span>
  )
}

// ── CrmPill ───────────────────────────────────────────────────────────────

export type CrmStatus =
  | 'Hot'
  | 'Qualified'
  | 'Contacted'
  | 'Nurture'
  | 'New'
  | 'Disqualified'

const crmColors: Record<CrmStatus, { bg: string; c: string }> = {
  Hot:          { bg: theme.amberSoft,  c: theme.amber },
  Qualified:    { bg: theme.greenSoft,  c: theme.green },
  Contacted:    { bg: theme.blueSoft,   c: theme.blue },
  Nurture:      { bg: theme.accentSoft, c: theme.accentText },
  New:          { bg: theme.cyanSoft,   c: theme.cyan },
  Disqualified: { bg: theme.redSoft,    c: theme.red },
}

export function CrmPill({ status }: { status: CrmStatus }) {
  const c = crmColors[status]
  return (
    <span
      style={{
        background: c.bg,
        color: c.c,
        fontSize: 11,
        padding: '2px 8px',
        borderRadius: 4,
        fontWeight: 500,
        display: 'inline-flex',
        alignItems: 'center',
        gap: 5,
        justifySelf: 'start',
      }}
    >
      <span
        style={{ width: 5, height: 5, borderRadius: 3, background: c.c }}
        aria-hidden="true"
      />
      {status}
    </span>
  )
}

// ── LiveDot ───────────────────────────────────────────────────────────────

export type LiveDotProps = {
  label?: string
  tone?: 'green' | 'amber'
}

export function LiveDot({ label = 'Running', tone = 'green' }: LiveDotProps) {
  const color = tone === 'amber' ? theme.amber : theme.green
  const soft = tone === 'amber' ? theme.amberSoft : theme.greenSoft
  return (
    <span
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 6,
        fontSize: 11.5,
        color,
        background: soft,
        padding: '3px 9px',
        borderRadius: 4,
      }}
    >
      <span
        aria-hidden="true"
        style={{
          width: 5,
          height: 5,
          borderRadius: 3,
          background: color,
          boxShadow: `0 0 8px ${color}`,
          animation: tone === 'amber' ? 'none' : anim.blink,
        }}
      />
      {label}
    </span>
  )
}

// ── FeedCard ──────────────────────────────────────────────────────────────
// Activity-feed line item. Six kinds — info / success / lead / verbose / warn
// / error — each with a colored icon box, the message, and a mono timestamp.

export type FeedKind = 'info' | 'success' | 'lead' | 'verbose' | 'warn' | 'error'

export type FeedEvent = {
  kind: FeedKind
  msg: string
  t?: string
}

const feedToneMap: Record<FeedKind, { c: string; bg: string; Icon: LucideIcon }> = {
  info:    { c: theme.blue,    bg: theme.blueSoft,  Icon: Info },
  success: { c: theme.green,   bg: theme.greenSoft, Icon: Check },
  lead:    { c: theme.cyan,    bg: theme.cyanSoft,  Icon: Sparkles },
  verbose: { c: theme.textDim, bg: theme.sub,       Icon: Minus },
  warn:    { c: theme.amber,   bg: theme.amberSoft, Icon: AlertTriangle },
  error:   { c: theme.red,     bg: theme.redSoft,   Icon: X },
}

export function FeedCard({ ev }: { ev: FeedEvent }) {
  const tone = feedToneMap[ev.kind]
  const Icon = tone.Icon
  return (
    <div
      data-feedkind={ev.kind}
      style={{
        display: 'flex',
        alignItems: 'flex-start',
        gap: 10,
        padding: '7px 0',
        borderBottom: `1px solid ${theme.lineSoft}`,
      }}
    >
      <div
        aria-hidden="true"
        style={{
          width: 22,
          height: 22,
          borderRadius: 5,
          background: tone.bg,
          color: tone.c,
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          flexShrink: 0,
        }}
      >
        <Icon size={12} />
      </div>
      <div style={{ flex: 1, minWidth: 0 }}>
        <div
          style={{
            fontSize: 12,
            color: theme.text,
            overflow: 'hidden',
            textOverflow: 'ellipsis',
            whiteSpace: 'nowrap',
          }}
        >
          {ev.msg}
        </div>
        {ev.t && (
          <div
            style={{
              fontSize: 10.5,
              color: theme.textMute,
              marginTop: 1,
              fontFamily: theme.fontMono,
            }}
          >
            {ev.t}
          </div>
        )}
      </div>
    </div>
  )
}

// ── Spin ──────────────────────────────────────────────────────────────────

export function Spin() {
  return (
    <span
      role="status"
      aria-label="Loading"
      style={{
        display: 'inline-block',
        width: 12,
        height: 12,
        borderRadius: 6,
        border: `1.5px solid ${theme.accent}`,
        borderTopColor: 'transparent',
        animation: anim.spin,
      }}
    />
  )
}

// ── ProviderBadge ─────────────────────────────────────────────────────────
// Renders one of the canonical provider names from the palette. Returns null
// for unknown names (caller decides whether to fall back to a generic chip).

export function ProviderBadge({ name }: { name: ProviderName | string }) {
  const b = (providerBadges as Record<string, { bg: string; fg: string }>)[name]
  if (!b) return null
  return (
    <span
      style={{
        background: b.bg,
        color: b.fg,
        fontSize: 10,
        padding: '1px 7px',
        borderRadius: 9,
        fontWeight: 500,
      }}
    >
      {name}
    </span>
  )
}
