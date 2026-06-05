// Design tokens for the Linear-modern redesign.
// Source of truth: design_handoff_nesource/README.md (#design-tokens) and
// design_handoff_nesource/source/prototype/tokens.js.
//
// Production ships ONE accent (violet) and ONE density (regular). The prototype's
// accent/density switcher is intentionally not ported — it was a design-exploration
// affordance, not a product feature.
//
// Components consume these as inline `style={{ background: theme.panel }}` values,
// matching the prototype. Tailwind is used only for layout (flex/grid/padding); colors
// and typography come from this module so the palette has one definition.

export const theme = {
  // Surfaces
  bg: '#08090A',
  panel: '#0E0F11',
  sub: '#131416',
  hover: '#1A1B1E',
  hoverHi: '#22232A',
  line: '#1F2024',
  lineSoft: '#181A1D',

  // Text
  text: '#EEF0F3',
  textDim: '#9BA0AB',
  textMute: '#5D6370',

  // Accent (violet)
  accent: '#7B6CF6',
  accentDark: '#5849C7',
  accentSoft: '#1F1A39',
  accentText: '#A99CFF',

  // Semantic
  green: '#3FCF8E',
  greenSoft: '#0E2820',
  amber: '#F2B544',
  amberSoft: '#2A1F0C',
  red: '#F26D6D',
  redSoft: '#2A1010',
  blue: '#5E9CF7',
  blueSoft: '#0F1A2B',
  cyan: '#5BE9D3',
  cyanSoft: '#0C2426',
  pink: '#F58AD0',

  // Typography
  fontSans: "'Inter Tight', 'Inter', -apple-system, BlinkMacSystemFont, system-ui, sans-serif",
  fontMono: "'JetBrains Mono', ui-monospace, Menlo, monospace",
} as const

export type Theme = typeof theme

// Provider source-badge palette. Per the design spec: badge renders as `fg` text
// on a `bg` (13% alpha) tint, ~10px, in a 9px-radius pill.
//
// Keys MUST match the canonical provider names emitted in pipeline events
// (see SOURCE_BADGES in the old LeadsTable for the mapping from snake_case
// enrichment_meta sources to these display names — we'll re-host that mapping
// alongside the components that consume it).
export const providerBadges = {
  Places:     { bg: '#10b98122', fg: '#34d399' },
  Hunter:     { bg: '#22c55e22', fg: '#4ade80' },
  Apollo:     { bg: '#3b82f622', fg: '#60a5fa' },
  Sixtyfour:  { bg: '#6366f122', fg: '#818cf8' },
  OpenMart:   { bg: '#f43f5e22', fg: '#fb7185' },
  FullEnrich: { bg: '#d946ef22', fg: '#e879f9' },
  Scrape:     { bg: '#f9731622', fg: '#fb923c' },
  Claude:     { bg: '#a855f722', fg: '#c084fc' },
  Zyte:       { bg: '#f59e0b22', fg: '#fbbf24' },
  CSV:        { bg: '#06b6d422', fg: '#22d3ee' },
} as const

export type ProviderName = keyof typeof providerBadges

// Animation keyframe names. Definitions live in src/index.css so they're
// available globally. Use these constants in inline style `animation` props so
// the names never drift.
export const anim = {
  blink: 'nsBlink 1.4s infinite',
  spin: 'nsSpin 0.9s linear infinite',
  pulse: 'nsPulse 1.6s linear infinite',
  fadeIn: 'nsFadeIn 180ms ease-out',
} as const
