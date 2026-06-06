import { describe, it, expect } from 'vitest'
import { theme, providerBadges, anim, type ProviderName } from '../theme'

describe('theme tokens', () => {
  it('exposes all surface/text/accent/semantic tokens as #RRGGBB strings', () => {
    const requiredHexKeys = [
      'bg', 'panel', 'sub', 'hover', 'hoverHi', 'line', 'lineSoft',
      'text', 'textDim', 'textMute',
      'accent', 'accentDark', 'accentSoft', 'accentText',
      'green', 'greenSoft', 'amber', 'amberSoft',
      'red', 'redSoft', 'blue', 'blueSoft',
      'cyan', 'cyanSoft', 'pink',
    ] as const
    for (const k of requiredHexKeys) {
      const v = theme[k as keyof typeof theme] as string
      expect(v, `theme.${k}`).toMatch(/^#[0-9A-Fa-f]{6}$/)
    }
  })

  it('exposes Inter Tight + JetBrains Mono font stacks', () => {
    expect(theme.fontSans).toContain('Inter Tight')
    expect(theme.fontMono).toContain('JetBrains Mono')
  })
})

describe('provider badges', () => {
  it('includes every provider name the enrichment waterfall can emit', () => {
    const expected: ProviderName[] = [
      'Places', 'Hunter', 'Apollo', 'Sixtyfour',
      'OpenMart', 'FullEnrich', 'Scrape', 'Claude', 'Zyte', 'CSV',
    ]
    for (const name of expected) {
      expect(providerBadges[name], `providerBadges.${name}`).toBeDefined()
      expect(providerBadges[name].fg).toMatch(/^#[0-9A-Fa-f]{6}$/)
      // bg is fg-with-alpha — 8 hex chars (RGBA) ending in 22 (13% alpha).
      expect(providerBadges[name].bg).toMatch(/^#[0-9A-Fa-f]{6}22$/)
    }
  })
})

describe('animations', () => {
  it('references the keyframes defined in src/index.css', () => {
    expect(anim.blink).toContain('nsBlink')
    expect(anim.spin).toContain('nsSpin')
    expect(anim.pulse).toContain('nsPulse')
    expect(anim.fadeIn).toContain('nsFadeIn')
  })
})
