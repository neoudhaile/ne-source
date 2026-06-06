import { describe, it, expect } from 'vitest'
import { sourceToProviderName, sourceLabel } from '../utils/sources'

describe('sourceToProviderName', () => {
  it.each([
    ['google_places',    'Places'],
    ['domain_recovery',  'Places'],
    ['openmart',         'OpenMart'],
    ['hunter',           'Hunter'],
    ['apollo',           'Apollo'],
    ['sixtyfour',        'Sixtyfour'],
    ['fullenrich',       'FullEnrich'],
    ['scrape',           'Scrape'],
    ['direct',           'Scrape'],
    ['zyte',             'Zyte'],
    ['direct_then_zyte', 'Zyte'],
    ['claude_inferred',  'Claude'],
    ['csv_import',       'CSV'],
  ] as const)('maps %s -> %s', (src, expected) => {
    expect(sourceToProviderName(src)).toBe(expected)
  })

  it('returns null for null / undefined / unknown sources', () => {
    expect(sourceToProviderName(null)).toBeNull()
    expect(sourceToProviderName(undefined)).toBeNull()
    expect(sourceToProviderName('')).toBeNull()
    expect(sourceToProviderName('something_else')).toBeNull()
  })
})

describe('sourceLabel', () => {
  it('returns the canonical brand for mapped sources', () => {
    expect(sourceLabel('openmart')).toBe('OpenMart')
  })
  it('title-cases unknown sources rather than dropping the attribution', () => {
    expect(sourceLabel('company_fallback')).toBe('Company Fallback')
    expect(sourceLabel('something_else_entirely')).toBe('Something Else Entirely')
  })
  it('returns null for null/undefined', () => {
    expect(sourceLabel(null)).toBeNull()
    expect(sourceLabel(undefined)).toBeNull()
  })
})
