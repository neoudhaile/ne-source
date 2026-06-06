import { describe, it, expect } from 'vitest'
import {
  elapsedSince,
  durationBetween,
  shortDate,
  usd,
  isWithinLastDays,
} from '../utils/format'

describe('elapsedSince', () => {
  const now = new Date('2026-05-28T14:22:00Z')

  it('renders seconds for <1 minute', () => {
    expect(elapsedSince('2026-05-28T14:21:48Z', now)).toBe('12s')
  })
  it('renders minutes for <1 hour', () => {
    expect(elapsedSince('2026-05-28T14:08:00Z', now)).toBe('14m')
  })
  it('renders hours + minutes for <1 day', () => {
    expect(elapsedSince('2026-05-28T11:10:00Z', now)).toBe('3h 12m')
  })
  it('drops the minutes half when it lands on the hour', () => {
    expect(elapsedSince('2026-05-28T11:22:00Z', now)).toBe('3h')
  })
  it('renders days + hours for >=1 day', () => {
    expect(elapsedSince('2026-05-26T10:22:00Z', now)).toBe('2d 4h')
  })
  it('returns em-dash for an invalid timestamp', () => {
    expect(elapsedSince('not a date', now)).toBe('—')
  })
})

describe('durationBetween', () => {
  it('formats m + s for runs under an hour', () => {
    expect(durationBetween('2026-05-28T14:00:00Z', '2026-05-28T14:14:22Z')).toBe('14m 22s')
  })
  it('drops seconds when it lands on the minute', () => {
    expect(durationBetween('2026-05-28T14:00:00Z', '2026-05-28T14:14:00Z')).toBe('14m')
  })
  it('formats h + m for runs over an hour', () => {
    expect(durationBetween('2026-05-28T13:00:00Z', '2026-05-28T14:30:00Z')).toBe('1h 30m')
  })
  it('returns em-dash when end is missing', () => {
    expect(durationBetween('2026-05-28T13:00:00Z', null)).toBe('—')
    expect(durationBetween('2026-05-28T13:00:00Z', undefined)).toBe('—')
  })
})

describe('shortDate', () => {
  it('renders "Apr 24" without time by default', () => {
    expect(shortDate('2026-04-24T18:23:45Z')).toBe('Apr 24')
  })
  it('appends 24h time when withTime=true', () => {
    const out = shortDate('2026-04-24T18:23:45Z', true)
    // Hour ends up timezone-dependent; just assert the date half is present.
    expect(out.startsWith('Apr 24 · ')).toBe(true)
  })
  it('returns em-dash for garbage', () => {
    expect(shortDate('garbage')).toBe('—')
  })
})

describe('usd', () => {
  it('formats cents by default', () => {
    expect(usd(4.81)).toBe('$4.81')
    expect(usd(31.4)).toBe('$31.40')
  })
  it('rounds at the chosen precision', () => {
    expect(usd(0.00345, 3)).toBe('$0.003')
  })
  it('returns em-dash for null/undefined', () => {
    expect(usd(null)).toBe('—')
    expect(usd(undefined)).toBe('—')
  })
})

describe('isWithinLastDays', () => {
  const now = new Date('2026-05-28T14:22:00Z')

  it('returns true for a timestamp inside the window', () => {
    expect(isWithinLastDays('2026-05-25T14:22:00Z', 7, now)).toBe(true)
  })
  it('returns false for a timestamp outside the window', () => {
    expect(isWithinLastDays('2026-05-01T14:22:00Z', 7, now)).toBe(false)
  })
  it('returns false for invalid timestamps', () => {
    expect(isWithinLastDays('nope', 7, now)).toBe(false)
  })
})
