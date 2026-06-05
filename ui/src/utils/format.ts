// Small formatters used across screens. Each is pure and deterministic — tests
// can pass `now` explicitly to control "elapsed" / "ago" outputs.

const SECOND = 1000
const MINUTE = 60 * SECOND
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR

/**
 * Human-readable elapsed time. <60s -> "12s", <60m -> "14m", <24h -> "3h 12m",
 * else "2d 4h".
 */
export function elapsedSince(startISO: string, now: Date = new Date()): string {
  const start = new Date(startISO).getTime()
  if (!Number.isFinite(start)) return '—'
  const ms = Math.max(0, now.getTime() - start)
  if (ms < MINUTE) return `${Math.floor(ms / SECOND)}s`
  if (ms < HOUR) return `${Math.floor(ms / MINUTE)}m`
  if (ms < DAY) {
    const h = Math.floor(ms / HOUR)
    const m = Math.floor((ms % HOUR) / MINUTE)
    return m ? `${h}h ${m}m` : `${h}h`
  }
  const d = Math.floor(ms / DAY)
  const h = Math.floor((ms % DAY) / HOUR)
  return h ? `${d}d ${h}h` : `${d}d`
}

/**
 * Wall-clock duration between two ISO timestamps. Same shape as elapsedSince.
 */
export function durationBetween(startISO: string, endISO: string | null | undefined): string {
  if (!endISO) return '—'
  const start = new Date(startISO).getTime()
  const end = new Date(endISO).getTime()
  if (!Number.isFinite(start) || !Number.isFinite(end)) return '—'
  const ms = Math.max(0, end - start)
  if (ms < MINUTE) return `${Math.floor(ms / SECOND)}s`
  if (ms < HOUR) {
    const m = Math.floor(ms / MINUTE)
    const s = Math.floor((ms % MINUTE) / SECOND)
    return s ? `${m}m ${s}s` : `${m}m`
  }
  const h = Math.floor(ms / HOUR)
  const m = Math.floor((ms % HOUR) / MINUTE)
  return m ? `${h}h ${m}m` : `${h}h`
}

/**
 * "Apr 24" / "Apr 24 · 14:22 PT" style. `withTime: true` adds the time half.
 */
export function shortDate(iso: string, withTime = false): string {
  const d = new Date(iso)
  if (!Number.isFinite(d.getTime())) return '—'
  const month = d.toLocaleString('en-US', { month: 'short' })
  const day = d.getDate()
  if (!withTime) return `${month} ${day}`
  const time = d.toLocaleString('en-US', { hour: '2-digit', minute: '2-digit', hour12: false })
  return `${month} ${day} · ${time}`
}

/**
 * "$4.81" / "$31.42". Uses cents precision by default; pass `precision=3` for
 * sub-cent rendering (per-step cost values can dip to ~$0.003).
 */
export function usd(value: number | null | undefined, precision = 2): string {
  if (value == null || !Number.isFinite(value)) return '—'
  return `$${value.toFixed(precision)}`
}

/**
 * Rolls a flat list of runs to a per-day sum of `inserted` for the last N days.
 * Days with no runs are 0. Returned newest-last (chart-friendly).
 */
export function isWithinLastDays(iso: string, days: number, now: Date = new Date()): boolean {
  const t = new Date(iso).getTime()
  if (!Number.isFinite(t)) return false
  return now.getTime() - t <= days * DAY
}
