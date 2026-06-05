// Maps the backend's snake_case `enrichment_meta[field].source` values to the
// canonical display ProviderName used by ProviderBadge / theme.providerBadges.
//
// The pipeline emits many internal source labels (e.g. `direct`, `zyte`,
// `direct_then_zyte`) that collapse to a handful of display brands in the
// design. Unknowns return null so callers can choose a fallback.

import type { ProviderName } from '../theme'

const MAP: Record<string, ProviderName> = {
  // Discovery / maps
  google_places: 'Places',
  domain_recovery: 'Places',
  google_maps: 'Places',
  constructed: 'Places',

  // Provider catalog
  openmart: 'OpenMart',
  hunter: 'Hunter',
  apollo: 'Apollo',
  sixtyfour: 'Sixtyfour',
  fullenrich: 'FullEnrich',

  // Scrape paths — all flatten to Scrape except when Zyte was the final
  // fallback that succeeded.
  scrape: 'Scrape',
  direct: 'Scrape',
  zyte: 'Zyte',
  direct_then_zyte: 'Zyte',

  // Claude failsafe
  claude_inferred: 'Claude',
  claude: 'Claude',

  // CSV-sourced fields (CSV import path)
  csv_import: 'CSV',
}

export function sourceToProviderName(source: string | null | undefined): ProviderName | null {
  if (!source) return null
  return MAP[source] ?? null
}

/** Same lookup but with a string fallback so the UI shows _something_ for
 * unknown sources rather than dropping the attribution silently. */
export function sourceLabel(source: string | null | undefined): string | null {
  if (!source) return null
  const known = MAP[source]
  if (known) return known
  // Title-case the unknown — "company_fallback" → "Company fallback"
  return source.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase())
}
