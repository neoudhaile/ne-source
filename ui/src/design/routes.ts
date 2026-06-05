// Route IDs and human-readable nav metadata for the Linear-modern redesign.
//
// The full surface from design_handoff_nesource/README.md §Screens is 8 routes:
// Overview, New run, Live runs, CRM, Lead detail, Run history, API usage,
// Settings. `detail` is a sub-route of CRM (no top-level nav entry, but Sidebar
// highlights "crm" when the active route is "detail").

export type ScreenId =
  | 'home'
  | 'new'
  | 'live'
  | 'crm'
  | 'detail'
  | 'history'
  | 'usage'
  | 'config'

export type RouteParams = {
  // CRM lead detail
  leadId?: number | string
  // Settings sub-tab
  tab?: string
  // New-run tab
  newTab?: 'search' | 'csv' | 'sched'
  // Live run drill-down (if absent, LiveRunScreen picks the first active run)
  runId?: number | string
}

export type Route = {
  screen: ScreenId
  params?: RouteParams
}
