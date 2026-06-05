// Screen-level components for the multi-screen workspace.
// Each screen receives `route` (its params) and `goto` (navigation).
//
// In this chunk all screens are stubs that render the right header + the
// shared <Placeholder /> body. Subsequent chunks replace each Placeholder with
// the real wiring against the live REST / WebSocket endpoints.

import type { Route, RouteParams, ScreenId } from '../design/routes'
import { Header } from '../design/Header'
import { Placeholder } from './Placeholder'

export type ScreenProps = {
  route: Route
  goto: (screen: ScreenId, params?: RouteParams) => void
}

export function HomeScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="Acquisitions · Sourcing"
        title="Overview"
      />
      <Placeholder note="KPI strip + active-run card + recent activity feed" />
    </ScreenColumn>
  )
}

export function NewRunScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="Sourcing › New run"
        title="New sourcing run"
      />
      <Placeholder note="Search / CSV / Scheduled tabs + run preview" />
    </ScreenColumn>
  )
}

export function LiveRunScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="Live runs"
        title="Live run"
      />
      <Placeholder note="PipelineDag spine + activity feed + streaming leads table" />
    </ScreenColumn>
  )
}

export function CrmScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="CRM"
        title="Leads"
      />
      <Placeholder note="Filterable leads table — system-owned cols from /api/leads, rep-owned cols stubbed" />
    </ScreenColumn>
  )
}

export function LeadDetailScreen({ route }: ScreenProps) {
  const leadId = route.params?.leadId
  return (
    <ScreenColumn>
      <Header
        breadcrumb="CRM › Leads"
        title={leadId ? `Lead ${leadId}` : 'Lead detail'}
      />
      <Placeholder note="Facts + owner contact + company contact + tier reasoning + rep-owned aside + call log" />
    </ScreenColumn>
  )
}

export function HistoryScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="Run history"
        title="Runs"
      />
      <Placeholder note="Run list + run detail with stats grid + providers used + config snapshot" />
    </ScreenColumn>
  )
}

export function UsageScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="Workspace"
        title="API usage"
      />
      <Placeholder note="KPIs + stacked-area daily spend + provider table + field fill grid" />
    </ScreenColumn>
  )
}

export function SettingsScreen(_props: ScreenProps) {
  return (
    <ScreenColumn>
      <Header
        breadcrumb="Settings"
        title="Configuration"
      />
      <Placeholder note="Defaults · Sources · Providers · Notion CRM · Webhooks · Billing · Team" />
    </ScreenColumn>
  )
}

// ── Layout helper ────────────────────────────────────────────────────────

function ScreenColumn({ children }: { children: React.ReactNode }) {
  return (
    <div className="ns-screen" style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      {children}
    </div>
  )
}

// ── Dispatcher ───────────────────────────────────────────────────────────

export function renderScreen(props: ScreenProps) {
  switch (props.route.screen) {
    case 'home':    return <HomeScreen {...props} />
    case 'new':     return <NewRunScreen {...props} />
    case 'live':    return <LiveRunScreen {...props} />
    case 'crm':     return <CrmScreen {...props} />
    case 'detail':  return <LeadDetailScreen {...props} />
    case 'history': return <HistoryScreen {...props} />
    case 'usage':   return <UsageScreen {...props} />
    case 'config':  return <SettingsScreen {...props} />
    default:        return <HomeScreen {...props} />
  }
}
