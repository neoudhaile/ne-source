// Screen-level components for the multi-screen workspace.
// Each screen receives `route` (its params) and `goto` (navigation).

import { HomeScreen } from './HomeScreen'
import { HistoryScreen } from './HistoryScreen'
import { LeadDetailScreen } from './LeadDetailScreen'
import { CrmScreen } from './CrmScreen'
import { NewRunScreen } from './NewRunScreen'
import { LiveRunScreen } from './LiveRunScreen'
import { UsageScreen } from './UsageScreen'
import { SettingsScreen } from './SettingsScreen'
import type { ScreenProps } from './screen'

export type { ScreenProps }
export {
  HomeScreen,
  HistoryScreen,
  LeadDetailScreen,
  CrmScreen,
  NewRunScreen,
  LiveRunScreen,
  UsageScreen,
  SettingsScreen,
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
    case 'usage':   return <UsageScreen />
    case 'config':  return <SettingsScreen {...props} />
    default:        return <HomeScreen {...props} />
  }
}
