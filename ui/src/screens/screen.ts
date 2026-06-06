// Shared props every screen receives from src/App.tsx.
// Lives in its own file (not index.tsx) so individual screens can import the
// type without creating a cycle through the dispatcher.

import type { Route, RouteParams, ScreenId } from '../design/routes'

export type ScreenProps = {
  route: Route
  goto: (screen: ScreenId, params?: RouteParams) => void
}
