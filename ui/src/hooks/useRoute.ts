// Route state for the multi-screen workspace. One source of truth for
// `{screen, params}`, persisted to localStorage so reloads keep your place.
//
// This is intentionally NOT react-router. The app has 8 logical screens and a
// single Lead-detail sub-route — a deeper router would be over-engineered.
// If/when we need deep links, this hook becomes the place to swap.

import { useCallback, useEffect, useState } from 'react'
import type { Route, RouteParams, ScreenId } from '../design/routes'

const LS_KEY = 'nesource.route'

const VALID: readonly ScreenId[] = [
  'home', 'new', 'live', 'crm', 'detail', 'history', 'usage', 'config',
] as const

function loadRoute(): Route {
  if (typeof window === 'undefined') return { screen: 'home', params: {} }
  try {
    const raw = window.localStorage.getItem(LS_KEY)
    if (!raw) return { screen: 'home', params: {} }
    const parsed = JSON.parse(raw) as Partial<Route>
    const screen = parsed.screen
    if (screen && VALID.includes(screen)) {
      return { screen, params: parsed.params ?? {} }
    }
  } catch {
    /* fall through to default */
  }
  return { screen: 'home', params: {} }
}

function persist(route: Route): void {
  if (typeof window === 'undefined') return
  try {
    window.localStorage.setItem(LS_KEY, JSON.stringify(route))
  } catch {
    /* localStorage may be full or disabled; failure is non-fatal. */
  }
}

export function useRoute() {
  const [route, setRoute] = useState<Route>(() => loadRoute())

  useEffect(() => {
    persist(route)
  }, [route])

  const goto = useCallback((screen: ScreenId, params: RouteParams = {}) => {
    setRoute({ screen, params })
  }, [])

  return { route, goto, setRoute }
}

// Test seam — clears the persisted route. Production code should not call this.
export function _clearPersistedRouteForTests(): void {
  if (typeof window === 'undefined') return
  window.localStorage.removeItem(LS_KEY)
}
