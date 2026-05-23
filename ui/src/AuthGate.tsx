import { ReactNode } from 'react'
import { useAuth } from './hooks/useAuth'
import { LoginPage } from './LoginPage'

/**
 * Renders {children} only when a user session is active. Otherwise:
 *  - while probing /api/auth/me on mount → a thin "Loading…" splash
 *  - if probe returns 401 → the LoginPage
 *
 * Place inside <AuthProvider> at the root of the tree.
 */
export function AuthGate({ children }: { children: ReactNode }) {
  const { user, loading } = useAuth()

  if (loading) {
    return (
      <div className="min-h-screen flex items-center justify-center text-gray-500 text-sm">
        Loading…
      </div>
    )
  }

  if (!user) return <LoginPage />

  return <>{children}</>
}
