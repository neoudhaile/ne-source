// Linear-modern app shell. Lives inside <AuthGate> (see main.tsx), so `user`
// is guaranteed non-null when this renders.
//
// Responsibilities (only these):
//   1. Sidebar with the 7 nav items + user chip.
//   2. Route state via useRoute (persisted in localStorage).
//   3. Render the active screen from src/screens.
//
// Everything else — run state, WebSocket connections, the funds-alert modal,
// Notion creds plumbing — lives inside the screen(s) that own it. That keeps
// this file small and the screens self-contained.

import { theme } from './theme'
import { Sidebar, initialsFor, nameFor, navHighlightFor } from './design/Sidebar'
import { useAuth } from './hooks/useAuth'
import { useRoute } from './hooks/useRoute'
import { renderScreen } from './screens'

export default function App() {
  const { user, logout } = useAuth()
  const { route, goto } = useRoute()

  // AuthGate guarantees `user` is non-null when App renders.
  const email = user!.email

  return (
    <div
      style={{
        width: '100%',
        height: '100%',
        background: theme.bg,
        color: theme.text,
        fontFamily: theme.fontSans,
        fontSize: 13,
        lineHeight: 1.45,
        display: 'flex',
        overflow: 'hidden',
        letterSpacing: -0.1,
      }}
    >
      <Sidebar
        active={navHighlightFor(route.screen)}
        onNavigate={(id) => goto(id)}
        user={{
          initials: initialsFor(email),
          name: nameFor(email),
          role: user!.is_admin ? 'Admin' : 'Member',
          isDemo: user!.is_demo,
        }}
        onLogout={() => { void logout() }}
      />
      <div
        key={route.screen}
        style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0, overflow: 'hidden' }}
      >
        {renderScreen({ route, goto })}
      </div>
    </div>
  )
}
