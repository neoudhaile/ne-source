// Screen header strip: optional breadcrumb above an 18px/600 title,
// optional subtitle slot for status pills, optional actions slot on the right.

import type { ReactNode } from 'react'
import { theme } from '../theme'

export type HeaderProps = {
  breadcrumb?: ReactNode
  title: ReactNode
  subtitle?: ReactNode
  actions?: ReactNode
}

export function Header({ breadcrumb, title, subtitle, actions }: HeaderProps) {
  return (
    <div
      style={{
        borderBottom: `1px solid ${theme.line}`,
        padding: '14px 24px',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        flexShrink: 0,
      }}
    >
      <div style={{ minWidth: 0 }}>
        {breadcrumb && (
          <div style={{ fontSize: 11.5, color: theme.textMute, marginBottom: 4 }}>
            {breadcrumb}
          </div>
        )}
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <h1
            style={{
              margin: 0,
              fontSize: 18,
              fontWeight: 600,
              letterSpacing: -0.4,
              lineHeight: 1.2,
            }}
          >
            {title}
          </h1>
          {subtitle}
        </div>
      </div>
      {actions && (
        <div style={{ display: 'flex', gap: 6, flexShrink: 0 }}>{actions}</div>
      )}
    </div>
  )
}
