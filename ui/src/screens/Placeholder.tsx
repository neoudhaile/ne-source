// Body content for screens whose real wiring lands in a subsequent chunk.
// Visible so the new shell is browse-able end-to-end while screens fill in
// one at a time. Each stub will eventually delete the <Placeholder /> and
// replace it with the real layout.

import { theme } from '../theme'

export function Placeholder({ note }: { note?: string }) {
  return (
    <div
      style={{
        flex: 1,
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        flexDirection: 'column',
        gap: 8,
        padding: 40,
        color: theme.textMute,
        fontSize: 13,
      }}
    >
      <div style={{ fontSize: 28, fontWeight: 600, letterSpacing: -0.5, color: theme.text }}>
        Coming in next chunk.
      </div>
      {note && <div style={{ fontSize: 12.5, color: theme.textMute }}>{note}</div>}
    </div>
  )
}
