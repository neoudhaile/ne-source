/* global React, MicroLabel */
// FieldWaterfall — per DB-field, show the ordered provider chain as a stacked bar
// showing what fraction of leads each provider actually fills, plus the fail tail.

const FIELD_WATERFALL = [
  { field: 'owner_email', group: 'Owner contact', filled: 96, calls: 312,
    chain: [
      { provider: 'OpenMart',   share: 45, color: '#fb7185' },
      { provider: 'Apollo',     share: 28, color: '#60a5fa' },
      { provider: 'Hunter',     share: 14, color: '#4ade80' },
      { provider: 'Sixtyfour',  share: 7,  color: '#818cf8' },
      { provider: 'FullEnrich', share: 2,  color: '#e879f9' },
    ], fail: 4 },
  { field: 'owner_phone', group: 'Owner contact', filled: 81, calls: 312,
    chain: [
      { provider: 'Apollo',     share: 38, color: '#60a5fa' },
      { provider: 'Sixtyfour',  share: 24, color: '#818cf8' },
      { provider: 'Hunter',     share: 10, color: '#4ade80' },
      { provider: 'Places',     share: 9,  color: '#34d399' },
    ], fail: 19 },
  { field: 'owner_linkedin', group: 'Owner contact', filled: 78, calls: 312,
    chain: [
      { provider: 'Apollo',     share: 71, color: '#60a5fa' },
      { provider: 'Claude',     share: 7,  color: '#c084fc' },
    ], fail: 22 },
  { field: 'owner_title', group: 'Owner contact', filled: 92, calls: 312,
    chain: [
      { provider: 'Apollo',     share: 58, color: '#60a5fa' },
      { provider: 'OpenMart',   share: 24, color: '#fb7185' },
      { provider: 'Scrape',     share: 10, color: '#fb923c' },
    ], fail: 8 },
  { field: 'company_email', group: 'Company contact', filled: 88, calls: 312,
    chain: [
      { provider: 'Scrape',     share: 51, color: '#fb923c' },
      { provider: 'Hunter',     share: 22, color: '#4ade80' },
      { provider: 'Apollo',     share: 11, color: '#60a5fa' },
      { provider: 'Claude',     share: 4,  color: '#c084fc' },
    ], fail: 12 },
  { field: 'employees', group: 'Firmographic', filled: 99, calls: 312,
    chain: [
      { provider: 'Places',     share: 41, color: '#34d399' },
      { provider: 'FullEnrich', share: 32, color: '#e879f9' },
      { provider: 'OpenMart',   share: 18, color: '#fb7185' },
      { provider: 'Claude',     share: 8,  color: '#c084fc' },
    ], fail: 1 },
  { field: 'revenue', group: 'Firmographic', filled: 85, calls: 312,
    chain: [
      { provider: 'FullEnrich', share: 48, color: '#e879f9' },
      { provider: 'OpenMart',   share: 22, color: '#fb7185' },
      { provider: 'Claude',     share: 15, color: '#c084fc' },
    ], fail: 15 },
  { field: 'established', group: 'Firmographic', filled: 76, calls: 312,
    chain: [
      { provider: 'Places',     share: 38, color: '#34d399' },
      { provider: 'Scrape',     share: 18, color: '#fb923c' },
      { provider: 'Claude',     share: 20, color: '#c084fc' },
    ], fail: 24 },
];

function FieldWaterfall({ t }) {
  const [hovered, setHovered] = React.useState(null);
  const groups = ['Owner contact', 'Company contact', 'Firmographic'];
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 18 }}>
      <Legend t={t} />
      {groups.map(g => {
        const rows = FIELD_WATERFALL.filter(r => r.group === g);
        if (!rows.length) return null;
        return (
          <div key={g}>
            <div style={{ fontSize: 11, color: t.textMute, letterSpacing: 0.6,
              textTransform: 'uppercase', fontWeight: 600, marginBottom: 10 }}>{g}</div>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
              {rows.map(r => (
                <WaterfallRow key={r.field} t={t} row={r}
                  hovered={hovered} setHovered={setHovered} />
              ))}
            </div>
          </div>
        );
      })}
    </div>
  );
}

function Legend({ t }) {
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 16,
      padding: '10px 14px', background: t.sub, border: `1px solid ${t.line}`,
      borderRadius: 6, fontSize: 11.5, color: t.textDim }}>
      <span>How to read:</span>
      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
        <span style={{ width: 12, height: 8, background: t.accent, borderRadius: 2 }} />
        <span>1st provider fills %</span>
      </span>
      <span style={{ color: t.textMute }}>→</span>
      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
        <span style={{ width: 12, height: 8, background: t.textMute, borderRadius: 2, opacity: .6 }} />
        <span>fallback fills more</span>
      </span>
      <span style={{ color: t.textMute }}>→</span>
      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
        <span style={{ width: 12, height: 8, background: t.line,
          border: `1px dashed ${t.textMute}`, borderRadius: 2 }} />
        <span>nothing matched</span>
      </span>
      <span style={{ marginLeft: 'auto', color: t.textMute }}>
        Sample: last 7d · 1,147 leads enriched
      </span>
    </div>
  );
}

function WaterfallRow({ t, row, hovered, setHovered }) {
  const total = row.chain.reduce((s, c) => s + c.share, 0) + row.fail;
  return (
    <div style={{ display: 'grid', gridTemplateColumns: '140px 1fr 60px 70px',
      alignItems: 'center', gap: 12, padding: '8px 0',
      borderBottom: `1px solid ${t.lineSoft}` }}>
      <span style={{ fontFamily: t.mono, fontSize: 12, color: t.text }}>{row.field}</span>
      <div>
        <div style={{ display: 'flex', height: 22, borderRadius: 4, overflow: 'hidden',
          background: t.bg }}>
          {row.chain.map((c, i) => {
            const pct = (c.share / total) * 100;
            const key = row.field + ':' + c.provider;
            const isHovered = hovered === key;
            return (
              <div key={c.provider}
                onMouseEnter={() => setHovered(key)} onMouseLeave={() => setHovered(null)}
                style={{ width: pct + '%', background: c.color,
                  display: 'flex', alignItems: 'center', justifyContent: 'center',
                  fontSize: 10, color: '#0a0a0a', fontWeight: 600, fontFamily: t.mono,
                  opacity: hovered && !isHovered ? 0.5 : 1,
                  transition: 'opacity 100ms',
                  borderRight: i < row.chain.length - 1 ? `1px solid ${t.bg}` : 'none' }}>
                {pct > 6 && <span>{Math.round(pct)}%</span>}
              </div>
            );
          })}
          {row.fail > 0 && (
            <div style={{ width: (row.fail / total) * 100 + '%',
              background: 'transparent', border: `1px dashed ${t.textMute}`,
              borderLeftWidth: row.chain.length ? 1 : 0,
              display: 'flex', alignItems: 'center', justifyContent: 'center',
              fontSize: 10, color: t.textMute, fontFamily: t.mono }}>
              {(row.fail / total) * 100 > 6 && <span>{row.fail}%</span>}
            </div>
          )}
        </div>
        <div style={{ display: 'flex', gap: 4, marginTop: 5, flexWrap: 'wrap' }}>
          {row.chain.map((c, i) => (
            <span key={c.provider} style={{
              display: 'inline-flex', alignItems: 'center', gap: 4,
              fontSize: 10, fontFamily: t.mono, color: t.textDim }}>
              <span style={{ color: t.textMute }}>{i + 1}</span>
              <span style={{ width: 6, height: 6, borderRadius: 3, background: c.color }} />
              {c.provider}
              {i < row.chain.length - 1 && <span style={{ color: t.textFade, marginLeft: 4 }}>→</span>}
            </span>
          ))}
          {row.fail > 0 && (
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4,
              fontSize: 10, fontFamily: t.mono, color: t.red,
              marginLeft: 4 }}>
              <span>↳</span>fail
            </span>
          )}
        </div>
      </div>
      <span style={{ fontFamily: t.mono, fontSize: 11.5,
        color: row.filled >= 90 ? t.green : row.filled >= 75 ? t.amber : t.red,
        textAlign: 'right' }}>{row.filled}%</span>
      <span style={{ fontFamily: t.mono, fontSize: 11, color: t.textMute,
        textAlign: 'right' }}>{row.calls} calls</span>
    </div>
  );
}

window.FieldWaterfall = FieldWaterfall;
