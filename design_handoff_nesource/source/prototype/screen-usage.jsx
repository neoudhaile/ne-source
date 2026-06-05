/* global React, Header, Btn, MicroLabel, Card */

// Mock data — provider usage stats
const PROVIDER_USAGE = [
  { name: 'Google Places', calls: 4218, hitRate: 100, latency: 142, cost: 168.72,
    trend: [12, 14, 11, 15, 13, 16, 18, 17, 19, 21, 18, 20, 22, 24], color: '#34d399' },
  { name: 'Apollo',        calls: 2814, hitRate: 71,  latency: 287, cost: 337.68,
    trend: [8, 10, 12, 11, 13, 14, 15, 13, 16, 17, 18, 16, 18, 20], color: '#60a5fa' },
  { name: 'Hunter',        calls: 1418, hitRate: 64,  latency: 198, cost: 113.44,
    trend: [5, 6, 7, 6, 8, 7, 9, 8, 10, 9, 11, 10, 12, 11], color: '#4ade80' },
  { name: 'OpenMart',      calls: 2104, hitRate: 81,  latency: 212, cost: 168.32,
    trend: [7, 8, 9, 11, 10, 12, 11, 13, 12, 14, 13, 15, 14, 16], color: '#fb7185' },
  { name: 'Sixtyfour',     calls: 712,  hitRate: 58,  latency: 412, cost: 128.16,
    trend: [3, 4, 3, 5, 4, 5, 4, 6, 5, 7, 6, 7, 6, 8], color: '#818cf8' },
  { name: 'FullEnrich',    calls: 1248, hitRate: 76,  latency: 318, cost: 274.56,
    trend: [4, 5, 6, 5, 7, 6, 8, 7, 9, 8, 10, 9, 11, 10], color: '#e879f9' },
  { name: 'Zyte',          calls: 3104, hitRate: 89,  latency: 1240, cost: 124.16,
    trend: [9, 10, 11, 12, 11, 13, 12, 14, 13, 15, 14, 16, 15, 17], color: '#fbbf24' },
  { name: 'Claude',        calls: 894,  hitRate: 92,  latency: 1820, cost: 35.76,
    trend: [2, 3, 2, 4, 3, 4, 3, 5, 4, 6, 5, 6, 5, 7], color: '#c084fc' },
];

function ScreenUsage({ t, goto }) {
  const [range, setRange] = React.useState('30d');
  const totalCalls = PROVIDER_USAGE.reduce((s, p) => s + p.calls, 0);
  const totalCost = PROVIDER_USAGE.reduce((s, p) => s + p.cost, 0);
  const avgHit = Math.round(PROVIDER_USAGE.reduce((s, p) => s + p.hitRate, 0) / PROVIDER_USAGE.length);

  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb="Workspace" title="API usage"
        subtitle={<span style={{ fontSize: 11.5, color: t.textMute,
          background: t.sub, padding: '2px 8px', borderRadius: 4 }}>Real-time</span>}
        actions={
          <div style={{ display: 'flex', gap: 6, padding: 3, background: t.sub,
            border: `1px solid ${t.line}`, borderRadius: 7 }}>
            {[['24h', '24h'], ['7d', '7d'], ['30d', '30d'], ['90d', '90d']].map(([id, l]) => {
              const a = range === id;
              return (
                <span key={id} onClick={() => setRange(id)}
                  style={{ padding: '4px 11px', fontSize: 11.5, borderRadius: 5,
                    background: a ? t.bg : 'transparent',
                    color: a ? t.text : t.textDim, fontWeight: a ? 500 : 400,
                    border: a ? `1px solid ${t.line}` : '1px solid transparent', cursor: 'pointer' }}>{l}</span>
              );
            })}
          </div>
        } />
      <div style={{ flex: 1, padding: 24, overflow: 'auto',
        display: 'flex', flexDirection: 'column', gap: 18 }}>
        {/* KPI row */}
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 12 }}>
          <UsageKpi t={t} label="Calls" value={totalCalls.toLocaleString()}
            delta="+18.2%" up />
          <UsageKpi t={t} label="Cost" value={`$${totalCost.toFixed(2)}`}
            delta="+9.4%" up tone={t.amber} />
          <UsageKpi t={t} label="Avg hit rate" value={`${avgHit}%`}
            delta="+2.1pt" up tone={t.green} />
          <UsageKpi t={t} label="Cost / qualified" value="$0.41"
            delta="−4.0%" down />
        </div>

        {/* Cost-over-time stacked area chart */}
        <Card t={t} title="Spend by provider · daily"
          subtitle={`${range} · stacked by provider`}>
          <StackedAreaChart t={t} />
        </Card>

        {/* Providers table */}
        <Card t={t} padding={0}>
          <div style={{ padding: '14px 18px', borderBottom: `1px solid ${t.line}`,
            display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <div>
              <div style={{ fontSize: 13.5, fontWeight: 600 }}>Provider performance</div>
              <div style={{ fontSize: 11.5, color: t.textMute, marginTop: 2 }}>
                Click to see field-level breakdown
              </div>
            </div>
            <span onClick={() => goto('config', { tab: 'providers' })}
              style={{ fontSize: 12, color: t.accent, cursor: 'pointer', fontWeight: 500 }}>
              Manage providers →
            </span>
          </div>
          <div style={{ display: 'grid',
            gridTemplateColumns: '40px 1.2fr 90px 80px 100px 100px 130px 90px',
            padding: '10px 18px', borderBottom: `1px solid ${t.line}`,
            color: t.textMute, fontSize: 10.5,
            textTransform: 'uppercase', letterSpacing: 0.5, fontWeight: 600 }}>
            <span></span><span>Provider</span><span style={{ textAlign: 'right' }}>Calls</span>
            <span style={{ textAlign: 'right' }}>Hit %</span><span style={{ textAlign: 'right' }}>Latency</span>
            <span style={{ textAlign: 'right' }}>Cost</span><span>Trend · 14d</span>
            <span style={{ textAlign: 'right' }}>$ / hit</span>
          </div>
          {PROVIDER_USAGE.map(p => {
            const dollarPerHit = (p.cost / (p.calls * p.hitRate / 100)).toFixed(3);
            return (
              <div key={p.name} className="ns-row"
                style={{ display: 'grid',
                  gridTemplateColumns: '40px 1.2fr 90px 80px 100px 100px 130px 90px',
                  padding: '11px 18px', borderBottom: `1px solid ${t.lineSoft}`,
                  alignItems: 'center', fontSize: 12.5, cursor: 'pointer' }}>
                <span style={{ width: 10, height: 10, borderRadius: 3, background: p.color,
                  justifySelf: 'center' }} />
                <span style={{ fontWeight: 500 }}>{p.name}</span>
                <span style={{ textAlign: 'right', fontFamily: t.mono, color: t.text }}>
                  {p.calls.toLocaleString()}
                </span>
                <span style={{ textAlign: 'right', fontFamily: t.mono,
                  color: p.hitRate >= 80 ? t.green : p.hitRate >= 65 ? t.amber : t.red }}>
                  {p.hitRate}%
                </span>
                <span style={{ textAlign: 'right', fontFamily: t.mono,
                  color: p.latency < 300 ? t.text : p.latency < 800 ? t.amber : t.red,
                  fontSize: 11.5 }}>
                  {p.latency}ms
                </span>
                <span style={{ textAlign: 'right', fontFamily: t.mono, color: t.amber }}>
                  ${p.cost.toFixed(2)}
                </span>
                <Sparkline data={p.trend} color={p.color} t={t} />
                <span style={{ textAlign: 'right', fontFamily: t.mono, color: t.textDim }}>
                  ${dollarPerHit}
                </span>
              </div>
            );
          })}
        </Card>

        {/* Field fill performance */}
        <Card t={t} title="Field fill performance"
          subtitle="How often each DB field gets populated · which provider wins">
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(2, 1fr)', gap: 18 }}>
            {[
              { field: 'owner_email',   fill: 96, best: 'OpenMart',   bestPct: 45 },
              { field: 'owner_phone',   fill: 81, best: 'Apollo',     bestPct: 38 },
              { field: 'owner_linkedin',fill: 78, best: 'Apollo',     bestPct: 71 },
              { field: 'owner_title',   fill: 92, best: 'Apollo',     bestPct: 58 },
              { field: 'company_email', fill: 88, best: 'Scrape',     bestPct: 51 },
              { field: 'employees',     fill: 99, best: 'Places',     bestPct: 41 },
              { field: 'revenue',       fill: 85, best: 'FullEnrich', bestPct: 48 },
              { field: 'established',   fill: 76, best: 'Places',     bestPct: 38 },
            ].map(f => <FieldFillBar key={f.field} t={t} {...f} />)}
          </div>
        </Card>
      </div>
    </div>
  );
}

function UsageKpi({ t, label, value, delta, up, down, tone }) {
  return (
    <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 10, padding: 16 }}>
      <div style={{ fontSize: 11.5, color: t.textMute }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginTop: 4 }}>
        <span style={{ fontSize: 24, fontWeight: 600, letterSpacing: -0.6, color: tone || t.text }}>{value}</span>
        <span style={{ fontSize: 11.5, color: up ? t.green : t.red }}>{delta}</span>
      </div>
    </div>
  );
}

function Sparkline({ data, color, t }) {
  const max = Math.max(...data);
  const min = Math.min(...data);
  const range = max - min || 1;
  const W = 110, H = 28;
  const stepX = W / (data.length - 1);
  const path = data.map((v, i) => {
    const x = i * stepX;
    const y = H - ((v - min) / range) * H * 0.85 - 2;
    return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`;
  }).join(' ');
  const fillPath = path + ` L${W},${H} L0,${H} Z`;
  return (
    <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`}>
      <path d={fillPath} fill={color} opacity="0.18" />
      <path d={path} stroke={color} strokeWidth="1.5" fill="none" strokeLinecap="round" />
    </svg>
  );
}

function FieldFillBar({ t, field, fill, best, bestPct }) {
  return (
    <div style={{ display: 'grid', gridTemplateColumns: '110px 1fr 50px',
      gap: 10, alignItems: 'center' }}>
      <span style={{ fontFamily: t.mono, fontSize: 11.5, color: t.text }}>{field}</span>
      <div>
        <div style={{ height: 6, background: t.sub, borderRadius: 3, overflow: 'hidden',
          border: `1px solid ${t.line}` }}>
          <div style={{ height: '100%', width: fill + '%',
            background: fill >= 90 ? t.green : fill >= 75 ? t.amber : t.red }} />
        </div>
        <div style={{ fontSize: 10.5, color: t.textMute, marginTop: 3 }}>
          best: <span style={{ color: t.text }}>{best}</span> ({bestPct}%)
        </div>
      </div>
      <span style={{ fontFamily: t.mono, fontSize: 12,
        color: fill >= 90 ? t.green : fill >= 75 ? t.amber : t.red,
        textAlign: 'right' }}>{fill}%</span>
    </div>
  );
}

function StackedAreaChart({ t }) {
  // 30 days of fake stacked data
  const days = 30;
  const series = PROVIDER_USAGE.map((p, idx) => {
    const arr = [];
    for (let i = 0; i < days; i++) {
      arr.push(p.cost / days * (0.6 + 0.8 * Math.sin((i + idx) * 0.3) + Math.random() * 0.3));
    }
    return { name: p.name, color: p.color, values: arr };
  });
  // accumulate stacks
  const stacked = Array.from({ length: days }, (_, i) => {
    let acc = 0;
    return series.map(s => {
      const start = acc;
      acc += s.values[i];
      return { y0: start, y1: acc, color: s.color };
    });
  });
  const maxY = Math.max(...stacked.map(d => d[d.length - 1].y1));
  const W = 1200, H = 220;
  const padL = 30, padR = 20, padT = 12, padB = 28;
  const innerW = W - padL - padR, innerH = H - padT - padB;
  const stepX = innerW / (days - 1);

  // Build a path per provider for the stacked area
  const paths = series.map((s, sIdx) => {
    let topD = '';
    let bottomD = '';
    for (let i = 0; i < days; i++) {
      const x = padL + i * stepX;
      const y1 = padT + (1 - stacked[i][sIdx].y1 / maxY) * innerH;
      topD += (i === 0 ? 'M' : 'L') + `${x.toFixed(1)},${y1.toFixed(1)} `;
    }
    for (let i = days - 1; i >= 0; i--) {
      const x = padL + i * stepX;
      const y0 = padT + (1 - stacked[i][sIdx].y0 / maxY) * innerH;
      bottomD += `L${x.toFixed(1)},${y0.toFixed(1)} `;
    }
    return { d: topD + bottomD + 'Z', color: s.color };
  });

  return (
    <div>
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" height={H}>
        {/* grid */}
        {[0.25, 0.5, 0.75].map(p => (
          <line key={p} x1={padL} x2={W - padR}
            y1={padT + innerH * p} y2={padT + innerH * p}
            stroke={t.lineSoft} strokeWidth="1" />
        ))}
        {/* areas */}
        {paths.map((p, i) => (
          <path key={i} d={p.d} fill={p.color} opacity="0.7" />
        ))}
        {/* baseline */}
        <line x1={padL} x2={W - padR} y1={padT + innerH} y2={padT + innerH}
          stroke={t.line} strokeWidth="1" />
        {/* y-axis labels */}
        {[0, 0.5, 1].map(p => (
          <text key={p} x={padL - 6} y={padT + innerH * (1 - p) + 3}
            fontFamily={t.mono} fontSize="9.5" fill={t.textMute} textAnchor="end">
            ${Math.round(maxY * p)}
          </text>
        ))}
        {/* x-axis labels */}
        {[0, 7, 14, 21, 29].map(i => (
          <text key={i} x={padL + i * stepX} y={H - 8}
            fontFamily={t.mono} fontSize="9.5" fill={t.textMute} textAnchor="middle">
            Apr {28 - i}
          </text>
        ))}
      </svg>
      {/* Legend */}
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, marginTop: 8 }}>
        {PROVIDER_USAGE.map(p => (
          <span key={p.name} style={{ display: 'inline-flex', alignItems: 'center',
            gap: 5, fontSize: 11, color: t.textDim }}>
            <span style={{ width: 10, height: 10, borderRadius: 2, background: p.color, opacity: 0.7 }} />
            {p.name}
          </span>
        ))}
      </div>
    </div>
  );
}

window.ScreenUsage = ScreenUsage;
window.PROVIDER_USAGE_DATA = PROVIDER_USAGE;
