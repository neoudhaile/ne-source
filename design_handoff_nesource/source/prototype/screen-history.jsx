/* global React, NS_DATA, Header, Btn, MicroLabel, Card */

const RUNS = [
  {
    id: 1041, status: 'running', startedAt: 'Today · 14:22 PT', duration: '14m 22s',
    label: 'HVAC + Pools · SoCal',
    inserted: 247, total: 312, geoSkip: 18, dupes: 6, cost: '$4.81',
    industries: ['HVAC', 'Pool Service', 'Landscaping'],
    cities: ['Pasadena, CA', 'Anaheim, CA', 'Long Beach, CA'],
  },
  {
    id: 1040, status: 'complete', startedAt: 'Today · 06:00 PT', duration: '17m 04s',
    label: 'Plumbing + Roofing · LA Basin',
    inserted: 184, total: 224, geoSkip: 28, dupes: 12, cost: '$5.92',
    industries: ['Plumbing', 'Roofing'],
    cities: ['Glendale, CA', 'Burbank, CA', 'Santa Monica, CA'],
  },
  {
    id: 1039, status: 'complete', startedAt: 'Apr 27 · 06:00 PT', duration: '12m 49s',
    label: 'Dental · OC',
    inserted: 96, total: 142, geoSkip: 32, dupes: 14, cost: '$3.21',
    industries: ['Dental Practice'],
    cities: ['Irvine, CA', 'Anaheim, CA', 'Costa Mesa, CA'],
  },
  {
    id: 1038, status: 'failed', startedAt: 'Apr 26 · 18:30 PT', duration: '4m 02s',
    label: 'Auto repair · LB',
    inserted: 12, total: 68, geoSkip: 4, dupes: 2, cost: '$0.42',
    error: 'Apollo provider returned 429 — rate limited mid-batch',
    industries: ['Auto Repair'],
    cities: ['Long Beach, CA', 'Torrance, CA'],
  },
  {
    id: 1037, status: 'complete', startedAt: 'Apr 26 · 06:00 PT', duration: '21m 11s',
    label: 'Commercial cleaning · SoCal',
    inserted: 312, total: 401, geoSkip: 44, dupes: 28, cost: '$8.74',
    industries: ['Commercial Cleaning', 'Janitorial'],
    cities: ['Pasadena, CA', 'Anaheim, CA', 'Long Beach, CA', 'Santa Monica, CA', 'Irvine, CA'],
  },
  {
    id: 1036, status: 'complete', startedAt: 'Apr 25 · 06:00 PT', duration: '18m 33s',
    label: 'Electrical · SoCal',
    inserted: 218, total: 287, geoSkip: 38, dupes: 24, cost: '$6.18',
    industries: ['Electrical'],
    cities: ['Torrance, CA', 'El Segundo, CA', 'Long Beach, CA'],
  },
  {
    id: 1035, status: 'paused', startedAt: 'Apr 24 · 14:00 PT', duration: '8m 14s',
    label: 'CSV · pool_service_targets.csv',
    inserted: 78, total: 187, geoSkip: 0, dupes: 31, cost: '$2.14',
    note: 'Paused on insufficient USDC balance',
    industries: ['Pool Service'],
    cities: ['CSV upload'],
  },
];

function ScreenHistory({ t, goto }) {
  const [filter, setFilter] = React.useState('all');
  const [openId, setOpenId] = React.useState(1040);

  const filtered = filter === 'all' ? RUNS : RUNS.filter(r => r.status === filter);

  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb="Run history" title="Runs"
        subtitle={<span style={{ fontSize: 11.5, color: t.textMute,
          background: t.sub, padding: '2px 8px', borderRadius: 4 }}>{filtered.length} runs · last 7d</span>}
        actions={<>
          <Btn t={t} icon="⤓">Export logs</Btn>
          <Btn t={t} primary icon="▶" onClick={() => goto('new')}>New run</Btn>
        </>}
      />
      {/* filter chips */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 14, padding: '12px 24px',
        borderBottom: `1px solid ${t.line}` }}>
        <div style={{ display: 'flex', gap: 3, padding: 3, background: t.sub,
          border: `1px solid ${t.line}`, borderRadius: 7 }}>
          {[['all', 'All', 7], ['running', 'Running', 1], ['complete', 'Complete', 4],
            ['failed', 'Failed', 1], ['paused', 'Paused', 1]].map(([id, label, n]) => {
            const a = filter === id;
            return (
              <span key={id} onClick={() => setFilter(id)}
                style={{ padding: '4px 11px', fontSize: 11.5, borderRadius: 5,
                  background: a ? t.bg : 'transparent',
                  color: a ? t.text : t.textDim,
                  fontWeight: a ? 500 : 400,
                  border: a ? `1px solid ${t.line}` : '1px solid transparent',
                  display: 'inline-flex', gap: 6, alignItems: 'center', cursor: 'pointer' }}>
                {label} <span style={{ color: t.textMute, fontSize: 10.5 }}>{n}</span>
              </span>
            );
          })}
        </div>
        <div style={{ marginLeft: 'auto', display: 'flex', gap: 14,
          fontSize: 11.5, color: t.textDim }}>
          <SummaryChip t={t} label="Inserted · 7d" value="1,147" />
          <SummaryChip t={t} label="Total cost" value="$31.42" tone={t.amber} />
          <SummaryChip t={t} label="Avg / run" value="$4.49" />
        </div>
      </div>
      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '1.1fr 1fr', minHeight: 0 }}>
        <div style={{ overflow: 'auto', borderRight: `1px solid ${t.line}` }}>
          {filtered.map(r => (
            <RunRow key={r.id} t={t} run={r} open={openId === r.id}
              onClick={() => setOpenId(r.id)} onView={() => r.status === 'running' && goto('live')} />
          ))}
        </div>
        <RunDetail t={t} run={RUNS.find(r => r.id === openId)} goto={goto} />
      </div>
    </div>
  );
}

function SummaryChip({ t, label, value, tone }) {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.1 }}>
      <span style={{ fontSize: 10.5, color: t.textMute, letterSpacing: 0.5 }}>{label}</span>
      <span style={{ fontSize: 14, fontWeight: 600, color: tone || t.text, marginTop: 2 }}>{value}</span>
    </div>
  );
}

function RunRow({ t, run, open, onClick }) {
  const dotColor = run.status === 'running' ? t.green :
                   run.status === 'complete' ? t.green :
                   run.status === 'failed' ? t.red :
                   run.status === 'paused' ? t.amber : t.textMute;
  const statusLabel = run.status === 'running' ? 'Running' :
                      run.status === 'complete' ? 'Complete' :
                      run.status === 'failed' ? 'Failed' : 'Paused';
  return (
    <div onClick={onClick}
      style={{ display: 'grid', gridTemplateColumns: '32px 1fr auto',
        padding: '14px 24px', gap: 14,
        borderBottom: `1px solid ${t.lineSoft}`,
        background: open ? t.hover : 'transparent',
        borderLeft: open ? `2px solid ${t.accent}` : '2px solid transparent',
        cursor: 'pointer', alignItems: 'center', transition: 'background 80ms' }}>
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
        <span style={{ width: 8, height: 8, borderRadius: 4, background: dotColor,
          boxShadow: run.status === 'running' ? `0 0 8px ${dotColor}` : 'none',
          animation: run.status === 'running' ? 'nsBlink 1.4s infinite' : 'none' }} />
      </div>
      <div style={{ minWidth: 0 }}>
        <div style={{ display: 'flex', alignItems: 'baseline', gap: 10 }}>
          <span style={{ fontSize: 13.5, fontWeight: 600, fontFamily: t.mono }}>#{run.id}</span>
          <span style={{ fontSize: 13, color: t.text, overflow: 'hidden',
            textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{run.label}</span>
        </div>
        <div style={{ display: 'flex', gap: 14, marginTop: 4, fontSize: 11.5, color: t.textMute }}>
          <span>{run.startedAt}</span>
          <span style={{ color: t.textFade }}>·</span>
          <span>{run.duration}</span>
          <span style={{ color: t.textFade }}>·</span>
          <span style={{ color: dotColor }}>{statusLabel}</span>
        </div>
      </div>
      <div style={{ textAlign: 'right', minWidth: 110 }}>
        <div style={{ fontSize: 14, fontWeight: 600, fontFamily: t.mono,
          color: run.status === 'failed' ? t.red : t.text }}>
          {run.inserted}<span style={{ color: t.textMute, fontWeight: 400 }}> / {run.total}</span>
        </div>
        <div style={{ fontSize: 11, color: t.amber, fontFamily: t.mono, marginTop: 2 }}>{run.cost}</div>
      </div>
    </div>
  );
}

function RunDetail({ t, run, goto }) {
  if (!run) return null;
  const dotColor = run.status === 'running' ? t.green :
                   run.status === 'complete' ? t.green :
                   run.status === 'failed' ? t.red : t.amber;
  return (
    <div style={{ overflow: 'auto', padding: 24, display: 'flex',
      flexDirection: 'column', gap: 16 }}>
      <div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span style={{ fontFamily: t.mono, fontSize: 11, color: t.textMute,
            letterSpacing: 0.6, textTransform: 'uppercase' }}>Run #{run.id}</span>
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5,
            fontSize: 11, color: dotColor,
            background: run.status === 'running' || run.status === 'complete' ? t.greenSoft
              : run.status === 'failed' ? t.redSoft : t.amberSoft,
            padding: '2px 8px', borderRadius: 4 }}>
            <span style={{ width: 5, height: 5, borderRadius: 3, background: dotColor }} />
            {run.status[0].toUpperCase() + run.status.slice(1)}
          </span>
        </div>
        <div style={{ fontSize: 20, fontWeight: 600, marginTop: 6, letterSpacing: -0.4 }}>{run.label}</div>
        <div style={{ fontSize: 12, color: t.textDim, marginTop: 2 }}>
          {run.startedAt} · {run.duration}
        </div>
      </div>

      {/* Stats grid */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 10 }}>
        <DetailStat t={t} label="Inserted"  value={run.inserted} tone={t.green} />
        <DetailStat t={t} label="Total"     value={run.total} />
        <DetailStat t={t} label="Geo skip"  value={run.geoSkip} />
        <DetailStat t={t} label="Dupes"     value={run.dupes} />
        <DetailStat t={t} label="Tier 1"    value={Math.round(run.inserted * 0.15)} tone={t.accent} />
        <DetailStat t={t} label="Tier 2"    value={Math.round(run.inserted * 0.28)} />
        <DetailStat t={t} label="Tier 3"    value={Math.round(run.inserted * 0.25)} />
        <DetailStat t={t} label="Cost"      value={run.cost} tone={t.amber} mono />
      </div>

      {run.error && (
        <div style={{ padding: 12, background: t.redSoft, border: `1px solid ${t.red}44`,
          borderRadius: 6, fontSize: 12, color: t.text, display: 'flex', gap: 10 }}>
          <span style={{ color: t.red }}>×</span>
          <div>
            <div style={{ fontWeight: 600, color: t.red, marginBottom: 3 }}>Run failed</div>
            <div style={{ color: t.textDim }}>{run.error}</div>
          </div>
        </div>
      )}
      {run.note && (
        <div style={{ padding: 12, background: t.amberSoft, border: `1px solid ${t.amber}44`,
          borderRadius: 6, fontSize: 12, color: t.textDim, display: 'flex', gap: 10 }}>
          <span style={{ color: t.amber }}>!</span>{run.note}
        </div>
      )}

      <ProvidersUsed t={t} run={run} goto={goto} />

      <div>
        <MicroLabel t={t}>Config snapshot</MicroLabel>
        <div style={{ marginTop: 8, display: 'flex', flexDirection: 'column', gap: 8 }}>
          <ConfigRow t={t} label="Industries">
            <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4 }}>
              {run.industries.map(i => (
                <span key={i} style={{ background: t.sub, color: t.text, border: `1px solid ${t.line}`,
                  padding: '2px 8px', borderRadius: 10, fontSize: 11 }}>{i}</span>
              ))}
            </div>
          </ConfigRow>
          <ConfigRow t={t} label="Cities">
            <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4 }}>
              {run.cities.map(c => (
                <span key={c} style={{ background: t.sub, color: t.textDim, border: `1px solid ${t.line}`,
                  padding: '2px 8px', borderRadius: 10, fontSize: 11 }}>{c}</span>
              ))}
            </div>
          </ConfigRow>
          <ConfigRow t={t} label="Radius"><span style={{ fontFamily: t.mono, color: t.text }}>25 mi</span></ConfigRow>
          <ConfigRow t={t} label="Min rating · reviews"><span style={{ fontFamily: t.mono, color: t.text }}>4.0 · 20+</span></ConfigRow>
        </div>
      </div>

      <div style={{ display: 'flex', gap: 8, marginTop: 4 }}>
        {run.status === 'running' && (
          <Btn t={t} primary icon="◉" onClick={() => goto('live')}>View live</Btn>
        )}
        {run.status !== 'running' && (
          <Btn t={t} primary icon="☷" onClick={() => goto('crm')}>Open leads</Btn>
        )}
        <Btn t={t} icon="⤓">Tier-1 CSV</Btn>
        <Btn t={t} icon="📜">Logs</Btn>
        <Btn t={t} icon="↺">Re-run</Btn>
      </div>
    </div>
  );
}

function DetailStat({ t, label, value, tone, mono }) {
  return (
    <div style={{ background: t.sub, border: `1px solid ${t.line}`, borderRadius: 8, padding: '10px 12px' }}>
      <div style={{ fontSize: 10.5, color: t.textMute }}>{label}</div>
      <div style={{ fontSize: 16, fontWeight: 600, marginTop: 2,
        color: tone || t.text, fontFamily: mono ? t.mono : 'inherit',
        letterSpacing: -0.3 }}>{value}</div>
    </div>
  );
}

function ConfigRow({ t, label, children }) {
  return (
    <div style={{ display: 'grid', gridTemplateColumns: '120px 1fr',
      alignItems: 'center', padding: '6px 0',
      borderBottom: `1px solid ${t.lineSoft}` }}>
      <span style={{ fontSize: 11.5, color: t.textMute }}>{label}</span>
      <div style={{ fontSize: 12.5 }}>{children}</div>
    </div>
  );
}

function ProvidersUsed({ t, run, goto }) {
  // Per-run provider usage. Scale roughly with run size; failed run gets partial.
  const factor = run.inserted / 247;
  const rows = [
    { name: 'Google Places', calls: Math.round(312 * factor), hits: Math.round(312 * factor),     cost: 12.48 * factor, color: '#34d399' },
    { name: 'Apollo',        calls: Math.round(287 * factor), hits: Math.round(287 * 0.69 * factor), cost: 34.44 * factor, color: '#60a5fa' },
    { name: 'Hunter',        calls: Math.round(198 * factor), hits: Math.round(198 * 0.45 * factor), cost:  7.12 * factor, color: '#4ade80' },
    { name: 'OpenMart',      calls: Math.round(220 * factor), hits: Math.round(220 * 0.78 * factor), cost: 11.84 * factor, color: '#fb7185' },
    { name: 'Sixtyfour',     calls: Math.round( 64 * factor), hits: Math.round( 64 * 0.55 * factor), cost: 11.52 * factor, color: '#818cf8' },
    { name: 'FullEnrich',    calls: Math.round( 84 * factor), hits: Math.round( 84 * 0.71 * factor), cost: 18.48 * factor, color: '#e879f9' },
    { name: 'Zyte',          calls: Math.round(312 * factor), hits: Math.round(312 * 0.92 * factor), cost: 12.48 * factor, color: '#fbbf24' },
    { name: 'Claude',        calls: Math.round( 41 * factor), hits: Math.round( 41 * 0.94 * factor), cost:  1.64 * factor, color: '#c084fc' },
  ];
  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', marginBottom: 8 }}>
        <MicroLabel t={t}>Providers used</MicroLabel>
        <span onClick={() => goto('usage')} style={{ fontSize: 11.5, color: t.accent,
          cursor: 'pointer', fontWeight: 500 }}>API usage →</span>
      </div>
      <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 8, overflow: 'hidden' }}>
        <div style={{ display: 'grid',
          gridTemplateColumns: '16px 1.2fr 65px 65px 70px 90px',
          padding: '8px 12px', borderBottom: `1px solid ${t.line}`,
          color: t.textMute, fontSize: 10,
          textTransform: 'uppercase', letterSpacing: 0.5, fontWeight: 600 }}>
          <span></span><span>Provider</span>
          <span style={{ textAlign: 'right' }}>Calls</span>
          <span style={{ textAlign: 'right' }}>Hits</span>
          <span style={{ textAlign: 'right' }}>Hit %</span>
          <span style={{ textAlign: 'right' }}>Cost</span>
        </div>
        {rows.map((p, i) => {
          const pct = p.calls === 0 ? 0 : Math.round((p.hits / p.calls) * 100);
          return (
            <div key={p.name} style={{ display: 'grid',
              gridTemplateColumns: '16px 1.2fr 65px 65px 70px 90px',
              padding: '7px 12px',
              borderBottom: i < rows.length - 1 ? `1px solid ${t.lineSoft}` : 'none',
              alignItems: 'center', fontSize: 12 }}>
              <span style={{ width: 8, height: 8, borderRadius: 2, background: p.color,
                justifySelf: 'center' }} />
              <span>{p.name}</span>
              <span style={{ textAlign: 'right', fontFamily: t.mono, color: t.text }}>{p.calls}</span>
              <span style={{ textAlign: 'right', fontFamily: t.mono, color: t.textDim }}>{p.hits}</span>
              <span style={{ textAlign: 'right', fontFamily: t.mono,
                color: pct >= 80 ? t.green : pct >= 60 ? t.amber : t.red }}>{pct}%</span>
              <span style={{ textAlign: 'right', fontFamily: t.mono, color: t.amber }}>
                ${p.cost.toFixed(2)}
              </span>
            </div>
          );
        })}
      </div>
    </div>
  );
}

window.ScreenHistory = ScreenHistory;
