/* global React, NS_DATA, Sidebar, Header, Btn, MicroLabel, Card */

function ScreenNew({ t, goto, params, startRun }) {
  const [tab, setTab] = React.useState(params?.tab || 'search');
  const [industries, setIndustries] = React.useState(['HVAC', 'Pool Service', 'Landscaping']);
  const [cities] = React.useState(['Pasadena, CA', 'Anaheim, CA', 'Long Beach, CA', 'Santa Monica, CA', 'Irvine, CA']);
  const [draft, setDraft] = React.useState('');

  const addIndustry = () => {
    const v = draft.trim();
    if (v && !industries.includes(v)) setIndustries([...industries, v]);
    setDraft('');
  };

  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb="Sourcing › New run" title="New sourcing run"
        actions={<>
          <Btn t={t}>Save as preset</Btn>
          <Btn t={t} primary icon="▶" onClick={() => { startRun(); goto('live'); }}>Start run</Btn>
        </>} />
      <div style={{ flex: 1, padding: '20px 24px', overflow: 'hidden',
        display: 'grid', gridTemplateColumns: '1.4fr 1fr', gap: 20 }}>
        <div style={{ display: 'flex', flexDirection: 'column', gap: 18, overflow: 'hidden' }}>
          <Tabs t={t} value={tab} onChange={setTab} />
          {tab === 'search' && (
            <React.Fragment>
              <Card t={t} title="Industries" subtitle={`${industries.length} selected`}>
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                  {industries.map(c => (
                    <span key={c} style={{ background: t.accentSoft, color: t.accentTx,
                      padding: '4px 10px', borderRadius: 14, fontSize: 12,
                      display: 'inline-flex', gap: 6, alignItems: 'center' }}>
                      {c}
                      <span onClick={() => setIndustries(industries.filter(i => i !== c))}
                        style={{ opacity: 0.6, cursor: 'pointer' }}>×</span>
                    </span>
                  ))}
                  <input value={draft} onChange={e => setDraft(e.target.value)}
                    onKeyDown={e => e.key === 'Enter' && addIndustry()}
                    placeholder="+ Add industry"
                    style={{ background: 'transparent', border: `1px dashed ${t.line}`,
                      borderRadius: 14, fontSize: 12, padding: '4px 10px', color: t.text,
                      outline: 'none', fontFamily: 'inherit', width: 130 }} />
                </div>
              </Card>
              <Card t={t} title="Region" subtitle="State › City › Radius">
                <div style={{ display: 'flex', gap: 8 }}>
                  <Select t={t} label="State" value="California" />
                  <Select t={t} label="Anchor city" value="Pasadena, CA" />
                  <Select t={t} label="Radius" value="25 mi" />
                </div>
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, marginTop: 12 }}>
                  {cities.map(c => (
                    <span key={c} style={{ background: t.sub, color: t.text,
                      padding: '4px 10px', borderRadius: 14, fontSize: 12,
                      display: 'inline-flex', gap: 6, alignItems: 'center',
                      border: `1px solid ${t.line}` }}>
                      <span style={{ color: t.cyan }}>📍</span>{c}
                      <span style={{ opacity: 0.5, cursor: 'pointer' }}>×</span>
                    </span>
                  ))}
                </div>
              </Card>
              <Card t={t} title="Filters">
                <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
                  <Field t={t} label="Min reviews"     value="20"  hint="0 – 500" />
                  <Field t={t} label="Min rating"      value="4.0" hint="0.0 – 5.0" />
                  <Field t={t} label="Max leads / run" value="200" hint="1 – 500" />
                  <Field t={t} label="Owner age signal" value="On" hint="Heuristic" />
                </div>
              </Card>
            </React.Fragment>
          )}
          {tab === 'csv' && (
            <Card t={t} title="CSV upload" subtitle="Auto-maps columns">
              <div style={{ border: `1px dashed ${t.accent}66`,
                background: `${t.accent}0d`,
                padding: 36, borderRadius: 8, textAlign: 'center', cursor: 'pointer' }}>
                <div style={{ fontSize: 32, color: t.accent }}>↑</div>
                <div style={{ fontSize: 13, color: t.text, marginTop: 8, fontWeight: 500 }}>Drop a CSV here</div>
                <div style={{ fontSize: 11.5, color: t.textMute, marginTop: 4 }}>
                  or click to browse · max 10MB · we'll auto-map columns
                </div>
              </div>
              <div style={{ marginTop: 16 }}>
                <MicroLabel t={t}>Recent uploads</MicroLabel>
                {['socal_hvac_2024Q3.csv · 412 rows · Apr 23',
                  'pool_service_targets.csv · 187 rows · Apr 18',
                  'auto_repair_la.csv · 96 rows · Apr 11'].map(s => (
                  <div key={s} style={{ display: 'flex', justifyContent: 'space-between',
                    padding: '8px 0', borderBottom: `1px solid ${t.lineSoft}`,
                    color: t.textDim, fontSize: 12 }}>
                    <span>{s}</span>
                    <span style={{ color: t.accent, cursor: 'pointer', fontWeight: 500 }}>Replay →</span>
                  </div>
                ))}
              </div>
            </Card>
          )}
          {tab === 'sched' && (
            <Card t={t} title="Scheduled runs">
              <div style={{ display: 'flex', flexDirection: 'column', gap: 12, fontSize: 12.5 }}>
                <div style={{ display: 'flex', gap: 6 }}>
                  {['Hourly', 'Daily', 'Weekly', 'Manual'].map((c, i) => (
                    <span key={c} style={{ padding: '5px 12px', borderRadius: 6,
                      background: i === 1 ? t.accentSoft : t.sub,
                      color: i === 1 ? t.accentTx : t.textDim,
                      border: `1px solid ${i === 1 ? t.accent + '66' : t.line}` }}>{c}</span>
                  ))}
                </div>
                <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
                  <Field t={t} label="Next fire" value="Tue · 06:00 PT" hint="Auto" />
                  <Field t={t} label="Notify" value="#acq-ops" hint="Slack channel" />
                </div>
              </div>
            </Card>
          )}
        </div>
        <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 10,
          padding: 18, display: 'flex', flexDirection: 'column', gap: 14, overflow: 'hidden' }}>
          <div>
            <MicroLabel t={t}>Run preview</MicroLabel>
            <div style={{ fontSize: 20, fontWeight: 600, marginTop: 6, letterSpacing: -0.4 }}>
              ~180 leads · ~$3.20
            </div>
            <div style={{ fontSize: 12, color: t.textDim, marginTop: 2 }}>
              {industries.length * cities.length} queries · est 14 min · 2.3 QPS
            </div>
          </div>
          <div style={{ height: 1, background: t.line }} />
          <MicroLabel t={t}>Enrichment waterfall</MicroLabel>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 4, overflow: 'hidden' }}>
            {['Google Places', 'Domain recovery', 'Website scrape', 'OpenMart', 'Apollo',
              'Hunter', 'SixtyFour', 'FullEnrich', 'Claude failsafe'].map((s, i) => (
              <div key={s} style={{ display: 'flex', alignItems: 'center', gap: 10,
                padding: '5px 8px', background: t.sub, borderRadius: 5, fontSize: 12 }}>
                <span style={{ width: 16, height: 16, borderRadius: 8, background: t.bg,
                  color: t.textDim, fontSize: 10, fontFamily: t.mono,
                  display: 'flex', alignItems: 'center', justifyContent: 'center' }}>{i + 1}</span>
                <span>{s}</span>
                <span style={{ marginLeft: 'auto', color: t.textMute,
                  fontFamily: t.mono, fontSize: 11 }}>$0.{(i + 1) * 12}</span>
              </div>
            ))}
          </div>
          <div style={{ marginTop: 'auto', padding: 12, borderRadius: 8,
            background: t.accentSoft, border: `1px solid ${t.accent}55`,
            fontSize: 11.5, color: t.text, display: 'flex', gap: 10 }}>
            <span style={{ color: t.accent }}>◇</span>
            <span>Owner contact fields prioritized. System fields overwrite — rep-owned (Status, Next action) won't.</span>
          </div>
        </div>
      </div>
    </div>
  );
}

function Tabs({ t, value, onChange }) {
  const items = [['search', 'Search'], ['csv', 'CSV upload'], ['sched', 'Scheduled']];
  return (
    <div style={{ display: 'flex', gap: 4, padding: 3, background: t.sub,
      border: `1px solid ${t.line}`, borderRadius: 7, width: 'fit-content' }}>
      {items.map(([id, label]) => (
        <span key={id} onClick={() => onChange(id)}
          style={{ padding: '5px 12px', fontSize: 12.5, borderRadius: 5,
            background: value === id ? t.bg : 'transparent',
            color: value === id ? t.text : t.textDim,
            fontWeight: value === id ? 500 : 400,
            border: value === id ? `1px solid ${t.line}` : '1px solid transparent',
            cursor: 'pointer' }}>{label}</span>
      ))}
    </div>
  );
}
function Select({ t, label, value }) {
  return (
    <div style={{ flex: 1, border: `1px solid ${t.line}`, borderRadius: 6, padding: '7px 10px',
      background: t.sub, display: 'flex', flexDirection: 'column', gap: 2, cursor: 'pointer' }}>
      <span style={{ fontSize: 10.5, color: t.textMute }}>{label}</span>
      <span style={{ fontSize: 12.5, color: t.text,
        display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
        {value}<span style={{ color: t.textMute }}>⌄</span>
      </span>
    </div>
  );
}
function Field({ t, label, value, hint }) {
  return (
    <div>
      <div style={{ fontSize: 11.5, color: t.textDim, marginBottom: 5 }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between',
        background: t.sub, border: `1px solid ${t.line}`, borderRadius: 6, padding: '7px 10px' }}>
        <span style={{ fontSize: 13, fontFamily: t.mono, color: t.text }}>{value}</span>
        <span style={{ fontSize: 10.5, color: t.textMute }}>{hint}</span>
      </div>
    </div>
  );
}

window.ScreenNew = ScreenNew;
