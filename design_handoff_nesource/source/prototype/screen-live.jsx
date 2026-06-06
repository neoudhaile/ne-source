/* global React, NS_DATA, Header, Btn, MicroLabel, TierBadge, FeedCard, LiveDot,
   PipelineDag, Spin */

function ScreenLive({ t, goto, runState, toggleRun }) {
  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb="Live runs" title="Run #1041"
        subtitle={
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6,
            fontSize: 11.5, color: runState.paused ? t.amber : t.green,
            background: runState.paused ? t.amberSoft : t.greenSoft,
            padding: '3px 9px', borderRadius: 4 }}>
            <span style={{ width: 5, height: 5, borderRadius: 3,
              background: runState.paused ? t.amber : t.green,
              boxShadow: `0 0 8px ${runState.paused ? t.amber : t.green}`,
              animation: runState.paused ? 'none' : 'nsBlink 1.4s infinite' }} />
            {runState.paused ? `Paused · ${runState.processed}/312` : `Running · 14m elapsed`}
          </span>
        }
        actions={<>
          <Btn t={t} icon={runState.paused ? '▶' : '‖'} onClick={toggleRun}>
            {runState.paused ? 'Resume' : 'Pause'}
          </Btn>
          <Btn t={t} danger>Stop</Btn>
        </>}
      />
      <div style={{ padding: '18px 24px', borderBottom: `1px solid ${t.line}` }}>
        <PipelineDag t={t} active={3}
          counts={[312, 308, 290, runState.processed, Math.max(0, runState.processed - 23),
                   Math.max(0, runState.processed - 47), Math.max(0, runState.processed - 63)]} />
      </div>
      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '1fr 1.5fr', minHeight: 0 }}>
        <div style={{ borderRight: `1px solid ${t.line}`, display: 'flex',
          flexDirection: 'column', minHeight: 0 }}>
          <div style={{ padding: '11px 18px', borderBottom: `1px solid ${t.line}`,
            display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <span style={{ fontSize: 13, fontWeight: 600 }}>Activity</span>
            <span style={{ fontSize: 11.5, color: t.textMute }}>{NS_DATA.FEED.length} events</span>
          </div>
          <div style={{ flex: 1, overflow: 'hidden', padding: '6px 18px' }}>
            {NS_DATA.FEED.map((e, i) => <FeedCard key={i} t={t} ev={e} />)}
          </div>
        </div>
        <div style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <div style={{ padding: '11px 20px', borderBottom: `1px solid ${t.line}`,
            display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <div style={{ display: 'flex', gap: 14, alignItems: 'baseline' }}>
              <span style={{ fontSize: 13, fontWeight: 600 }}>Leads</span>
              <span style={{ fontSize: 12, color: t.textMute }}>
                {runState.processed} · 14/16 avg fields
              </span>
            </div>
            <span style={{ fontSize: 12, color: t.amber, fontFamily: t.mono }}>$4.81 spent</span>
          </div>
          <div style={{ flex: 1, overflow: 'auto' }}>
            <LeadStream t={t} goto={goto} />
          </div>
        </div>
      </div>
    </div>
  );
}

function LeadStream({ t, goto }) {
  return (
    <div>
      <div style={{ display: 'grid',
        gridTemplateColumns: '40px 1.4fr 1fr 40px 70px 1fr 80px',
        padding: '7px 20px', borderBottom: `1px solid ${t.line}`, color: t.textMute,
        fontSize: 10.5, textTransform: 'uppercase', letterSpacing: 0.5, fontWeight: 600 }}>
        <span></span><span>Company</span><span>City · Industry</span><span>Tier</span>
        <span>Fill</span><span>Owner</span><span>Cost</span>
      </div>
      {NS_DATA.LEADS.slice(0, 9).map((l, i) => (
        <div key={l.id} className="ns-row"
          onClick={() => goto('detail', { leadId: l.id })}
          style={{ display: 'grid',
            gridTemplateColumns: '40px 1.4fr 1fr 40px 70px 1fr 80px',
            padding: '8px 20px', borderBottom: `1px solid ${t.lineSoft}`,
            alignItems: 'center', fontSize: 12.5, cursor: 'pointer' }}>
          <span>{i === 0 ? <Spin t={t} /> : <span style={{ color: t.green }}>●</span>}</span>
          <span style={{ overflow: 'hidden', textOverflow: 'ellipsis',
            whiteSpace: 'nowrap', fontWeight: 500 }}>{l.company}</span>
          <span style={{ color: t.textDim, overflow: 'hidden', textOverflow: 'ellipsis',
            whiteSpace: 'nowrap' }}>{l.city.split(',')[0]} · {l.industry}</span>
          <TierBadge t={t} tier={l.tier} />
          <span style={{ fontFamily: t.mono, fontSize: 11.5,
            color: l.fields.startsWith('15') || l.fields.startsWith('14') ? t.green : t.amber }}>
            {l.fields}
          </span>
          <span style={{ color: t.textDim, overflow: 'hidden', textOverflow: 'ellipsis',
            whiteSpace: 'nowrap' }}>{l.ownerName}</span>
          <span style={{ fontFamily: t.mono, color: t.textDim }}>{l.cost}</span>
        </div>
      ))}
    </div>
  );
}

window.ScreenLive = ScreenLive;
