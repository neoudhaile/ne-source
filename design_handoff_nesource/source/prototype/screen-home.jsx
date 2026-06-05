/* global React, NS_DATA, Sidebar, Header, Btn, MicroLabel, Card, MiniFact,
   TierBadge, CrmPill, LiveDot, FeedCard, MiniStages, PipelineDag */

// ─────────────────────────────────────────────────────────────
// HOME / OVERVIEW
// ─────────────────────────────────────────────────────────────
function ScreenHome({ t, goto, runState }) {
  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t}
        breadcrumb="Acquisitions · Sourcing"
        title="Overview"
        subtitle={<span style={{ fontSize: 11.5, color: t.textMute,
          background: t.sub, padding: '2px 8px', borderRadius: 4 }}>Q2 · YTD</span>}
        actions={<>
          <Btn t={t} icon="↑" onClick={() => goto('new', { tab: 'csv' })}>Upload CSV</Btn>
          <Btn t={t} primary icon="▶" onClick={() => goto('new')}>New run</Btn>
        </>}
      />
      <div style={{ flex: 1, padding: 24, overflow: 'hidden',
        display: 'flex', flexDirection: 'column', gap: 20 }}>
        {/* KPI strip */}
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 12 }}>
          <Stat t={t} label="Leads sourced" value="2,418" delta="+12.4%" up />
          <Stat t={t} label="Tier 1 captured" value="312" delta="+18.1%" up />
          <Stat t={t} label="Exported to CRM" value="884" delta="+9.0%" up />
          <Stat t={t} label="Cost / qualified" value="$0.41" delta="−4.0%" down />
        </div>
        {/* Active run card + activity */}
        <div style={{ display: 'grid', gridTemplateColumns: '1.4fr 1fr', gap: 16,
          flex: 1, minHeight: 0 }}>
          <RunCard t={t} runState={runState} onView={() => goto('live')} />
          <ActivityCard t={t} onSee={() => goto('live')} />
        </div>
      </div>
    </div>
  );
}

function Stat({ t, label, value, delta, up, down }) {
  return (
    <div style={{ background: t.panel, border: `1px solid ${t.line}`,
      borderRadius: 10, padding: 16 }}>
      <div style={{ fontSize: 11.5, color: t.textMute }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginTop: 4 }}>
        <span style={{ fontSize: 24, fontWeight: 600, letterSpacing: -0.6 }}>{value}</span>
        <span style={{ fontSize: 11.5, color: up ? t.green : t.red }}>{delta}</span>
      </div>
      <div style={{ marginTop: 10, height: 22, display: 'flex', alignItems: 'flex-end', gap: 2 }}>
        {[4, 7, 5, 8, 6, 9, 7, 10, 8, 11, 9, 12, 11, 13].map((v, i) => (
          <div key={i} style={{ width: 4, height: v * 1.5, borderRadius: 1,
            background: up ? `${t.green}66` : down ? `${t.red}66` : `${t.accent}66` }} />
        ))}
      </div>
    </div>
  );
}

function RunCard({ t, runState, onView }) {
  const counts = [312, 308, 290, runState.processed, 224, 200, 184];
  const active = 3;
  return (
    <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 10,
      padding: 18, display: 'flex', flexDirection: 'column', minHeight: 0 }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline' }}>
        <div>
          <MicroLabel t={t}>Active run</MicroLabel>
          <div style={{ fontSize: 16, fontWeight: 600, marginTop: 4,
            display: 'flex', alignItems: 'center', gap: 8 }}>
            Run #1041 · HVAC + Pools · SoCal
            <LiveDot t={t} />
          </div>
        </div>
        <Btn t={t} size="sm" icon="‖">Pause</Btn>
      </div>
      <div style={{ marginTop: 14, display: 'flex', flexDirection: 'column', gap: 14 }}>
        <MiniStages t={t} counts={counts} active={active} />
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)',
          gap: 12, marginTop: 6 }}>
          <MiniFact t={t} label="Sourced"   value="312" />
          <MiniFact t={t} label="Enriched"  value={String(runState.processed)} />
          <MiniFact t={t} label="Tier 1"    value="38" accent />
          <MiniFact t={t} label="Elapsed"   value="14m" />
        </div>
      </div>
      <div style={{ flex: 1 }} />
      <div style={{ marginTop: 12, paddingTop: 12, borderTop: `1px solid ${t.line}`,
        display: 'flex', alignItems: 'center', gap: 10, color: t.textDim, fontSize: 12 }}>
        <span style={{ color: t.textMute }}>Next scheduled</span>
        <span style={{ color: t.text }}>Tomorrow · 06:00 PT</span>
        <span onClick={onView} style={{ marginLeft: 'auto', color: t.accent,
          cursor: 'pointer', fontWeight: 500 }}>View run →</span>
      </div>
    </div>
  );
}

function ActivityCard({ t, onSee }) {
  return (
    <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 10,
      display: 'flex', flexDirection: 'column', minHeight: 0 }}>
      <div style={{ padding: '12px 16px', borderBottom: `1px solid ${t.line}`,
        display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <span style={{ fontSize: 13, fontWeight: 600 }}>Recent activity</span>
        <span onClick={onSee} style={{ fontSize: 11.5, color: t.accent,
          cursor: 'pointer', fontWeight: 500 }}>See all →</span>
      </div>
      <div style={{ flex: 1, overflow: 'hidden', padding: '10px 16px' }}>
        {NS_DATA.FEED.slice(0, 9).map((e, i) => <FeedCard key={i} t={t} ev={e} />)}
      </div>
    </div>
  );
}

window.ScreenHome = ScreenHome;
