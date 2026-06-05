/* global React, NS_DATA, Header, Btn, MicroLabel, TierBadge, CrmPill */

function ScreenCrm({ t, goto }) {
  const [filter, setFilter] = React.useState('All');
  const [search, setSearch] = React.useState('');
  const [hoverId, setHoverId] = React.useState(null);

  const filters = [
    ['All', 247], ['Hot', 1], ['Qualified', 2], ['Contacted', 3],
    ['Nurture', 2], ['New', 2], ['DQ', 1],
  ];
  let rows = NS_DATA.LEADS;
  if (filter === 'Hot') rows = rows.filter(l => l.crmStatus === 'Hot');
  else if (filter === 'Qualified') rows = rows.filter(l => l.crmStatus === 'Qualified');
  else if (filter === 'Contacted') rows = rows.filter(l => l.crmStatus === 'Contacted');
  else if (filter === 'Nurture') rows = rows.filter(l => l.crmStatus === 'Nurture');
  else if (filter === 'New') rows = rows.filter(l => l.crmStatus === 'New');
  else if (filter === 'DQ') rows = rows.filter(l => l.crmStatus === 'Disqualified');
  if (search) rows = rows.filter(l => (l.company + l.ownerName + l.industry).toLowerCase().includes(search.toLowerCase()));

  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb="CRM" title="Leads"
        subtitle={<span style={{ fontSize: 11.5, color: t.textMute,
          background: t.sub, padding: '2px 8px', borderRadius: 4 }}>
          {rows.length} of 247 shown
        </span>}
        actions={<>
          <Btn t={t} icon="↻">Sync Notion</Btn>
          <Btn t={t} icon="⤓">Export</Btn>
          <Btn t={t} primary icon="+">Add lead</Btn>
        </>} />
      <div style={{ display: 'flex', alignItems: 'center', gap: 14, padding: '12px 24px',
        borderBottom: `1px solid ${t.line}` }}>
        <div style={{ display: 'flex', gap: 3, padding: 3, background: t.sub,
          border: `1px solid ${t.line}`, borderRadius: 7 }}>
          {filters.map(([f, n]) => {
            const a = filter === f;
            return (
              <span key={f} onClick={() => setFilter(f)}
                style={{ padding: '4px 11px', fontSize: 11.5, borderRadius: 5,
                  background: a ? t.bg : 'transparent',
                  color: a ? t.text : t.textDim, fontWeight: a ? 500 : 400,
                  border: a ? `1px solid ${t.line}` : '1px solid transparent',
                  display: 'inline-flex', gap: 6, alignItems: 'center', cursor: 'pointer' }}>
                {f} <span style={{ color: t.textMute, fontSize: 10.5 }}>{n}</span>
              </span>
            );
          })}
        </div>
        <div style={{ marginLeft: 'auto', display: 'flex', gap: 8, alignItems: 'center' }}>
          <div style={{ background: t.sub, border: `1px solid ${t.line}`,
            borderRadius: 6, padding: '5px 10px', display: 'flex', alignItems: 'center', gap: 6 }}>
            <span style={{ color: t.textMute }}>🔍</span>
            <input value={search} onChange={e => setSearch(e.target.value)}
              placeholder="Search leads"
              style={{ background: 'transparent', border: 'none', outline: 'none',
                color: t.text, fontSize: 12, fontFamily: 'inherit', width: 140 }} />
          </div>
          <span style={{ background: t.sub, border: `1px solid ${t.line}`,
            borderRadius: 6, padding: '5px 10px', color: t.textDim, fontSize: 12 }}>≡ Group</span>
        </div>
      </div>
      <div style={{ flex: 1, overflow: 'auto' }}>
        <div style={{ display: 'grid',
          gridTemplateColumns: '32px 1.4fr 0.9fr 50px 1fr 1.1fr 1.1fr 70px 0.9fr 0.9fr 50px',
          padding: '8px 24px', borderBottom: `1px solid ${t.line}`,
          color: t.textMute, fontSize: 10.5, textTransform: 'uppercase',
          letterSpacing: 0.5, fontWeight: 600 }}>
          <span></span><span>Company</span><span>Industry · City</span><span>Tier</span>
          <span>Owner</span><span>Phone</span><span>Email</span><span>Rev</span>
          <span>Status</span><span>Next action</span><span>Rep</span>
        </div>
        {rows.map(l => (
          <div key={l.id} className="ns-row"
            onMouseEnter={() => setHoverId(l.id)} onMouseLeave={() => setHoverId(null)}
            onClick={() => goto('detail', { leadId: l.id })}
            style={{ display: 'grid',
              gridTemplateColumns: '32px 1.4fr 0.9fr 50px 1fr 1.1fr 1.1fr 70px 0.9fr 0.9fr 50px',
              padding: '10px 24px', borderBottom: `1px solid ${t.lineSoft}`,
              alignItems: 'center', fontSize: 12.5, cursor: 'pointer',
              background: hoverId === l.id ? t.hover
                : l.crmStatus === 'Hot' ? '#191328' : 'transparent',
              transition: 'background 80ms' }}>
            <span style={{ color: l.crmStatus === 'Hot' ? t.amber : t.textMute, fontSize: 14 }}>
              {l.crmStatus === 'Hot' ? '★' : '☆'}
            </span>
            <span style={{ fontWeight: 500, overflow: 'hidden',
              textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{l.company}</span>
            <span style={{ color: t.textDim, overflow: 'hidden',
              textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {l.industry} · {l.city.split(',')[0]}
            </span>
            <TierBadge t={t} tier={l.tier} />
            <span style={{ color: t.text, overflow: 'hidden',
              textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{l.ownerName}</span>
            <span style={{ color: t.textDim, fontFamily: t.mono, fontSize: 11.5 }}>{l.ownerPhone}</span>
            <span style={{ color: t.textDim, overflow: 'hidden',
              textOverflow: 'ellipsis', whiteSpace: 'nowrap', fontSize: 11.5 }}>{l.ownerEmail}</span>
            <span style={{ color: t.text, fontFamily: t.mono, fontSize: 11.5 }}>{l.revenue}</span>
            <CrmPill t={t} status={l.crmStatus} />
            <span style={{ color: t.textDim, overflow: 'hidden',
              textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{l.nextAction}</span>
            <span style={{ display: 'inline-flex', width: 22, height: 22, borderRadius: 11,
              background: l.assignedTo === '—' ? t.sub : t.accentSoft,
              color: l.assignedTo === '—' ? t.textMute : t.accentTx,
              fontSize: 10.5, fontWeight: 600,
              alignItems: 'center', justifyContent: 'center' }}>{l.assignedTo}</span>
          </div>
        ))}
        {rows.length === 0 && (
          <div style={{ padding: 40, textAlign: 'center', color: t.textMute, fontSize: 13 }}>
            No leads match your filters.
          </div>
        )}
      </div>
    </div>
  );
}

window.ScreenCrm = ScreenCrm;
