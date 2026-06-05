/* global React, NS_DATA, Header, Btn, MicroLabel, Card, MiniFact, TierBadge,
   CrmPill, ProviderBadge */

function ScreenDetail({ t, goto, params }) {
  const id = params?.leadId || 'L-3401';
  const l = NS_DATA.LEADS.find(x => x.id === id) || NS_DATA.LEADS[0];

  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb={
        <span>CRM › <span onClick={() => goto('crm')}
          style={{ color: t.accent, cursor: 'pointer' }}>Leads</span> › {l.id}</span>
      } title={l.company}
        subtitle={
          <div style={{ display: 'inline-flex', gap: 8 }}>
            <TierBadge t={t} tier={l.tier} />
            <CrmPill t={t} status={l.crmStatus} />
          </div>
        }
        actions={<>
          <Btn t={t} icon="✉">Email</Btn>
          <Btn t={t} icon="✆">Log call</Btn>
          <Btn t={t} primary icon="↗">Open in Notion</Btn>
        </>}
      />
      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '1.4fr 1fr', minHeight: 0 }}>
        <div style={{ padding: 24, overflow: 'auto',
          display: 'flex', flexDirection: 'column', gap: 16 }}>
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 10 }}>
            <MiniFact t={t} label="Employees"   value={String(l.employees)} />
            <MiniFact t={t} label="Revenue"     value={l.revenue} />
            <MiniFact t={t} label="Established" value={String(l.established)} />
            <MiniFact t={t} label="Rating"      value={`${l.rating} ★ (${l.reviews})`} />
          </div>
          <Card t={t} title="Owner contact"
            subtitle="Person — never merged with company">
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
              <FieldRow t={t} label="Name"     value={l.ownerName}    src={l.sources.ownerName} />
              <FieldRow t={t} label="Title"    value={l.ownerTitle}   src="Apollo" />
              <FieldRow t={t} label="Email"    value={l.ownerEmail}   src={l.sources.ownerEmail} />
              <FieldRow t={t} label="Phone"    value={l.ownerPhone}   src={l.sources.ownerPhone} />
              <FieldRow t={t} label="LinkedIn" value={l.ownerLinkedin} src={l.sources.ownerLinkedin} wide />
            </div>
          </Card>
          <Card t={t} title="Company contact">
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
              <FieldRow t={t} label="Website" value={l.website}      src="Places" />
              <FieldRow t={t} label="Phone"   value={l.companyPhone} src="Places" />
              <FieldRow t={t} label="Email"   value={l.companyEmail} src="Scrape" />
              <FieldRow t={t} label="Address" value={l.city}         src="Places" />
            </div>
          </Card>
          <Card t={t} title="Tier reasoning"
            subtitle={`Initial T${l.tierInit} → Final T${l.tier}`}>
            <div style={{ fontSize: 12.5, color: t.text, lineHeight: 1.6 }}>{l.tierReason}</div>
            {l.tierInit !== l.tier && (
              <div style={{ marginTop: 10, padding: 10, background: t.sub, borderRadius: 6,
                fontSize: 11.5, color: t.textDim }}>
                <span style={{ color: t.accent, fontWeight: 500 }}>Re-tier event</span> at 14:24:11 —
                {l.tier < l.tierInit
                  ? ' revenue estimate exceeded threshold after FullEnrich.'
                  : ' downgraded after franchise / partnership discovery.'}
                {' '}Original tier: T{l.tierInit}.
              </div>
            )}
          </Card>
        </div>
        <div style={{ borderLeft: `1px solid ${t.line}`, padding: 22, overflow: 'auto',
          display: 'flex', flexDirection: 'column', gap: 14 }}>
          <div>
            <MicroLabel t={t}>Rep-owned</MicroLabel>
            <div style={{ fontSize: 10.5, color: t.textMute, marginTop: 3 }}>
              Synced to Notion · system never overwrites
            </div>
          </div>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
            <RepRow t={t} label="Status"         value={l.crmStatus} pill />
            <RepRow t={t} label="Disposition"    value={l.disposition} />
            <RepRow t={t} label="Assigned to"    value={l.assignedTo === '—' ? 'Unassigned' : l.assignedTo === 'JT' ? 'Jaime Tarango' : 'Alex Reyes'} />
            <RepRow t={t} label="Last contacted" value={l.lastContacted} />
            <RepRow t={t} label="Next action"    value={l.nextAction} />
          </div>
          <div style={{ height: 1, background: t.line, margin: '4px 0' }} />
          <MicroLabel t={t}>Call log</MicroLabel>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
            <LogEntry t={t} date="04/24 14:02" by="JT" kind="Voicemail"
              note={`Said "open to chat" via voicemail. Friendly tone, small office, no gatekeeper.`} />
            <LogEntry t={t} date="04/20 09:11" by="JT" kind="Email · opened 2×"
              note="First touch opened twice in 18 hrs. No reply yet." />
            <LogEntry t={t} date="04/18 16:00" by="System" kind="Exported to CRM"
              note={`${l.fields} fields filled · sources verified.`} />
          </div>
        </div>
      </div>
    </div>
  );
}

function FieldRow({ t, label, value, src, wide }) {
  return (
    <div style={{ gridColumn: wide ? '1 / span 2' : 'auto' }}>
      <div style={{ fontSize: 11, color: t.textMute, marginBottom: 3 }}>{label}</div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
        <span style={{ fontSize: 12.5, color: t.text }}>{value}</span>
        {src && src !== '—' && <ProviderBadge t={t} name={src} />}
      </div>
    </div>
  );
}

function RepRow({ t, label, value, pill }) {
  return (
    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center',
      padding: '7px 10px', background: t.sub, border: `1px solid ${t.line}`, borderRadius: 6 }}>
      <span style={{ fontSize: 11.5, color: t.textMute }}>{label}</span>
      {pill ? <CrmPill t={t} status={value} />
        : <span style={{ fontSize: 12.5, color: t.text, fontWeight: 500 }}>{value}</span>}
    </div>
  );
}

function LogEntry({ t, date, by, kind, note }) {
  return (
    <div style={{ paddingLeft: 14, borderLeft: `2px solid ${t.line}`, position: 'relative' }}>
      <div style={{ position: 'absolute', left: -5, top: 4, width: 8, height: 8, borderRadius: 4,
        background: t.accent, boxShadow: `0 0 0 3px ${t.bg}` }} />
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline' }}>
        <span style={{ fontSize: 12, fontWeight: 600 }}>{kind}</span>
        <span style={{ fontSize: 10.5, color: t.textMute, fontFamily: t.mono }}>{date} · {by}</span>
      </div>
      <div style={{ fontSize: 12, color: t.textDim, marginTop: 3, lineHeight: 1.5 }}>{note}</div>
    </div>
  );
}

window.ScreenDetail = ScreenDetail;
