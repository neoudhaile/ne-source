/* global React, NS_DATA, Header, Btn, MicroLabel, Card */

function ScreenConfig({ t, goto, params }) {
  const [tab, setTab] = React.useState(params?.tab || 'pipeline');
  return (
    <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
      <Header t={t} breadcrumb="Settings" title="Configuration"
        actions={<>
          <Btn t={t}>Discard</Btn>
          <Btn t={t} primary icon="✓">Save changes</Btn>
        </>} />
      <div style={{ flex: 1, display: 'grid', gridTemplateColumns: '200px 1fr', minHeight: 0 }}>
        <SettingsNav t={t} value={tab} onChange={setTab} />
        <div style={{ overflow: 'auto', padding: '24px 32px',
          display: 'flex', flexDirection: 'column', gap: 22 }}>
          {tab === 'pipeline' && <PipelineSettings t={t} />}
          {tab === 'sources'  && <SourcesSettings t={t} />}
          {tab === 'providers'&& <ProviderSettings t={t} />}
          {tab === 'notion'   && <NotionSettings t={t} />}
          {tab === 'billing'  && <BillingSettings t={t} />}
          {tab === 'team'     && <TeamSettings t={t} />}
          {tab === 'webhooks' && <WebhooksSettings t={t} />}
        </div>
      </div>
    </div>
  );
}

function SettingsNav({ t, value, onChange }) {
  const groups = [
    { label: 'Pipeline', items: [
      ['pipeline', 'Defaults', '◇'],
      ['sources',  'Industries · Cities', '☰'],
      ['providers','Enrichment providers', '⚡'],
    ]},
    { label: 'Integrations', items: [
      ['notion',   'Notion CRM', '⊞'],
      ['webhooks', 'Webhooks · Slack', '↗'],
    ]},
    { label: 'Workspace', items: [
      ['billing',  'Billing · USDC', '$'],
      ['team',     'Team · access', '⎁'],
    ]},
  ];
  return (
    <div style={{ borderRight: `1px solid ${t.line}`, padding: '20px 12px',
      display: 'flex', flexDirection: 'column', gap: 18, background: t.bg }}>
      {groups.map(g => (
        <div key={g.label}>
          <MicroLabel t={t}>{g.label}</MicroLabel>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 1, marginTop: 8 }}>
            {g.items.map(([id, label, icon]) => {
              const a = value === id;
              return (
                <div key={id} onClick={() => onChange(id)}
                  className={a ? '' : 'ns-hov'}
                  style={{ display: 'flex', alignItems: 'center', gap: 9,
                    padding: '6px 8px', borderRadius: 5, fontSize: 12.5, cursor: 'pointer',
                    background: a ? t.hover : 'transparent',
                    color: a ? t.text : t.textDim, transition: 'background 80ms' }}>
                  <span style={{ width: 14, color: a ? t.accent : t.textMute, fontSize: 11 }}>{icon}</span>
                  {label}
                </div>
              );
            })}
          </div>
        </div>
      ))}
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
function PipelineSettings({ t }) {
  return (
    <React.Fragment>
      <SettingHeader t={t} title="Pipeline defaults"
        subtitle="Applied to every new run unless overridden in the trigger form." />
      <SettingCard t={t} title="Run filters" subtitle="Default thresholds">
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 14 }}>
          <NumberSetting t={t} label="Min reviews"        value="20" hint="0 – 500" />
          <NumberSetting t={t} label="Min rating"         value="4.0" hint="0.0 – 5.0" />
          <NumberSetting t={t} label="Geo radius (miles)" value="25" hint="1 – 200" />
          <NumberSetting t={t} label="Max leads / run"    value="200" hint="1 – 500" />
        </div>
      </SettingCard>
      <SettingCard t={t} title="Schedule" subtitle="When the pipeline auto-runs">
        <div style={{ display: 'flex', gap: 6, marginBottom: 14 }}>
          {['Hourly', 'Daily', 'Weekly', 'Manual only'].map((c, i) => (
            <span key={c} style={{ padding: '5px 12px', borderRadius: 6, fontSize: 12,
              background: i === 1 ? t.accentSoft : t.sub,
              color: i === 1 ? t.accentTx : t.textDim,
              border: `1px solid ${i === 1 ? t.accent + '66' : t.line}`, cursor: 'pointer' }}>{c}</span>
          ))}
        </div>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 14 }}>
          <TextSetting t={t} label="Run at" value="06:00 PT" />
          <TextSetting t={t} label="Notify channel" value="#acq-ops" />
        </div>
      </SettingCard>
      <SettingCard t={t} title="Tiering" subtitle="How leads get scored">
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 14 }}>
          <NumberSetting t={t} label="Tier 1 · revenue ≥" value="$2.0M" hint="USD" />
          <NumberSetting t={t} label="Tier 1 · employees ≥" value="15"  hint="count" />
          <NumberSetting t={t} label="Hard-remove if rev <" value="$500K" hint="USD" />
          <NumberSetting t={t} label="Hard-remove if est <" value="2018" hint="year" />
        </div>
        <div style={{ marginTop: 14 }}>
          <Toggle t={t} label="Re-tier after enrichment"
            sub="Re-score leads once contact + revenue data fills in" on />
          <Toggle t={t} label="Owner-age signal"
            sub="Boost tier when owner ≥ 55 (succession candidate)" on />
          <Toggle t={t} label="Skip franchisees"
            sub="Auto-remove leads matched to a known franchisor brand" on />
        </div>
      </SettingCard>
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
function SourcesSettings({ t }) {
  const [inds, setInds] = React.useState(['HVAC', 'Pool Service', 'Landscaping', 'Plumbing',
    'Electrical', 'Roofing', 'Dental Practice', 'Auto Repair', 'Commercial Cleaning',
    'Pest Control', 'Janitorial']);
  const [cities, setCities] = React.useState(['Pasadena, CA', 'Anaheim, CA', 'Long Beach, CA',
    'Santa Monica, CA', 'Irvine, CA', 'Torrance, CA', 'Glendale, CA', 'Burbank, CA',
    'El Segundo, CA', 'Riverside, CA', 'Costa Mesa, CA']);
  const [indDraft, setIndDraft] = React.useState('');
  const [cityDraft, setCityDraft] = React.useState('');
  return (
    <React.Fragment>
      <SettingHeader t={t} title="Industries & cities"
        subtitle="Pickable when configuring a run. Add liberally — runs can use a subset." />
      <SettingCard t={t} title="Industries" subtitle={`${inds.length} configured`}>
        <ChipList t={t} items={inds} onRemove={i => setInds(inds.filter(x => x !== i))} />
        <AddInput t={t} value={indDraft} onChange={setIndDraft} placeholder="Add industry…"
          onAdd={() => { if (indDraft.trim()) { setInds([...inds, indDraft.trim()]); setIndDraft(''); } }} />
      </SettingCard>
      <SettingCard t={t} title="Cities · SoCal" subtitle={`${cities.length} configured`}>
        <ChipList t={t} items={cities} onRemove={c => setCities(cities.filter(x => x !== c))} icon="📍" />
        <AddInput t={t} value={cityDraft} onChange={setCityDraft}
          placeholder="Add city (e.g. Pasadena, CA)…"
          onAdd={() => { if (cityDraft.trim()) { setCities([...cities, cityDraft.trim()]); setCityDraft(''); } }} />
      </SettingCard>
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
function ProviderSettings({ t }) {
  const [view, setView] = React.useState('order');
  const [adding, setAdding] = React.useState(false);
  const providers = [
    { name: 'Google Places', key: 'AIza••••••••3F7k', cost: '$0.04 / call', ok: true, kind: 'Discovery + maps' },
    { name: 'Apollo',        key: 'apl_••••••••a31b', cost: '$0.12 / hit', ok: true, kind: 'Owner contact' },
    { name: 'Hunter',        key: 'hun_••••••••8c2d', cost: '$0.08 / hit', ok: true, kind: 'Email verification' },
    { name: 'OpenMart',      key: 'om_••••••••7e9f',  cost: '$0.08 / hit', ok: true, kind: 'Ownership signals' },
    { name: 'SixtyFour',     key: 'sf_••••••••2b1a',  cost: '$0.18 / hit', ok: true, kind: 'Owner contact fallback' },
    { name: 'FullEnrich',    key: 'fe_••••••••9d4c',  cost: '$0.22 / hit', ok: true, kind: 'Revenue + firmographics' },
    { name: 'Zyte',          key: 'zy_••••••••6e8b',  cost: '$0.04 / page', ok: true, kind: 'Website scraping' },
    { name: 'Claude',        key: 'sk-ant-••••••••', cost: '$0.04 / fill', ok: true, kind: 'Failsafe inference' },
  ];
  return (
    <React.Fragment>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-end' }}>
        <SettingHeader t={t} title="Enrichment providers"
          subtitle="Waterfall order: each stage only fills empty fields. Drag to reorder." />
        <Btn t={t} primary icon="+" onClick={() => setAdding(true)}>Add provider</Btn>
      </div>
      {/* Sub-tabs */}
      <div style={{ display: 'flex', gap: 4, padding: 3, background: t.sub,
        border: `1px solid ${t.line}`, borderRadius: 7, width: 'fit-content' }}>
        {[['order', 'Waterfall order'], ['field', 'Field waterfall · fill rates']].map(([id, l]) => {
          const a = view === id;
          return (
            <span key={id} onClick={() => setView(id)}
              style={{ padding: '5px 12px', fontSize: 12.5, borderRadius: 5,
                background: a ? t.bg : 'transparent',
                color: a ? t.text : t.textDim, fontWeight: a ? 500 : 400,
                border: a ? `1px solid ${t.line}` : '1px solid transparent', cursor: 'pointer' }}>{l}</span>
          );
        })}
      </div>

      {view === 'order' && (
        <React.Fragment>
          <SettingCard t={t} title="Waterfall order" padding={0}>
            {providers.map((p, i) => (
              <div key={p.name} style={{ display: 'grid',
                gridTemplateColumns: '20px 30px 1.4fr 1fr 1fr 80px 80px',
                padding: '12px 16px', borderBottom: i < providers.length - 1 ? `1px solid ${t.lineSoft}` : 'none',
                alignItems: 'center', gap: 12, fontSize: 12.5 }}>
                <span style={{ color: t.textMute, cursor: 'grab' }}>⋮⋮</span>
                <span style={{ fontFamily: t.mono, color: t.textMute }}>{String(i + 1).padStart(2, '0')}</span>
                <span style={{ fontWeight: 500 }}>{p.name}</span>
                <span style={{ color: t.textDim, fontSize: 12 }}>{p.kind}</span>
                <span style={{ fontFamily: t.mono, fontSize: 11, color: t.textDim }}>{p.key}</span>
                <span style={{ color: t.amber, fontFamily: t.mono, fontSize: 11.5 }}>{p.cost}</span>
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5, fontSize: 11,
                  color: p.ok ? t.green : t.red, background: p.ok ? t.greenSoft : t.redSoft,
                  padding: '2px 8px', borderRadius: 4, justifySelf: 'start' }}>
                  <span style={{ width: 5, height: 5, borderRadius: 3, background: p.ok ? t.green : t.red }} />
                  {p.ok ? 'Connected' : 'Down'}
                </span>
              </div>
            ))}
          </SettingCard>
          <SettingCard t={t} title="Fallbacks">
            <Toggle t={t} label="Use Claude failsafe for non-contact fields"
              sub="When all providers fail to fill a field (employees, services, etc), have Claude infer from scrape" on />
            <Toggle t={t} label="Skip Sixtyfour for Tier 3"
              sub="Save spend on low-likelihood leads — Sixtyfour is the priciest provider" on />
            <Toggle t={t} label="Cap monthly Apollo spend"
              sub="Pause Apollo calls when monthly usage hits limit" />
          </SettingCard>
        </React.Fragment>
      )}

      {view === 'field' && (
        <SettingCard t={t} title="Per-field fill rate"
          subtitle="Which provider actually fills each DB field — and how often. Look for low-yield steps.">
          <FieldWaterfall t={t} />
        </SettingCard>
      )}

      {adding && <AddProviderModal t={t} onClose={() => setAdding(false)}
        onSave={() => { /* would persist */ }} />}
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
function NotionSettings({ t }) {
  return (
    <React.Fragment>
      <SettingHeader t={t} title="Notion CRM"
        subtitle="Terminal step of the pipeline. Each lead becomes a row in your 27-column database." />
      <SettingCard t={t}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 14 }}>
          <div style={{ width: 44, height: 44, borderRadius: 10,
            background: '#fff', display: 'flex', alignItems: 'center',
            justifyContent: 'center', fontSize: 22, fontWeight: 700, color: '#000' }}>N</div>
          <div style={{ flex: 1 }}>
            <div style={{ fontSize: 14, fontWeight: 600 }}>Connected · Broeren Haile · Sourcing CRM</div>
            <div style={{ fontSize: 11.5, color: t.textMute, marginTop: 2,
              fontFamily: t.mono }}>db: 8a4b•••••••• · last sync 14s ago</div>
          </div>
          <Btn t={t}>Reconnect</Btn>
        </div>
      </SettingCard>

      <SettingCard t={t} title="Column mapping" subtitle="27 fields → Notion properties">
        <div style={{ marginBottom: 8, fontSize: 11.5, color: t.textDim, display: 'flex', gap: 14 }}>
          <span><span style={{ display: 'inline-block', width: 8, height: 8, borderRadius: 4,
            background: t.accent, marginRight: 5 }} />System-owned</span>
          <span><span style={{ display: 'inline-block', width: 8, height: 8, borderRadius: 4,
            background: t.amber, marginRight: 5 }} />Rep-owned (never overwritten)</span>
        </div>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 16px 1fr',
          gap: '4px 12px', alignItems: 'center' }}>
          {[
            ['company', 'Company',          true],
            ['industry', 'Industry',        true],
            ['city', 'City',                true],
            ['state', 'State',              true],
            ['website', 'Website',          true],
            ['company_phone', 'Phone',      true],
            ['company_email', 'Email',      true],
            ['owner_name', 'Owner Name',    true],
            ['owner_title', 'Owner Title',  true],
            ['owner_email', 'Owner Email',  true],
            ['owner_phone', 'Owner Phone',  true],
            ['owner_linkedin', 'LinkedIn',  true],
            ['employees', 'Employees',      true],
            ['revenue', 'Revenue Est',      true],
            ['established', 'Est Year',     true],
            ['rating', 'Rating',            true],
            ['tier_initial', 'Tier (init)', true],
            ['tier_final', 'Tier',          true],
            ['tier_reason', 'Tier Reason',  true],
            ['source', 'Source Run',        true],
            ['status', 'Status',            false],
            ['disposition', 'Disposition',  false],
            ['last_contacted', 'Last Contact', false],
            ['next_action', 'Next Action',  false],
            ['assigned_to', 'Assigned To',  false],
            ['notes', 'Notes',              false],
            ['call_log', 'Call Log',        false],
          ].map(([k, n, sys]) => (
            <React.Fragment key={k}>
              <span style={{ fontFamily: t.mono, fontSize: 11.5, color: t.textDim, padding: '5px 10px',
                background: t.sub, borderRadius: 4, border: `1px solid ${t.line}` }}>{k}</span>
              <span style={{ color: t.textMute, textAlign: 'center' }}>→</span>
              <span style={{ fontSize: 12, padding: '5px 10px',
                background: sys ? t.accentSoft : t.amberSoft,
                color: sys ? t.accentTx : t.amber,
                borderRadius: 4, border: `1px solid ${sys ? t.accent + '33' : t.amber + '33'}` }}>{n}</span>
            </React.Fragment>
          ))}
        </div>
      </SettingCard>

      <SettingCard t={t} title="Page seeding" subtitle="Auto-populate inside each new Notion page">
        <Toggle t={t} label="Background brief"
          sub="LLM-generated 1-paragraph summary from website + scrape" on />
        <Toggle t={t} label="Call log table"
          sub="Pre-formatted call log with date / disposition / notes columns" on />
        <Toggle t={t} label="Next-steps checklist"
          sub="Templated todo list — research, outreach, follow-ups" on />
      </SettingCard>
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
function BillingSettings({ t }) {
  return (
    <React.Fragment>
      <SettingHeader t={t} title="Billing"
        subtitle="Pipeline runs are paid in USDC on Base. Top up your wallet here." />
      <SettingCard t={t}>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr', gap: 14 }}>
          <BigStat t={t} label="USDC balance" value="$182.40" tone={t.green} mono />
          <BigStat t={t} label="Spent this month" value="$41.22" tone={t.amber} mono />
          <BigStat t={t} label="Est runway" value="14 days" tone={t.text} />
        </div>
      </SettingCard>
      <SettingCard t={t} title="Base wallet">
        <div style={{ display: 'flex', alignItems: 'center', gap: 12,
          padding: '10px 12px', background: t.sub, border: `1px solid ${t.line}`, borderRadius: 6 }}>
          <span style={{ fontFamily: t.mono, fontSize: 12.5, color: t.text,
            flex: 1, overflow: 'hidden', textOverflow: 'ellipsis' }}>
            0x254f7B3aA82Fa12CcD9Eb84Be2c7F1E4D3aFBC1
          </span>
          <Btn t={t} size="sm">Copy</Btn>
          <Btn t={t} size="sm">Etherscan ↗</Btn>
        </div>
      </SettingCard>
      <SettingCard t={t} title="Auto top-up" subtitle="Avoid run pauses on low balance">
        <Toggle t={t} label="Auto top-up from Orthogonal"
          sub="When balance < $20, pull $100 from connected Orthogonal account" on />
        <div style={{ marginTop: 12, display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 14 }}>
          <TextSetting t={t} label="Threshold" value="$20.00" />
          <TextSetting t={t} label="Top-up amount" value="$100.00" />
        </div>
      </SettingCard>
      <SettingCard t={t} title="Recent transactions" padding={0}>
        {[
          { d: 'Apr 27', kind: 'Run #1040 spend', amt: '-$5.92', tx: '0x8a1f…b3c2' },
          { d: 'Apr 26', kind: 'Run #1037 spend', amt: '-$8.74', tx: '0x2e4d…a91f' },
          { d: 'Apr 25', kind: 'Top-up from Orthogonal', amt: '+$100.00', tx: '0x71b3…d8e4' },
          { d: 'Apr 24', kind: 'Run #1035 spend', amt: '-$2.14', tx: '0x9c2a…77f1' },
        ].map((tx, i, a) => (
          <div key={i} style={{ display: 'grid',
            gridTemplateColumns: '70px 1fr 100px 110px',
            padding: '11px 16px', borderBottom: i < a.length - 1 ? `1px solid ${t.lineSoft}` : 'none',
            alignItems: 'center', fontSize: 12.5 }}>
            <span style={{ color: t.textDim }}>{tx.d}</span>
            <span>{tx.kind}</span>
            <span style={{ fontFamily: t.mono, color: tx.amt.startsWith('+') ? t.green : t.text,
              textAlign: 'right' }}>{tx.amt}</span>
            <span style={{ fontFamily: t.mono, color: t.textMute, fontSize: 11, textAlign: 'right' }}>{tx.tx}</span>
          </div>
        ))}
      </SettingCard>
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
function TeamSettings({ t }) {
  const members = [
    { name: 'Jaime Tarango', email: 'jt@bhholdings.com',  role: 'Owner', init: 'JT' },
    { name: 'Alex Reyes',    email: 'ar@bhholdings.com',  role: 'Rep',   init: 'AR' },
    { name: 'Sam Park',      email: 'sam@bhholdings.com', role: 'Rep',   init: 'SP' },
    { name: 'Operations',    email: 'ops@bhholdings.com', role: 'Viewer', init: 'OP' },
  ];
  return (
    <React.Fragment>
      <SettingHeader t={t} title="Team"
        subtitle="People with access to Ne'Source. Reps can edit their own CRM assignments only." />
      <SettingCard t={t} padding={0}>
        {members.map((m, i) => (
          <div key={m.email} style={{ display: 'grid',
            gridTemplateColumns: '36px 1fr 1fr 100px 80px',
            padding: '12px 16px', borderBottom: i < members.length - 1 ? `1px solid ${t.lineSoft}` : 'none',
            alignItems: 'center', gap: 12, fontSize: 12.5 }}>
            <div style={{ width: 28, height: 28, borderRadius: 14,
              background: t.accentSoft, color: t.accentTx,
              display: 'flex', alignItems: 'center', justifyContent: 'center',
              fontSize: 10.5, fontWeight: 600 }}>{m.init}</div>
            <span style={{ fontWeight: 500 }}>{m.name}</span>
            <span style={{ color: t.textDim, fontFamily: t.mono, fontSize: 11.5 }}>{m.email}</span>
            <span style={{ background: t.sub, color: t.text, padding: '3px 9px',
              borderRadius: 10, fontSize: 11, border: `1px solid ${t.line}`,
              textAlign: 'center', justifySelf: 'start' }}>{m.role}</span>
            <span style={{ fontSize: 11.5, color: t.textMute, textAlign: 'right',
              cursor: 'pointer' }}>Remove</span>
          </div>
        ))}
      </SettingCard>
      <Btn t={t} primary icon="+">Invite member</Btn>
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
function WebhooksSettings({ t }) {
  return (
    <React.Fragment>
      <SettingHeader t={t} title="Webhooks · Slack"
        subtitle="Notify external systems when pipeline events fire." />
      <SettingCard t={t} title="Slack" subtitle="Connected to Broeren Haile workspace">
        <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
          <Toggle t={t} label="Notify on run start" on />
          <Toggle t={t} label="Notify on run complete" on />
          <Toggle t={t} label="Notify on Tier 1 lead" on />
          <Toggle t={t} label="Notify on run failure" on />
          <Toggle t={t} label="Notify on low balance" on />
        </div>
        <div style={{ marginTop: 14, display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 14 }}>
          <TextSetting t={t} label="Channel" value="#acq-ops" />
          <TextSetting t={t} label="Mention on failure" value="@jt" />
        </div>
      </SettingCard>
      <SettingCard t={t} title="HTTP webhooks" subtitle="POST event payloads to a URL">
        <div style={{ padding: 16, background: t.sub, border: `1px dashed ${t.line}`,
          borderRadius: 8, textAlign: 'center', color: t.textDim, fontSize: 12.5 }}>
          No webhooks configured.
          <div style={{ marginTop: 10 }}><Btn t={t} icon="+">Add webhook</Btn></div>
        </div>
      </SettingCard>
    </React.Fragment>
  );
}

// ─────────────────────────────────────────────────────────────
// Shared building blocks
// ─────────────────────────────────────────────────────────────
function SettingHeader({ t, title, subtitle }) {
  return (
    <div>
      <div style={{ fontSize: 18, fontWeight: 600, letterSpacing: -0.4 }}>{title}</div>
      <div style={{ fontSize: 12.5, color: t.textDim, marginTop: 3 }}>{subtitle}</div>
    </div>
  );
}

function SettingCard({ t, title, subtitle, children, padding = 18 }) {
  return (
    <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 10,
      overflow: 'hidden' }}>
      {(title || subtitle) && (
        <div style={{ padding: '14px 18px', borderBottom: `1px solid ${t.line}` }}>
          {title && <div style={{ fontSize: 13.5, fontWeight: 600 }}>{title}</div>}
          {subtitle && <div style={{ fontSize: 11.5, color: t.textMute, marginTop: 2 }}>{subtitle}</div>}
        </div>
      )}
      <div style={{ padding }}>{children}</div>
    </div>
  );
}

function NumberSetting({ t, label, value, hint }) {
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

function TextSetting({ t, label, value }) {
  return (
    <div>
      <div style={{ fontSize: 11.5, color: t.textDim, marginBottom: 5 }}>{label}</div>
      <div style={{ background: t.sub, border: `1px solid ${t.line}`,
        borderRadius: 6, padding: '7px 10px', fontSize: 13, color: t.text }}>{value}</div>
    </div>
  );
}

function Toggle({ t, label, sub, on: initialOn }) {
  const [on, setOn] = React.useState(!!initialOn);
  return (
    <div onClick={() => setOn(!on)}
      style={{ display: 'flex', alignItems: 'center', gap: 14,
        padding: '10px 0', borderBottom: `1px solid ${t.lineSoft}`,
        cursor: 'pointer' }}>
      <div style={{ flex: 1 }}>
        <div style={{ fontSize: 13, color: t.text, fontWeight: 500 }}>{label}</div>
        {sub && <div style={{ fontSize: 11.5, color: t.textMute, marginTop: 2 }}>{sub}</div>}
      </div>
      <div style={{ width: 32, height: 18, borderRadius: 9,
        background: on ? t.accent : t.line, position: 'relative',
        transition: 'background 140ms', flexShrink: 0 }}>
        <div style={{ position: 'absolute', top: 2, left: on ? 16 : 2,
          width: 14, height: 14, borderRadius: 7, background: '#fff',
          transition: 'left 140ms', boxShadow: '0 1px 2px rgba(0,0,0,.3)' }} />
      </div>
    </div>
  );
}

function ChipList({ t, items, onRemove, icon }) {
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
      {items.map(i => (
        <span key={i} style={{ background: t.sub, color: t.text, border: `1px solid ${t.line}`,
          padding: '4px 10px', borderRadius: 14, fontSize: 12,
          display: 'inline-flex', gap: 6, alignItems: 'center' }}>
          {icon && <span style={{ color: t.cyan }}>{icon}</span>}{i}
          <span onClick={() => onRemove(i)} style={{ opacity: 0.5, cursor: 'pointer' }}>×</span>
        </span>
      ))}
    </div>
  );
}

function AddInput({ t, value, onChange, onAdd, placeholder }) {
  return (
    <div style={{ marginTop: 12, display: 'flex', gap: 8 }}>
      <input value={value} onChange={e => onChange(e.target.value)}
        onKeyDown={e => e.key === 'Enter' && onAdd()}
        placeholder={placeholder}
        style={{ flex: 1, background: t.sub, border: `1px solid ${t.line}`,
          borderRadius: 6, padding: '7px 12px', color: t.text, fontSize: 13,
          fontFamily: 'inherit', outline: 'none' }} />
      <Btn t={t} icon="+" onClick={onAdd}>Add</Btn>
    </div>
  );
}

function BigStat({ t, label, value, tone, mono }) {
  return (
    <div style={{ background: t.sub, border: `1px solid ${t.line}`, borderRadius: 8, padding: 14 }}>
      <div style={{ fontSize: 11.5, color: t.textMute }}>{label}</div>
      <div style={{ fontSize: 22, fontWeight: 600, marginTop: 4,
        color: tone || t.text, fontFamily: mono ? t.mono : 'inherit',
        letterSpacing: -0.5 }}>{value}</div>
    </div>
  );
}

window.ScreenConfig = ScreenConfig;
