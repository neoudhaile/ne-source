/* global React, Btn, MicroLabel */

// Library of provider templates the user can install.
const PROVIDER_CATALOG = [
  { id: 'clearbit',     name: 'Clearbit',     kind: 'Firmographic + tech stack',
    fills: ['employees', 'revenue', 'established', 'tech_stack'],
    cost: '$0.11 / hit', baseUrl: 'https://person-stream.clearbit.com', logo: 'CB' },
  { id: 'zoominfo',     name: 'ZoomInfo',     kind: 'Owner + decision-maker contacts',
    fills: ['owner_email', 'owner_phone', 'owner_title', 'employees'],
    cost: '$0.28 / hit', baseUrl: 'https://api.zoominfo.com/lookup/contact', logo: 'ZI' },
  { id: 'bettercontact',name: 'BetterContact',kind: 'Email waterfall · 20+ sources',
    fills: ['owner_email', 'company_email'],
    cost: '$0.06 / hit', baseUrl: 'https://app.bettercontact.rocks/api/v2', logo: 'BC' },
  { id: 'crunchbase',   name: 'Crunchbase',   kind: 'Funding · ownership · acquisitions',
    fills: ['revenue', 'employees', 'ownership_history', 'last_funding'],
    cost: '$0.18 / hit', baseUrl: 'https://api.crunchbase.com/v4', logo: 'CR' },
  { id: 'datagma',      name: 'Datagma',      kind: 'Real-time owner phone enrichment',
    fills: ['owner_phone', 'owner_mobile'],
    cost: '$0.14 / hit', baseUrl: 'https://gateway.datagma.net/api/ingress', logo: 'DG' },
  { id: 'custom',       name: 'Custom HTTP',  kind: 'Bring your own — JSON in, JSON out',
    fills: [],
    cost: '—', baseUrl: '', logo: '+' },
];

// What DB fields the user can map provider responses TO.
const DB_FIELDS = [
  { group: 'Owner contact',  fields: ['owner_name', 'owner_email', 'owner_phone', 'owner_title', 'owner_linkedin', 'owner_mobile', 'owner_age'] },
  { group: 'Company contact',fields: ['company_email', 'company_phone', 'website', 'address'] },
  { group: 'Firmographic',   fields: ['employees', 'revenue', 'established', 'tech_stack', 'ownership_history', 'last_funding'] },
  { group: 'Reputation',     fields: ['rating', 'reviews', 'review_summary'] },
];

function AddProviderModal({ t, onClose, onSave }) {
  const [step, setStep] = React.useState(0);
  const [picked, setPicked] = React.useState(null);
  const [apiKey, setApiKey] = React.useState('');
  const [baseUrl, setBaseUrl] = React.useState('');
  const [customName, setCustomName] = React.useState('');
  const [testStatus, setTestStatus] = React.useState('idle'); // idle | testing | ok | fail
  const [mappings, setMappings] = React.useState({});
  const [position, setPosition] = React.useState('5');
  const [maxCost, setMaxCost] = React.useState('0.20');
  const [triggerWhen, setTriggerWhen] = React.useState('any-empty');

  const isCustom = picked?.id === 'custom';
  const effectiveName = isCustom ? (customName || 'Custom provider') : picked?.name || '';

  const next = () => setStep(s => Math.min(3, s + 1));
  const back = () => setStep(s => Math.max(0, s - 1));

  const runTest = () => {
    setTestStatus('testing');
    setTimeout(() => {
      setTestStatus(apiKey.length > 6 ? 'ok' : 'fail');
      // pre-fill mappings from catalog defaults
      if (apiKey.length > 6 && picked && !isCustom) {
        const m = {};
        picked.fills.forEach(f => { m[f] = `response.${f.replace(/_/g, '.')}`; });
        setMappings(m);
      }
    }, 1100);
  };

  const submit = () => {
    onSave({ name: effectiveName, apiKey, baseUrl: baseUrl || picked?.baseUrl,
      fills: Object.keys(mappings), mappings, position: Number(position), maxCost, triggerWhen });
    onClose();
  };

  return (
    <div onClick={onClose} style={{
      position: 'fixed', inset: 0, background: 'rgba(0,0,0,.65)',
      display: 'flex', alignItems: 'center', justifyContent: 'center',
      zIndex: 100, animation: 'nsFadeIn 180ms',
      backdropFilter: 'blur(4px)',
    }}>
      <div onClick={e => e.stopPropagation()} style={{
        width: 720, maxHeight: '88vh',
        background: t.panel, border: `1px solid ${t.line}`, borderRadius: 12,
        boxShadow: '0 24px 64px rgba(0,0,0,.5)',
        display: 'flex', flexDirection: 'column', overflow: 'hidden',
      }}>
        {/* Header + stepper */}
        <div style={{ padding: '18px 24px', borderBottom: `1px solid ${t.line}` }}>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline' }}>
            <div>
              <MicroLabel t={t}>Add enrichment provider</MicroLabel>
              <div style={{ fontSize: 17, fontWeight: 600, marginTop: 4 }}>
                {['Choose template', 'Authenticate', 'Test & map fields', 'Configure waterfall'][step]}
              </div>
            </div>
            <span onClick={onClose} style={{ color: t.textMute, cursor: 'pointer',
              fontSize: 18, padding: 4 }}>×</span>
          </div>
          <Stepper t={t} step={step} />
        </div>

        {/* Body */}
        <div style={{ flex: 1, overflow: 'auto', padding: 24 }}>
          {step === 0 && <StepChoose t={t} picked={picked} setPicked={setPicked} />}
          {step === 1 && <StepAuth t={t} picked={picked} isCustom={isCustom}
            apiKey={apiKey} setApiKey={setApiKey}
            baseUrl={baseUrl} setBaseUrl={setBaseUrl}
            customName={customName} setCustomName={setCustomName} />}
          {step === 2 && <StepTest t={t} picked={picked} isCustom={isCustom}
            testStatus={testStatus} runTest={runTest}
            mappings={mappings} setMappings={setMappings} />}
          {step === 3 && <StepConfigure t={t} effectiveName={effectiveName}
            position={position} setPosition={setPosition}
            maxCost={maxCost} setMaxCost={setMaxCost}
            triggerWhen={triggerWhen} setTriggerWhen={setTriggerWhen}
            mappings={mappings} />}
        </div>

        {/* Footer */}
        <div style={{ padding: '14px 24px', borderTop: `1px solid ${t.line}`,
          display: 'flex', justifyContent: 'space-between', alignItems: 'center', background: t.bg }}>
          <span style={{ fontSize: 11.5, color: t.textMute }}>
            {step === 0 && 'Choose a template or bring your own HTTP endpoint.'}
            {step === 1 && (isCustom ? 'Custom: tell us where to POST.' : `Authenticate with ${picked?.name}.`)}
            {step === 2 && 'Map the response JSON to your DB fields.'}
            {step === 3 && 'This provider will be invoked according to the rules below.'}
          </span>
          <div style={{ display: 'flex', gap: 8 }}>
            {step > 0 && <Btn t={t} onClick={back}>← Back</Btn>}
            {step < 3 && <Btn t={t} primary onClick={next}
              disabled={step === 0 && !picked}>Continue →</Btn>}
            {step === 3 && <Btn t={t} primary icon="✓" onClick={submit}>Install provider</Btn>}
          </div>
        </div>
      </div>
    </div>
  );
}

function Stepper({ t, step }) {
  const labels = ['Choose', 'Auth', 'Map', 'Configure'];
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 4, marginTop: 14 }}>
      {labels.map((l, i) => (
        <React.Fragment key={l}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <span style={{ width: 20, height: 20, borderRadius: 10,
              background: i < step ? t.green : i === step ? t.accent : t.sub,
              color: i <= step ? '#fff' : t.textMute,
              fontSize: 10.5, fontWeight: 600, fontFamily: t.mono,
              display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
              {i < step ? '✓' : i + 1}
            </span>
            <span style={{ fontSize: 12, color: i <= step ? t.text : t.textMute }}>{l}</span>
          </div>
          {i < labels.length - 1 && <span style={{ flex: 1, height: 1,
            background: i < step ? t.green : t.line, margin: '0 6px' }} />}
        </React.Fragment>
      ))}
    </div>
  );
}

// ── Step 0 — Choose template ────────────────────────────────
function StepChoose({ t, picked, setPicked }) {
  return (
    <div style={{ display: 'grid', gridTemplateColumns: 'repeat(2, 1fr)', gap: 10 }}>
      {PROVIDER_CATALOG.map(p => {
        const a = picked?.id === p.id;
        return (
          <div key={p.id} onClick={() => setPicked(p)}
            style={{ padding: 14, borderRadius: 8, cursor: 'pointer',
              background: a ? t.accentSoft : t.sub,
              border: `1px solid ${a ? t.accent : t.line}`,
              transition: 'background 100ms' }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
              <div style={{ width: 36, height: 36, borderRadius: 8,
                background: a ? t.accent : t.line, color: a ? '#fff' : t.textDim,
                display: 'flex', alignItems: 'center', justifyContent: 'center',
                fontWeight: 700, fontSize: 13, fontFamily: t.mono }}>{p.logo}</div>
              <div style={{ flex: 1 }}>
                <div style={{ fontSize: 13.5, fontWeight: 600, color: t.text }}>{p.name}</div>
                <div style={{ fontSize: 11.5, color: t.textMute, marginTop: 2 }}>{p.kind}</div>
              </div>
              {a && <span style={{ color: t.accent }}>✓</span>}
            </div>
            {p.fills.length > 0 && (
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 10 }}>
                {p.fills.map(f => (
                  <span key={f} style={{ background: t.bg, color: t.textDim,
                    border: `1px solid ${t.line}`,
                    padding: '2px 7px', borderRadius: 10, fontSize: 10.5,
                    fontFamily: t.mono }}>{f}</span>
                ))}
              </div>
            )}
            <div style={{ marginTop: 10, fontSize: 11, color: t.amber,
              fontFamily: t.mono }}>{p.cost}</div>
          </div>
        );
      })}
    </div>
  );
}

// ── Step 1 — Auth ──────────────────────────────────────────
function StepAuth({ t, picked, isCustom, apiKey, setApiKey, baseUrl, setBaseUrl,
  customName, setCustomName }) {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
      {isCustom && (
        <LabeledInput t={t} label="Provider name"
          value={customName} onChange={setCustomName} placeholder="e.g. Internal owner-finder" />
      )}
      {(isCustom || picked) && (
        <LabeledInput t={t} label={isCustom ? 'Endpoint URL' : 'Base URL'}
          value={baseUrl} onChange={setBaseUrl}
          placeholder={picked?.baseUrl || 'https://your-api.com/lookup'}
          mono />
      )}
      <LabeledInput t={t} label="API key" type="password" mono
        value={apiKey} onChange={setApiKey}
        placeholder="sk-••••••••••••••••" />
      <LabeledInput t={t} label="Auth method"
        value="Bearer header (Authorization: Bearer …)" disabled />

      <div style={{ padding: 12, borderRadius: 6, background: t.accentSoft,
        border: `1px solid ${t.accent}44`, fontSize: 12, color: t.text,
        display: 'flex', gap: 10 }}>
        <span style={{ color: t.accent }}>🔒</span>
        <div>
          API keys are encrypted at rest with the workspace KMS key. They never
          appear in logs or run snapshots. You can rotate the key any time without
          re-installing the provider.
        </div>
      </div>
    </div>
  );
}

// ── Step 2 — Test & map ────────────────────────────────────
function StepTest({ t, picked, isCustom, testStatus, runTest, mappings, setMappings }) {
  const sampleResponse = picked && !isCustom ? sampleFor(picked.id) : DEFAULT_SAMPLE;
  return (
    <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 16 }}>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
        <MicroLabel t={t}>Sample request</MicroLabel>
        <div style={{ background: t.bg, border: `1px solid ${t.line}`, borderRadius: 6,
          padding: 12, fontFamily: t.mono, fontSize: 11, color: t.textDim, lineHeight: 1.6,
          whiteSpace: 'pre' }}>{
`POST /lookup
{
  "company": "Pacific Crest HVAC",
  "domain": "paccresthvac.com",
  "city": "Pasadena, CA"
}`
}</div>
        <Btn t={t} primary icon={testStatus === 'testing' ? '⟳' : '▶'}
          onClick={runTest}>
          {testStatus === 'testing' ? 'Testing…' : testStatus === 'ok' ? 'Re-run test' : 'Send test request'}
        </Btn>
        {testStatus === 'ok' && (
          <div style={{ padding: '8px 12px', background: t.greenSoft,
            border: `1px solid ${t.green}44`, borderRadius: 6, fontSize: 11.5, color: t.green,
            display: 'flex', alignItems: 'center', gap: 8 }}>
            <span>✓</span> 200 OK · 412ms · 7 fields returned
          </div>
        )}
        {testStatus === 'fail' && (
          <div style={{ padding: '8px 12px', background: t.redSoft,
            border: `1px solid ${t.red}44`, borderRadius: 6, fontSize: 11.5, color: t.red,
            display: 'flex', alignItems: 'center', gap: 8 }}>
            <span>×</span> Auth failed — check API key
          </div>
        )}
        <MicroLabel t={t}>Response</MicroLabel>
        <pre style={{ background: t.bg, border: `1px solid ${t.line}`, borderRadius: 6,
          padding: 12, fontFamily: t.mono, fontSize: 10.5, color: t.text,
          margin: 0, lineHeight: 1.55, overflow: 'auto', maxHeight: 280 }}>
          {testStatus === 'ok' ? sampleResponse :
            testStatus === 'idle' ? '// run the test to see response' :
            testStatus === 'testing' ? '// waiting…' :
            '// no response'}
        </pre>
      </div>
      <div>
        <MicroLabel t={t}>Map response → DB field</MicroLabel>
        <div style={{ marginTop: 10, display: 'flex', flexDirection: 'column', gap: 12 }}>
          {DB_FIELDS.map(g => (
            <div key={g.group}>
              <div style={{ fontSize: 11, color: t.textMute, marginBottom: 5,
                fontWeight: 500 }}>{g.group}</div>
              <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
                {g.fields.map(f => (
                  <MappingRow key={f} t={t} field={f}
                    value={mappings[f] || ''}
                    suggested={testStatus === 'ok' && !isCustom && picked?.fills?.includes(f)}
                    onChange={v => setMappings({ ...mappings, [f]: v })} />
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

function MappingRow({ t, field, value, suggested, onChange }) {
  const [hover, setHover] = React.useState(false);
  return (
    <div onMouseEnter={() => setHover(true)} onMouseLeave={() => setHover(false)}
      style={{ display: 'grid', gridTemplateColumns: '110px 1fr', gap: 8,
        padding: '5px 0', alignItems: 'center' }}>
      <span style={{ fontFamily: t.mono, fontSize: 11, color: t.textDim }}>{field}</span>
      <input value={value} onChange={e => onChange(e.target.value)}
        placeholder={suggested ? '↳ suggested · click to accept' : '— skip'}
        onFocus={() => { if (suggested && !value) onChange(`response.${field.replace(/_/g, '.')}`); }}
        style={{
          background: suggested && !value ? t.accentSoft : t.sub,
          border: `1px solid ${suggested && !value ? t.accent + '55' : t.line}`,
          color: value ? t.text : suggested ? t.accentTx : t.textMute,
          fontFamily: t.mono, fontSize: 11, padding: '4px 8px',
          borderRadius: 4, outline: 'none' }} />
    </div>
  );
}

// ── Step 3 — Configure ─────────────────────────────────────
function StepConfigure({ t, effectiveName, position, setPosition, maxCost, setMaxCost,
  triggerWhen, setTriggerWhen, mappings }) {
  const fillCount = Object.values(mappings).filter(Boolean).length;
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
        <SummaryTile t={t} label="Provider" value={effectiveName} />
        <SummaryTile t={t} label="Fields it fills" value={`${fillCount} mapped`}
          tone={fillCount ? t.green : t.amber} />
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
        <LabeledInput t={t} label="Waterfall position"
          value={position} onChange={setPosition} mono
          hint={`Calls before position ${Number(position) + 1}, after ${Number(position) - 1}`} />
        <LabeledInput t={t} label="Max cost per hit (USD)"
          value={maxCost} onChange={setMaxCost} mono
          hint="Skip provider if estimate exceeds" />
      </div>

      <div>
        <MicroLabel t={t}>Invocation trigger</MicroLabel>
        <div style={{ display: 'flex', flexDirection: 'column', gap: 6, marginTop: 10 }}>
          {[
            ['any-empty',  'When any mapped field is empty', 'Calls provider for every lead until at least one mapped field is filled.'],
            ['all-empty',  'Only when all mapped fields are empty', 'Cheaper — skip if any prior provider filled even one of these fields.'],
            ['tier-gate',  'Only for Tier 1 + Tier 2 leads', 'Save spend on Tier 3 or hard-removes.'],
            ['always',     'Always call (low-priority backfill)', 'Use when this provider adds confidence even on filled fields.'],
          ].map(([id, label, sub]) => {
            const a = triggerWhen === id;
            return (
              <div key={id} onClick={() => setTriggerWhen(id)}
                style={{ display: 'flex', gap: 10, padding: '8px 12px',
                  background: a ? t.accentSoft : t.sub,
                  border: `1px solid ${a ? t.accent + '55' : t.line}`,
                  borderRadius: 6, cursor: 'pointer' }}>
                <span style={{ width: 14, height: 14, borderRadius: 7,
                  border: `1.5px solid ${a ? t.accent : t.textMute}`,
                  background: a ? t.accent : 'transparent',
                  flexShrink: 0, marginTop: 2 }} />
                <div>
                  <div style={{ fontSize: 12.5, fontWeight: 500, color: t.text }}>{label}</div>
                  <div style={{ fontSize: 11, color: t.textMute, marginTop: 2 }}>{sub}</div>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

function SummaryTile({ t, label, value, tone }) {
  return (
    <div style={{ background: t.sub, border: `1px solid ${t.line}`, borderRadius: 6,
      padding: '10px 12px' }}>
      <div style={{ fontSize: 10.5, color: t.textMute }}>{label}</div>
      <div style={{ fontSize: 14, fontWeight: 600, marginTop: 2, color: tone || t.text }}>{value}</div>
    </div>
  );
}

function LabeledInput({ t, label, hint, type = 'text', value, onChange, placeholder, disabled, mono }) {
  return (
    <div>
      <div style={{ fontSize: 11.5, color: t.textDim, marginBottom: 5 }}>{label}</div>
      <input type={type} value={value} disabled={disabled}
        onChange={e => onChange?.(e.target.value)}
        placeholder={placeholder}
        style={{
          width: '100%', background: t.sub, border: `1px solid ${t.line}`,
          borderRadius: 6, padding: '7px 10px',
          color: disabled ? t.textMute : t.text,
          fontFamily: mono ? t.mono : 'inherit',
          fontSize: 13, outline: 'none', boxSizing: 'border-box' }} />
      {hint && <div style={{ fontSize: 10.5, color: t.textMute, marginTop: 4 }}>{hint}</div>}
    </div>
  );
}

const DEFAULT_SAMPLE = `{
  "name": "Pacific Crest HVAC",
  "domain": "paccresthvac.com",
  "owner": {
    "name": "Marcus Reyes",
    "email": "marcus@paccresthvac.com",
    "phone": "+1 626 555 0142"
  },
  "company": {
    "employees": 18,
    "revenue_estimate": 2400000,
    "established": 2011
  },
  "confidence": 0.91
}`;

function sampleFor(id) {
  if (id === 'clearbit') return `{
  "company": {
    "metrics": {
      "employees": 18,
      "annualRevenue": 2400000,
      "estimatedAnnualRevenue": "1M-5M"
    },
    "foundedYear": 2011,
    "tech": ["Salesforce", "Mailchimp", "Stripe"]
  },
  "confidence": 0.91
}`;
  if (id === 'zoominfo') return `{
  "contact": {
    "firstName": "Marcus",
    "lastName": "Reyes",
    "email": "marcus@paccresthvac.com",
    "phone": "+1 626 555 0142",
    "title": "Owner / Operator"
  },
  "company": { "size": 18 }
}`;
  if (id === 'bettercontact') return `{
  "result": {
    "emails": [
      { "address": "marcus@paccresthvac.com", "confidence": 96, "source": "smtp+gmail" }
    ]
  }
}`;
  if (id === 'crunchbase') return `{
  "properties": {
    "num_employees_enum": "10-50",
    "revenue_range": "less_than_5m",
    "founded_on": "2011-04-12",
    "operating_status": "operating"
  }
}`;
  if (id === 'datagma') return `{
  "phone": "+1 626 555 0142",
  "phone_type": "mobile",
  "confidence": 88
}`;
  return DEFAULT_SAMPLE;
}

window.AddProviderModal = AddProviderModal;
