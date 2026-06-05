/* global React, NS_DATA, NS_TOKENS */
// Shell components: sidebar, header, buttons, common pills.
// All take a theme `t` from NS_TOKENS.theme(accent, density).

function Sidebar({ t, active, goto }) {
  const items = [
    { id: 'home',    label: 'Overview',    icon: '◇' },
    { id: 'new',     label: 'New run',     icon: '+' },
    { id: 'live',    label: 'Live runs',   icon: '◉', badge: '1' },
    { id: 'crm',     label: 'CRM',         icon: '☷', badge: '247' },
    { id: 'history', label: 'Run history', icon: '↺' },
    { id: 'usage',   label: 'API usage',   icon: '↯' },
    { id: 'config',  label: 'Settings',    icon: '⚙' },
  ];
  return (
    <div style={{ width: 220, background: t.bg, borderRight: `1px solid ${t.line}`,
      display: 'flex', flexDirection: 'column', padding: '14px 10px', flexShrink: 0 }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 9, padding: '4px 8px 16px' }}>
        <div style={{ width: 22, height: 22, borderRadius: 6,
          background: `linear-gradient(135deg, ${t.accent} 0%, ${t.pink} 100%)`,
          display: 'flex', alignItems: 'center', justifyContent: 'center',
          fontSize: 11, fontWeight: 700, color: '#fff' }}>N</div>
        <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.1 }}>
          <span style={{ fontSize: 13.5, fontWeight: 600, letterSpacing: -0.3 }}>Ne'Source</span>
          <span style={{ fontSize: 11, color: t.textMute, marginTop: 2 }}>Broeren Haile</span>
        </div>
        <span style={{ marginLeft: 'auto', color: t.textMute, fontSize: 11 }}>⌄</span>
      </div>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 1 }}>
        {items.map(i => (
          <NavItem key={i.id} t={t} item={i}
            active={active === i.id}
            onClick={() => goto(i.id)} />
        ))}
      </div>
      <div style={{ marginTop: 18, padding: '0 8px' }}>
        <div style={{ fontSize: 10.5, letterSpacing: 0.6, color: t.textMute,
          textTransform: 'uppercase', fontWeight: 600, marginBottom: 8 }}>Saved searches</div>
        {['HVAC · SoCal', 'Pool service · OC', 'Roofing · LA'].map(s => (
          <div key={s} className="ns-hov" style={{ display: 'flex', alignItems: 'center', gap: 8,
            padding: '4px 4px', borderRadius: 4, color: t.textDim, fontSize: 12.5, cursor: 'pointer' }}>
            <span style={{ width: 4, height: 4, borderRadius: 2, background: t.textMute }} />
            {s}
          </div>
        ))}
      </div>
      <div style={{ marginTop: 'auto', display: 'flex', alignItems: 'center', gap: 8,
        padding: 8, borderRadius: 6, background: t.sub, cursor: 'pointer' }} className="ns-hov">
        <div style={{ width: 22, height: 22, borderRadius: 11, background: t.accentSoft,
          color: t.accentTx, fontWeight: 600, display: 'flex', alignItems: 'center',
          justifyContent: 'center', fontSize: 11 }}>JT</div>
        <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.15 }}>
          <span style={{ fontSize: 12, color: t.text }}>J. Tarango</span>
          <span style={{ fontSize: 10.5, color: t.textMute }}>Acquisitions</span>
        </div>
      </div>
    </div>
  );
}

function NavItem({ t, item, active, onClick }) {
  const [hover, setHover] = React.useState(false);
  return (
    <div onClick={onClick}
      onMouseEnter={() => setHover(true)} onMouseLeave={() => setHover(false)}
      style={{ display: 'flex', alignItems: 'center', gap: 9,
        padding: '6px 8px', borderRadius: 5, cursor: 'pointer',
        background: active ? t.hover : hover ? t.lineSoft : 'transparent',
        color: active ? t.text : t.textDim, fontSize: 13,
        transition: 'background 80ms' }}>
      <span style={{ width: 14, color: active ? t.accent : t.textMute, fontSize: 11, flexShrink: 0 }}>{item.icon}</span>
      <span style={{ whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>{item.label}</span>
      {item.badge && (
        <span style={{ marginLeft: 'auto', fontSize: 10.5, color: t.textMute,
          background: t.sub, padding: '1px 6px', borderRadius: 4, flexShrink: 0 }}>{item.badge}</span>
      )}
    </div>
  );
}

function Header({ t, breadcrumb, title, subtitle, actions }) {
  return (
    <div style={{ borderBottom: `1px solid ${t.line}`, padding: '14px 24px',
      display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
      <div style={{ minWidth: 0 }}>
        {breadcrumb && (
          <div style={{ fontSize: 11.5, color: t.textMute, marginBottom: 4 }}>{breadcrumb}</div>
        )}
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span style={{ fontSize: 18, fontWeight: 600, letterSpacing: -0.4 }}>{title}</span>
          {subtitle}
        </div>
      </div>
      <div style={{ display: 'flex', gap: 6, flexShrink: 0 }}>{actions}</div>
    </div>
  );
}

function Btn({ t, children, primary, icon, onClick, size = 'md', danger }) {
  const [hover, setHover] = React.useState(false);
  const [active, setActive] = React.useState(false);
  const px = size === 'sm' ? '5px 10px' : '6px 12px';
  const fontSize = size === 'sm' ? 12 : 12.5;
  const baseBg = primary ? t.accent : danger ? t.redSoft : t.sub;
  const baseColor = primary ? '#fff' : danger ? t.red : t.text;
  return (
    <button onClick={onClick}
      onMouseEnter={() => setHover(true)} onMouseLeave={() => { setHover(false); setActive(false); }}
      onMouseDown={() => setActive(true)} onMouseUp={() => setActive(false)}
      style={{
        padding: px, fontSize, fontWeight: 500,
        border: primary ? 'none' : `1px solid ${t.line}`,
        background: primary
          ? (active ? t.accentDk : hover ? t.accent : t.accent)
          : (hover ? t.hover : baseBg),
        color: baseColor,
        borderRadius: 6, cursor: 'pointer', fontFamily: 'inherit',
        display: 'inline-flex', alignItems: 'center', gap: 6,
        letterSpacing: -0.1, transition: 'background 90ms, transform 90ms',
        transform: active ? 'translateY(0.5px)' : 'none',
        boxShadow: primary
          ? `0 1px 2px ${t.accent}66, inset 0 1px 0 rgba(255,255,255,.12)`
          : 'none',
      }}>{icon && <span style={{ fontSize: 12 }}>{icon}</span>}{children}</button>
  );
}

function MicroLabel({ t, children }) {
  return <div style={{ fontSize: 10.5, letterSpacing: 0.6, color: t.textMute,
    textTransform: 'uppercase', fontWeight: 600 }}>{children}</div>;
}

function Card({ t, title, subtitle, children, padding = 16, style }) {
  return (
    <div style={{ background: t.panel, border: `1px solid ${t.line}`, borderRadius: 10, padding, ...style }}>
      {(title || subtitle) && (
        <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', marginBottom: 12 }}>
          {title && <span style={{ fontSize: 13.5, fontWeight: 600 }}>{title}</span>}
          {subtitle && <span style={{ fontSize: 11.5, color: t.textMute }}>{subtitle}</span>}
        </div>
      )}
      {children}
    </div>
  );
}

function TierBadge({ t, tier }) {
  const m = {
    1: { bg: t.greenSoft, fg: t.green },
    2: { bg: t.accentSoft, fg: t.accentTx },
    3: { bg: '#21201A', fg: t.textDim },
  }[tier] || { bg: t.sub, fg: t.textMute };
  return <span style={{ background: m.bg, color: m.fg, fontSize: 10.5,
    padding: '2px 7px', borderRadius: 10, fontWeight: 600, justifySelf: 'start' }}>T{tier}</span>;
}

function CrmPill({ t, status }) {
  const colors = {
    Hot:          { bg: t.amberSoft, c: t.amber },
    Qualified:    { bg: t.greenSoft, c: t.green },
    Contacted:    { bg: t.blueSoft,  c: t.blue },
    Nurture:      { bg: t.accentSoft, c: t.accentTx },
    New:          { bg: t.cyanSoft,  c: t.cyan },
    Disqualified: { bg: t.redSoft,   c: t.red },
  }[status] || { bg: t.sub, c: t.textDim };
  return (
    <span style={{ background: colors.bg, color: colors.c, fontSize: 11, padding: '2px 8px',
      borderRadius: 4, fontWeight: 500, display: 'inline-flex', alignItems: 'center', gap: 5, justifySelf: 'start' }}>
      <span style={{ width: 5, height: 5, borderRadius: 3, background: colors.c }} />{status}
    </span>
  );
}

function LiveDot({ t, label = 'Running' }) {
  return (
    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 11.5,
      color: t.green, background: t.greenSoft, padding: '3px 9px', borderRadius: 4 }}>
      <span style={{ width: 5, height: 5, borderRadius: 3, background: t.green,
        boxShadow: `0 0 8px ${t.green}`, animation: 'nsBlink 1.4s infinite' }} />
      {label}
    </span>
  );
}

function FeedCard({ t, ev }) {
  const tone = {
    info:    { c: t.blue,    bg: t.blueSoft, icon: 'ⓘ' },
    success: { c: t.green,   bg: t.greenSoft, icon: '✓' },
    lead:    { c: t.cyan,    bg: t.cyanSoft, icon: '◇' },
    verbose: { c: t.textDim, bg: t.sub, icon: '·' },
    warn:    { c: t.amber,   bg: t.amberSoft, icon: '!' },
    error:   { c: t.red,     bg: t.redSoft, icon: '×' },
  }[ev.kind] || { c: t.text, bg: t.sub, icon: '·' };
  return (
    <div style={{ display: 'flex', alignItems: 'flex-start', gap: 10, padding: '7px 0',
      borderBottom: `1px solid ${t.lineSoft}` }}>
      <div style={{ width: 22, height: 22, borderRadius: 5, background: tone.bg, color: tone.c,
        display: 'flex', alignItems: 'center', justifyContent: 'center',
        fontSize: 11, fontWeight: 600, flexShrink: 0 }}>{tone.icon}</div>
      <div style={{ flex: 1, minWidth: 0 }}>
        <div style={{ fontSize: 12, color: t.text, overflow: 'hidden',
          textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{ev.msg}</div>
        <div style={{ fontSize: 10.5, color: t.textMute, marginTop: 1, fontFamily: t.mono }}>{ev.t}</div>
      </div>
    </div>
  );
}

function MiniFact({ t, label, value, accent }) {
  return (
    <div style={{ background: t.sub, border: `1px solid ${t.line}`, borderRadius: 8, padding: '10px 12px' }}>
      <div style={{ fontSize: 11, color: t.textMute }}>{label}</div>
      <div style={{ fontSize: 17, fontWeight: 600, marginTop: 2,
        color: accent ? t.accent : t.text, letterSpacing: -0.3 }}>{value}</div>
    </div>
  );
}

function Spin({ t }) {
  return (
    <span style={{ display: 'inline-block', width: 12, height: 12, borderRadius: 6,
      border: `1.5px solid ${t.accent}`, borderTopColor: 'transparent',
      animation: 'nsSpin .9s linear infinite' }} />
  );
}

function ProviderBadge({ t, name }) {
  const b = NS_DATA.PROVIDER_BADGES[name];
  if (!b) return null;
  return <span style={{ background: b.bg, color: b.fg, fontSize: 10, padding: '1px 7px',
    borderRadius: 9, fontWeight: 500 }}>{name}</span>;
}

Object.assign(window, {
  Sidebar, Header, Btn, MicroLabel, Card, TierBadge, CrmPill, LiveDot,
  FeedCard, MiniFact, Spin, ProviderBadge,
});
