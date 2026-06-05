/* global React, NS_DATA */
// PipelineDag — horizontal stage flow with animated dots between active stages.
// Accepts:
//   t       — theme tokens
//   counts  — array of numbers (one per stage)
//   active  — index of currently-active stage
//   compact — bool: small variant for the home dashboard
function PipelineDag({ t, counts, active = 3, compact = false, onStageClick }) {
  const stages = NS_DATA.PIPELINE_STAGES;
  const W = 1200;
  const H = compact ? 84 : 130;
  const cy = compact ? 36 : 64;
  const r  = compact ? 14 : 18;
  const labelTopY = compact ? 14 : 30;
  const bottomY  = compact ? 76 : 94;
  const subY     = compact ? 90 : 108;
  const xs = stages.map((_, i) => 50 + i * ((W - 100) / (stages.length - 1)));

  return (
    <div style={{ position: 'relative' }}>
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" height={H} style={{ display: 'block' }}>
        {stages.slice(0, -1).map((_, i) => (
          <line key={i} x1={xs[i] + r} x2={xs[i + 1] - r} y1={cy} y2={cy}
            stroke={i < active ? t.green : i === active ? t.accent : t.line}
            strokeWidth="1.5" strokeDasharray={i < active ? '0' : '4,4'} />
        ))}
        {/* moving dots between active stage and next */}
        {[0, 1, 2].map(i => (
          <circle key={i} cx={xs[active] + r} cy={cy} r="3.5" fill={t.accent}>
            <animate attributeName="cx" from={xs[active] + r} to={xs[active + 1] - r}
              dur={`${1.6 + i * 0.4}s`} begin={`${i * 0.5}s`} repeatCount="indefinite" />
            <animate attributeName="opacity" values="0;1;1;0"
              dur={`${1.6 + i * 0.4}s`} begin={`${i * 0.5}s`} repeatCount="indefinite" />
          </circle>
        ))}
        {stages.map((s, i) => {
          const done = i < active;
          const act = i === active;
          return (
            <g key={s.id} onClick={() => onStageClick?.(s.id)}
              style={{ cursor: onStageClick ? 'pointer' : 'default' }}>
              <circle cx={xs[i]} cy={cy} r={r}
                fill={done ? t.greenSoft : act ? t.accentSoft : t.sub}
                stroke={done ? t.green : act ? t.accent : t.line}
                strokeWidth="1.5" />
              <text x={xs[i]} y={cy + 4} textAnchor="middle"
                fontFamily={t.mono} fontSize="10.5"
                fill={done ? t.green : act ? t.accent : t.textDim}>{i + 1}</text>
              <text x={xs[i]} y={labelTopY} textAnchor="middle"
                fontFamily={t.sans} fontSize="12" fontWeight="600"
                fill={i <= active ? t.text : t.textDim}>{s.label}</text>
              <text x={xs[i]} y={bottomY} textAnchor="middle"
                fontFamily={t.mono} fontSize="10.5" fill={t.textMute}>
                {counts[i]}
              </text>
              {!compact && (
                <text x={xs[i]} y={subY} textAnchor="middle"
                  fontFamily={t.sans} fontSize="10" fill={t.textMute}>{s.sub}</text>
              )}
              {act && (
                <circle cx={xs[i]} cy={cy} r={r + 4} fill="none" stroke={t.accent}
                  strokeWidth="1.5" opacity="0.4">
                  <animate attributeName="r" values={`${r + 2};${r + 8};${r + 2}`} dur="1.8s" repeatCount="indefinite" />
                  <animate attributeName="opacity" values="0.5;0;0.5" dur="1.8s" repeatCount="indefinite" />
                </circle>
              )}
            </g>
          );
        })}
      </svg>
    </div>
  );
}

// MiniStages — even smaller, used in cards.
function MiniStages({ t, counts, active }) {
  const stages = NS_DATA.PIPELINE_STAGES;
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
      {stages.map((s, i) => (
        <React.Fragment key={s.id}>
          <div style={{ flex: 1, display: 'flex', flexDirection: 'column', gap: 4 }}>
            <div style={{
              height: 6, borderRadius: 3,
              background: i < active ? t.green : i === active ? t.accent : t.line,
              opacity: i === active + 1 ? 0.5 : 1,
              position: 'relative', overflow: 'hidden'
            }}>
              {i === active && <div style={{
                position: 'absolute', inset: 0,
                background: `linear-gradient(90deg, transparent 0%, ${t.accent}cc 50%, transparent 100%)`,
                animation: 'nsPulse 1.6s linear infinite'
              }} />}
            </div>
            <div style={{ fontSize: 10.5, color: i <= active ? t.text : t.textMute, fontWeight: 500 }}>{s.label}</div>
            <div style={{ fontSize: 10, color: t.textMute, fontFamily: t.mono }}>{counts[i]}</div>
          </div>
          {i < stages.length - 1 && <span style={{ color: t.textMute, fontSize: 9 }}>→</span>}
        </React.Fragment>
      ))}
    </div>
  );
}

Object.assign(window, { PipelineDag, MiniStages });
