// PipelineDag — the spine of the Live-run screen. Horizontal SVG flow of 7
// stages with done/active/future visual states, dashed edges into the future,
// and 3 accent dots animating along the edge leaving the active node.
//
// Active-stage mapping (events → stage index) is the responsibility of the
// caller; this component renders whatever `active` it's given. Counts are
// passed in (`counts[i]` = number under stage i).
//
// MiniStages is the same idea condensed to a horizontal strip of 7 segment
// bars — used inside the Overview screen's "Active run" card.

import type { CSSProperties } from 'react'
import { theme, anim } from '../theme'

export type StageId = 'source' | 'normalize' | 'tier' | 'enrich' | 'recover' | 'verify' | 'export'

export type StageDef = { id: StageId; label: string; sub: string }

// The seven stages, in pipeline order. The `sub` text mirrors the prototype;
// it appears under each circle in the full-size DAG and is omitted in compact.
export const PIPELINE_STAGES: readonly StageDef[] = [
  { id: 'source',    label: 'Source',    sub: 'Google Places' },
  { id: 'normalize', label: 'Normalize', sub: 'Dedupe / tidy' },
  { id: 'tier',      label: 'Tier',      sub: 'Score & drop' },
  { id: 'enrich',    label: 'Enrich',    sub: 'Provider waterfall' },
  { id: 'recover',   label: 'Recover',   sub: 'Domain + scrape' },
  { id: 'verify',    label: 'Verify',    sub: 'Email / phone' },
  { id: 'export',    label: 'Export',    sub: 'Notion CRM' },
] as const

export type PipelineDagProps = {
  // 0-based active stage index. -1 (or any value outside 0..stages.length-1)
  // renders all stages as future.
  active: number
  // One count per stage. Padded with empty strings if shorter.
  counts?: ReadonlyArray<number | string>
  compact?: boolean
  onStageClick?: (id: StageId) => void
  style?: CSSProperties
}

export function PipelineDag({
  active,
  counts = [],
  compact = false,
  onStageClick,
  style,
}: PipelineDagProps) {
  const stages = PIPELINE_STAGES
  const W = 1200
  const H = compact ? 84 : 130
  const cy = compact ? 36 : 64
  const r = compact ? 14 : 18
  const labelTopY = compact ? 14 : 30
  const bottomY = compact ? 76 : 94
  const subY = compact ? 90 : 108
  const xs = stages.map((_, i) => 50 + i * ((W - 100) / (stages.length - 1)))
  const hasActiveEdge = active >= 0 && active < stages.length - 1
  return (
    <div style={style}>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        width="100%"
        height={H}
        style={{ display: 'block' }}
        role="img"
        aria-label="Pipeline stages"
      >
        {/* Edges between stages */}
        {stages.slice(0, -1).map((_, i) => (
          <line
            key={i}
            x1={xs[i] + r}
            x2={xs[i + 1] - r}
            y1={cy}
            y2={cy}
            stroke={i < active ? theme.green : i === active ? theme.accent : theme.line}
            strokeWidth="1.5"
            strokeDasharray={i < active ? '0' : '4,4'}
          />
        ))}

        {/* 3 accent dots animating along the edge leaving the active node */}
        {hasActiveEdge &&
          [0, 1, 2].map((i) => (
            <circle key={`dot-${i}`} cx={xs[active] + r} cy={cy} r="3.5" fill={theme.accent}>
              <animate
                attributeName="cx"
                from={xs[active] + r}
                to={xs[active + 1] - r}
                dur={`${1.6 + i * 0.4}s`}
                begin={`${i * 0.5}s`}
                repeatCount="indefinite"
              />
              <animate
                attributeName="opacity"
                values="0;1;1;0"
                dur={`${1.6 + i * 0.4}s`}
                begin={`${i * 0.5}s`}
                repeatCount="indefinite"
              />
            </circle>
          ))}

        {/* Stage nodes */}
        {stages.map((s, i) => {
          const done = i < active
          const act = i === active
          return (
            <g
              key={s.id}
              onClick={() => onStageClick?.(s.id)}
              style={{ cursor: onStageClick ? 'pointer' : 'default' }}
              data-stage={s.id}
              data-state={done ? 'done' : act ? 'active' : 'future'}
            >
              <circle
                cx={xs[i]}
                cy={cy}
                r={r}
                fill={done ? theme.greenSoft : act ? theme.accentSoft : theme.sub}
                stroke={done ? theme.green : act ? theme.accent : theme.line}
                strokeWidth="1.5"
              />
              <text
                x={xs[i]}
                y={cy + 4}
                textAnchor="middle"
                fontFamily={theme.fontMono}
                fontSize="10.5"
                fill={done ? theme.green : act ? theme.accent : theme.textDim}
              >
                {i + 1}
              </text>
              <text
                x={xs[i]}
                y={labelTopY}
                textAnchor="middle"
                fontFamily={theme.fontSans}
                fontSize="12"
                fontWeight="600"
                fill={i <= active ? theme.text : theme.textDim}
              >
                {s.label}
              </text>
              <text
                x={xs[i]}
                y={bottomY}
                textAnchor="middle"
                fontFamily={theme.fontMono}
                fontSize="10.5"
                fill={theme.textMute}
              >
                {counts[i] ?? ''}
              </text>
              {!compact && (
                <text
                  x={xs[i]}
                  y={subY}
                  textAnchor="middle"
                  fontFamily={theme.fontSans}
                  fontSize="10"
                  fill={theme.textMute}
                >
                  {s.sub}
                </text>
              )}
              {act && (
                <circle cx={xs[i]} cy={cy} r={r + 4} fill="none" stroke={theme.accent} strokeWidth="1.5" opacity="0.4">
                  <animate
                    attributeName="r"
                    values={`${r + 2};${r + 8};${r + 2}`}
                    dur="1.8s"
                    repeatCount="indefinite"
                  />
                  <animate attributeName="opacity" values="0.5;0;0.5" dur="1.8s" repeatCount="indefinite" />
                </circle>
              )}
            </g>
          )
        })}
      </svg>
    </div>
  )
}

// ── MiniStages — compact horizontal segment-bar strip ────────────────────

export type MiniStagesProps = {
  active: number
  counts?: ReadonlyArray<number | string>
}

export function MiniStages({ active, counts = [] }: MiniStagesProps) {
  const stages = PIPELINE_STAGES
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
      {stages.map((s, i) => (
        <div key={s.id} style={{ display: 'flex', alignItems: 'center' }}>
          <div
            style={{
              flex: 1,
              display: 'flex',
              flexDirection: 'column',
              gap: 4,
              minWidth: 0,
              width: 90,
            }}
            data-stage={s.id}
            data-state={i < active ? 'done' : i === active ? 'active' : 'future'}
          >
            <div
              style={{
                height: 6,
                borderRadius: 3,
                background:
                  i < active ? theme.green : i === active ? theme.accent : theme.line,
                opacity: i === active + 1 ? 0.5 : 1,
                position: 'relative',
                overflow: 'hidden',
              }}
            >
              {i === active && (
                <div
                  aria-hidden="true"
                  style={{
                    position: 'absolute',
                    inset: 0,
                    background: `linear-gradient(90deg, transparent 0%, ${theme.accent}cc 50%, transparent 100%)`,
                    animation: anim.pulse,
                  }}
                />
              )}
            </div>
            <div
              style={{
                fontSize: 10.5,
                color: i <= active ? theme.text : theme.textMute,
                fontWeight: 500,
              }}
            >
              {s.label}
            </div>
            <div style={{ fontSize: 10, color: theme.textMute, fontFamily: theme.fontMono }}>
              {counts[i] ?? ''}
            </div>
          </div>
          {i < stages.length - 1 && (
            <span aria-hidden="true" style={{ color: theme.textMute, fontSize: 9, margin: '0 4px' }}>
              →
            </span>
          )}
        </div>
      ))}
    </div>
  )
}
