# Handoff: Ne'Source — Sourcing Pipeline + CRM

## Overview
Ne'Source is an SMB sourcing pipeline for acquisition targeting, used by a small
internal acquisitions team at Broeren Haile Holdings. It finds small-to-mid-sized
businesses in Southern California, scores them for acquisition fit, enriches them with
real owner contact data via a provider waterfall, and exports call-ready records to a
Notion CRM. Runs stream live over WebSocket.

This handoff covers the full app shell: **Overview, New run, Live run, CRM, Lead detail,
Run history, API usage, and Settings** — including the add-enrichment-provider workflow
and the per-field enrichment-waterfall visualizations.

---

## About the Design Files
The files in `source/` are **design references created in HTML/React-via-Babel** — runnable
prototypes that demonstrate intended look, layout, and behavior. **They are not production
code to copy directly.** They use inline styles, global-scope component registration
(`window.X = …`), and an in-browser Babel transform — none of which belong in a real build.

Your task is to **recreate these designs in the target codebase's environment**, using its
established patterns and libraries. The existing app is described as **React + WebSocket
frontend, FastAPI + Postgres backend, Notion API for export**. If you're working in that
React app, port these screens into it using the project's component library, routing, state
management, and styling solution. If the frontend doesn't exist yet, build it in React with
a styling approach of your choice (CSS Modules, Tailwind, styled-components, etc.) — the
design tokens below map cleanly onto any of them.

The prototype fakes all data (see `source/data.js`) and all network activity. Wire the real
screens to the actual REST + WebSocket endpoints.

---

## Fidelity
**High-fidelity (hifi).** Final colors, typography, spacing, and interactions are all
specified. Recreate the UI to match — exact hex values, font sizes, and spacing are
documented below and present in the source files. The one liberty you should take: replace
the text-glyph icons (◇, ◉, �do, ⚙, etc.) with a real icon set. The original product used
**Lucide** (Menu, Play, Pause, Loader2, Upload, X, Plus, Trash2, Download, ChevronRight/Down/Up,
GripHorizontal) — prefer that.

---

## Design Direction
"Linear-modern": neutral near-black grays, a single violet accent, restrained use of color,
generous whitespace within dense data. Square-ish cards with 6–10px radii, hairline borders,
subtle hover states. Sans for UI, mono for data values (IDs, costs, counts, phone numbers,
API keys, timestamps).

---

## Design Tokens

### Color — base theme (dark)
| Token | Hex | Use |
|---|---|---|
| `bg` | `#08090A` | App background, sidebar |
| `panel` | `#0E0F11` | Cards, panels |
| `sub` | `#131416` | Sub-cards, inputs, chips |
| `hover` | `#1A1B1E` | Row/item hover |
| `hoverHi` | `#22232A` | Stronger hover |
| `line` | `#1F2024` | Borders, dividers |
| `lineSoft` | `#181A1D` | Subtle row dividers |
| `text` | `#EEF0F3` | Primary text |
| `textDim` | `#9BA0AB` | Secondary text |
| `textMute` | `#5D6370` | Tertiary / labels / placeholders |

### Color — accent (user-switchable; violet is default)
| Variant | `c` (accent) | `dark` | `soft` (bg tint) | `text` (on-dark) |
|---|---|---|---|---|
| **violet** (default) | `#7B6CF6` | `#5849C7` | `#1F1A39` | `#A99CFF` |
| blue | `#5B8DF7` | `#3B6FE0` | `#15203C` | `#8AB0FF` |
| teal | `#3FCFB5` | `#27A893` | `#0E2B27` | `#5FE5CB` |
| coral | `#F58A6C` | `#D86A4F` | `#321A14` | `#FFA88E` |

### Color — semantic
| Token | Hex | Soft bg |
|---|---|---|
| green (success / Tier 1 / running) | `#3FCF8E` | `#0E2820` |
| amber (warning / cost / Hot) | `#F2B544` | `#2A1F0C` |
| red (error / DQ) | `#F26D6D` | `#2A1010` |
| blue (info / Contacted) | `#5E9CF7` | `#0F1A2B` |
| cyan (per-lead / New) | `#5BE9D3` | `#0C2426` |
| pink (logo gradient end) | `#F58AD0` | — |

### Provider source-badge colors (per-field attribution)
`Places` `#34d399` · `Hunter` `#4ade80` · `Apollo` `#60a5fa` · `Sixtyfour` `#818cf8` ·
`OpenMart` `#fb7185` · `FullEnrich` `#e879f9` · `Scrape` `#fb923c` · `Claude` `#c084fc` ·
`Zyte` `#fbbf24` · `CSV` `#22d3ee`. Each badge renders as `color` text on a `color + "22"`
(13% alpha) background, ~10px, in a 9px-radius pill.

### Typography
- **Sans:** `Inter Tight`, fallback `Inter`, system-ui. Used for all UI text.
- **Mono:** `JetBrains Mono`, fallback ui-monospace/Menlo. Used for: data values, costs,
  counts, IDs, phone numbers, API keys, timestamps, stage indices.
- Global `letter-spacing: -0.1px` on body; headings tighten further (−0.4 to −0.9px).
- Common sizes: section titles 18px/600; card titles 13.5px/600; body 12.5–13px;
  micro-labels 10.5px/600 uppercase + 0.6px tracking + `textMute`; data 11–12px mono.
- **Min sizes:** field labels 11px, smallest mono 10px. Don't go below 10px.

### Spacing & shape
- Density is switchable (compact / regular / comfy). **Regular** defaults: row padding ~10px,
  card padding 16–18px, gaps 12–16px.
- Radii: cards 10px, sub-cards/inputs 6–8px, pills/chips 10–14px, badges 4px, avatars full.
- Borders: 1px `line`. No drop shadows except the primary button and modals.
- Primary button shadow: `0 1px 2px <accent>66, inset 0 1px 0 rgba(255,255,255,.12)`.
- Modal shadow: `0 24px 64px rgba(0,0,0,.5)`, backdrop `rgba(0,0,0,.65)` + 4px blur.

### Animations
| Name | Keyframes | Use |
|---|---|---|
| `nsBlink` | opacity 1 → .4 → 1, 1.4s infinite | live status dots |
| `nsSpin` | rotate 360°, .9s linear | enriching spinner |
| `nsPulse` | translateX −100% → 100%, 1.6s | mini-stage progress shimmer |
| `nsFadeIn` | opacity 0 + translateY 4px → settled, 180ms | screen transitions, modal |
| DAG dots | SVG `<animate>` cx + opacity, 1.6–2.0s staggered | dots flowing between active stages |

---

## Layout — App Shell
Full-viewport flex row, `overflow: hidden`:
1. **Sidebar** — fixed 220px, `bg`, right border `line`. Contains: logo + workspace
   switcher; nav items; "Saved searches" group; user chip pinned to bottom.
2. **Main column** — flex-1, min-width 0. Each screen = a Header bar + scrollable body.
   Re-mounts with `nsFadeIn` on route change (keyed by screen id).
3. **Tweaks panel** — dev-only overlay for switching accent + density; not part of the
   shipped product (it's the prototype's design-exploration affordance). Omit in production.

**Sidebar nav items** (icon · label · optional badge):
`Overview ◇` · `New run +` · `Live runs ◉ (badge 1)` · `CRM ☷ (badge 247)` ·
`Run history ↺` · `API usage ↯` · `Settings ⚙`. Active item: `hover` bg, `text` color,
accent-colored icon. Labels must `white-space: nowrap` + ellipsis; icon and badge
`flex-shrink: 0`.

**Header bar** — bottom border `line`, ~14px/24px padding, space-between. Left: optional
breadcrumb (11.5px `textMute`) + title (18px/600) + optional subtitle slot (status pills).
Right: action buttons.

### Routing & persistence
Five primary routes plus history/usage/settings. The prototype stores
`{screen, params}` in `localStorage['ns-route']` and restores on load — replace with the
app's real router. `goto(screen, params)` is the navigation primitive; `params` carries
e.g. `{leadId}` for detail, `{tab}` for settings sub-section.

---

## Screens / Views

### 1. Overview (`screen-home.jsx`)
- **Purpose:** at-a-glance landing — KPIs, the active run, recent activity.
- **Layout:** KPI strip (4-col grid) on top; below, a 1.4fr / 1fr grid of the Active-run
  card and the Activity card. 24px page padding, 20px gaps.
- **KPI stat card:** label (11.5px `textMute`); value (24px/600, −0.6px tracking); delta
  (11.5px, green if up / red if down); a 14-bar mini sparkline beneath using
  `accent/green/red` at 40% alpha.
- **Active-run card:** "ACTIVE RUN" micro-label; run title + live status pill; Pause button;
  the **MiniStages** strip (7 segment bars with labels + counts, active one shimmers); a
  4-stat row (Sourced / Enriched / Tier 1 / Elapsed); footer with next-scheduled + "View run →".
- **Activity card:** header "Recent activity" + "See all →"; list of FeedCards (see below).

### 2. New run (`screen-new.jsx`)
- **Purpose:** configure + launch a run. Two entry points unified into one downstream UI.
- **Layout:** 1.4fr / 1fr grid. Left: a segmented tab control (Search / CSV upload /
  Scheduled) then the relevant form cards. Right: a sticky Run-preview panel.
- **Search tab:** Industries card (removable accent chips + inline add input, Enter to add);
  Region card (State / Anchor city / Radius selects + city chips with 📍); Filters card
  (2×2 grid: min reviews, min rating, max leads/run, owner-age signal — each a mono value
  with a range hint).
- **CSV tab:** dashed drop zone (accent-tinted) + "Recent uploads" list with "Replay →".
- **Scheduled tab:** cadence segmented control + next-fire / notify fields.
- **Run preview panel:** "~180 leads · ~$3.20" headline, query/time/QPS sub-line, the full
  enrichment-waterfall list (numbered, each with per-call cost), and a callout reminding that
  owner-contact is prioritized and **rep-owned fields are never overwritten**.
- **Behavior:** "Start run" calls `startRun()` then `goto('live')`.

### 3. Live run (`screen-live.jsx`, `dag.jsx`)
- **Purpose:** watch a run stream. The pipeline graph is the spine.
- **Layout:** Header (run id + live/paused status pill + Pause/Resume + Stop). Below it a
  full-width **PipelineDag**. Then a 1fr / 1.5fr grid: Activity feed (left) | streaming Leads
  table (right).
- **PipelineDag:** horizontal flow of 7 stage nodes (Source → Normalize → Tier → Enrich →
  Recover → Verify → Export). Done stages = green ring + greenSoft fill; active = accent ring +
  accentSoft fill + a pulsing halo ring; future = `line` ring + `sub` fill. Edges are solid
  green up to active, dashed `line` after. **3 accent dots animate along the edge leaving the
  active node** (staggered cx + opacity). Each node shows index, label above, count below, and
  (full size) the sub-label. `onStageClick` is supported (e.g. Config node → settings).
- **Leads table (streaming):** columns ` · Company · City·Industry · Tier · Fill · Owner · Cost`.
  Row 0 shows the spinner; others a green dot. Clicking a row → lead detail. Fill ratio colored
  green/amber by completeness. Tier badge subtle. Auto-scrolls as rows arrive.
- **Behavior:** `runState = {processed, paused}`. Prototype ticks `processed` up on a timer;
  replace with WebSocket events. Pause/Resume toggles `paused` and the status pill switches to
  amber.

### 4. CRM (`screen-crm.jsx`)
- **Purpose:** the working table reps live in (mirrors the 27-col Notion DB).
- **Layout:** Header (Leads, count subtitle, Sync Notion / Export / Add lead). Filter bar:
  segmented status filter (All / Hot / Qualified / Contacted / Nurture / New / DQ, each with a
  count) + live search input + Group control. Then the table.
- **Table columns:** `★ · Company · Industry·City · Tier · Owner · Phone · Email · Rev ·
  Status · Next action · Rep`. Hot rows get a faint highlight bg + filled star. Hover = `hover`
  bg. Click → detail. Status = CrmPill; Rep = accent avatar (or muted "—" when unassigned).
- **Behavior:** filter + search both narrow rows live; empty state message when none match.
- **CRITICAL distinction:** Status, Disposition, Last contacted, Next action, Assigned-to are
  **rep-owned** — the pipeline must never overwrite them. Firmographic/contact columns are
  **system-owned**. Keep this boundary in the data model and in any sync logic.

### 5. Lead detail (`screen-detail.jsx`)
- **Purpose:** full record with provenance; owner vs company contact kept separate.
- **Layout:** Header (breadcrumb back to CRM, company name, Tier + Status pills, Email / Log
  call / Open-in-Notion actions). Body is a 1.4fr / 1fr grid: main column (facts + cards) |
  rep-owned aside.
- **Main column:** 4 MiniFacts (Employees / Revenue / Established / Rating); **Owner contact**
  card (Name, Title, Email, Phone, LinkedIn — each value carries its source badge);
  **Company contact** card (Website, Phone, Email, Address); **Tier reasoning** card showing
  `Initial Tn → Final Tn` and, when they differ, a highlighted **re-tier event** explanation.
- **Aside (rep-owned):** labeled "Rep-owned · system never overwrites"; Status (as pill),
  Disposition, Assigned-to, Last contacted, Next action; then a **Call log** timeline
  (date · author · kind · note) seeded with a Background brief, calls, and the export event.
- **Two distinctions to preserve:** (a) owner contact ≠ company contact, never merged;
  (b) **every enriched field shows a source badge** — the value alone is never enough.

### 6. Run history (`screen-history.jsx`)
- **Purpose:** past runs, per-run drill-down, downloadable artifacts.
- **Layout:** Header + filter chips (All / Running / Complete / Failed / Paused) + 7-day
  summary chips (inserted, total cost, avg/run). Body is a 1.1fr / 1fr grid: run list (left) |
  selected-run detail (right).
- **Run row:** status dot (green/red/amber, pulsing if running) · `#id` + label · started-at +
  duration + status · right-aligned inserted/total + cost. Open row = accent left-border + hover bg.
- **Run detail:** status pill + title + timing; an 8-cell stats grid (Inserted, Total, Geo skip,
  Dupes, Tier 1/2/3, Cost); error banner (red) or note banner (amber) when relevant; a
  **Providers used** block (per-provider calls / hits / hit% / cost for *that run*, color-keyed,
  with an "API usage →" shortcut); a config snapshot (industries, cities, radius, filters); and
  action buttons (View live / Open leads, Tier-1 CSV, Logs, Re-run).

### 7. API usage (`screen-usage.jsx`)
- **Purpose:** spend + performance dashboard across all providers.
- **Layout:** Header + time-range segmented control (24h / 7d / 30d / 90d). Body: 4 KPI cards
  (Calls, Cost, Avg hit rate, Cost/qualified); a **stacked-area daily-spend chart** (SVG,
  per-provider bands at 70% opacity, gridlines, $ y-axis, date x-axis, full legend); a
  **Provider performance** table (color dot · provider · calls · hit% · latency · cost · 14-day
  sparkline · $/hit — hit% and latency colored by health); and a **Field fill performance**
  grid (per DB field: a fill-rate bar + "best provider (x%)" attribution).

### 8. Settings (`screen-config.jsx`, `add-provider.jsx`, `field-waterfall.jsx`)
- **Purpose:** all configuration. Left sub-nav grouped Pipeline / Integrations / Workspace.
- **Sub-sections:**
  - **Defaults** — run filters, schedule cadence, tiering thresholds + toggles (re-tier,
    owner-age signal, skip franchisees).
  - **Industries · Cities** — chip lists with inline add/remove.
  - **Enrichment providers** — see below. The headline feature.
  - **Notion CRM** — connection card + the full **27-field column map** showing system-owned
    (accent pills) vs rep-owned (amber pills) at a glance + page-seeding toggles (Background
    brief / Call log / Next-steps checklist).
  - **Webhooks · Slack** — event toggles + channel/mention fields.
  - **Billing · USDC** — balance / spend / runway stats, Base wallet address, auto-top-up,
    transaction history. (Runs are paid in USDC on Base; low balance auto-pauses a run.)
  - **Team · access** — member list with roles (Owner / Rep / Viewer).
- Accepts `params.tab` to deep-link a sub-section (e.g. from the usage page "Manage providers →").

---

## Feature: Add Enrichment Provider (`add-provider.jsx`)
A 4-step wizard modal (720px, centered, backdrop blur). Stepper shows Choose → Auth → Map →
Configure.

1. **Choose template** — 2-col grid of provider cards (Clearbit, ZoomInfo, BetterContact,
   Crunchbase, Datagma, or **Custom HTTP**). Each shows logo monogram, name, kind, the fields
   it fills (mono chips), and cost. Selecting one highlights it accent.
2. **Authenticate** — Provider name (custom only), Endpoint/Base URL, API key (password),
   read-only auth-method line, and an encryption-at-rest reassurance callout. Keys are
   encrypted with the workspace KMS key and never appear in logs or run snapshots.
3. **Test & map** — left: a sample request + a "Send test request" button that (faked here)
   returns 200 + a realistic JSON body per provider; right: **map response paths → DB fields**,
   grouped by Owner contact / Company contact / Firmographic / Reputation. On a passing test,
   catalog providers auto-suggest mappings (focus a field to accept the suggestion).
4. **Configure** — summary tiles; waterfall **position** (where in the chain it runs); **max
   cost per hit**; and an **invocation trigger** radio: *any mapped field empty* / *all empty* /
   *Tier 1+2 only* / *always (low-priority backfill)*. "Install provider" persists.

When wiring for real: the DB field catalog (`DB_FIELDS`) and provider catalog
(`PROVIDER_CATALOG`) live at the top of `add-provider.jsx` — move these server-side. Field
mapping should produce a stored transform (response JSONPath → column) the backend applies.

---

## Feature: Enrichment Waterfall Visualization (`field-waterfall.jsx`)
Reached via Settings → Enrichment providers → "Field waterfall · fill rates" sub-tab. Answers
"for each field, which provider actually fills it, and how often?" — the key to pruning
low-yield/high-cost steps.

- Grouped by Owner contact / Company contact / Firmographic.
- **Each field row:** field name (mono) · a single **stacked horizontal bar** where each
  segment = a provider's share of fills (segment width ∝ % of leads that provider filled this
  field), colored by the provider palette, followed by a **dashed "fail" tail** for leads no
  provider could fill · overall fill% (colored by health) · total calls.
- Beneath the bar, the **ordered chain** is spelled out: `1 ● OpenMart → 2 ● Apollo →
  3 ● Hunter → … ↳ fail`. Hovering a segment dims the others.
- This is the conceptual model the whole waterfall runs on: providers are tried **in order**,
  each only fills still-empty fields; a failure cascades to the next provider; Claude is the
  final failsafe for non-contact fields. The visualization makes that cascade legible.

---

## State Management
- **Routing:** `{screen, params}`; `goto(screen, params)`. Use the app's router.
- **Run state:** `{processed, paused}` driven by the live WebSocket (`/ws/runs/{run_id}`).
  Events drive the DAG, the feed, and the leads table simultaneously. Leads seed from
  `GET /api/runs/{id}/leads` on run change, then merge live events by sequence id.
- **CRM filters/search:** local UI state over the leads collection.
- **Theme (prototype only):** `{accent, density}` via the Tweaks panel — drop in production,
  or expose accent as a user preference if desired.
- **Status polling:** the original polls `/api/status`, `/api/runs`, `/api/config` on mount and
  refreshes on run end.

## Interactions & Behavior to preserve
- Watch a run live AND read post-hoc detail from the same surfaces (live events + DB seed merge).
- Pipeline graph is the spine — a glance tells you where the system is.
- Source attribution visible at the field level — never just a value.
- Owner vs company contact always visually separate.
- Pause/Resume is one click and always visible while a run is active.
- CSV upload and search runs enter the same way and produce the same downstream UI.
- Funds alerts (insufficient USDC / provider credits) auto-pause the run and surface a
  two-choice modal (Continue anyway / Dismiss), dismissed-once-per-run. *(Not yet built in this
  prototype — noted for completeness; implement to match the dark-modal pattern used by
  Add-provider.)*

## Assets
No image assets. The logo is a CSS gradient square ("N", violet→pink). All icons are
placeholder text glyphs — **replace with Lucide** (mapping noted under Fidelity). Fonts:
Inter Tight + JetBrains Mono (Google Fonts).

## Files (in `source/`)
- `Ne'Source · Prototype.html` — entry point; script load order, routing, theme wiring.
- `data.js` — all mock data (leads, feed events, pipeline stages, provider-badge palette).
- `prototype/tokens.js` — design tokens: full palette, accent variants, density scales.
- `prototype/shell.jsx` — Sidebar, Header, Btn, Card, MicroLabel, TierBadge, CrmPill,
  LiveDot, FeedCard, MiniFact, Spin, ProviderBadge.
- `prototype/dag.jsx` — PipelineDag + MiniStages.
- `prototype/screen-home.jsx` · `screen-new.jsx` · `screen-live.jsx` · `screen-crm.jsx` ·
  `screen-detail.jsx` · `screen-history.jsx` · `screen-usage.jsx` · `screen-config.jsx`.
- `prototype/add-provider.jsx` — the add-provider wizard + provider/field catalogs.
- `prototype/field-waterfall.jsx` — per-field waterfall viz + its mock fill-rate data.

### How to run the reference
Open `Ne'Source · Prototype.html` in a browser (it loads React + Babel from CDN). Navigate via
the sidebar. Note: the in-browser Babel transform and `window.X` global registration are
prototype conveniences — do not carry them into production; use real modules/imports and the
app's bundler.
