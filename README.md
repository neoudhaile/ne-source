# Ne'Source

> A full-stack sales platform for finding, qualifying, and closing B2B leads. Search by industry + region, score for fit with an LLM, enrich with real owner contact data through a 9-provider waterfall, and work the pipeline from a live web app — all while watching it happen in real time.

[![Deploy](https://github.com/neoudhaile/ne-source/actions/workflows/deploy.yml/badge.svg)](https://github.com/neoudhaile/ne-source/actions/workflows/deploy.yml)

**Live:** <https://source.neoud.net> · Push to `main` → GitHub Actions deploys in ~45s.

## Try it (demo account, no real API spend)

| | |
|---|---|
| URL | https://source.neoud.net |
| Email | `demo@nesource.app` |
| Password | `demoaccess` |

The demo account is flagged `is_demo` in the DB. Triggering "New run" swaps the real pipeline for a mock that emits the same WebSocket event vocabulary against a fabricated SoCal SMB pool. The pipeline graph animates through every stage, the activity feed streams events, the leads table fills in — and no external API call ever fires. Pre-seeded with 40 leads + 10 past runs so the CRM and Run history are populated on first login.

<!-- Drop a screenshot or 30s screen-recording here:
![Live run](docs/screenshots/live-run.gif)
-->

## What it does

Built around a single insight: **a sales team's hardest problem isn't outreach, it's finding the right person to reach out to.** Ne'Source automates that work end-to-end.

```
search businesses by industry + region (Google Places)
  → normalize + insert
  → tier-1/2/3 fit scoring with Claude (hard-removes dropped before any paid call)
  → 9-provider enrichment waterfall fills owner identity + contact + firmographics
  → re-tier with enriched data
  → export to a Notion CRM shaped for outreach
```

CSV upload follows the same path from step 2 onward, so reps can drop a list of prospects and get back a tiered, enriched CRM.

## Stack

**Backend** — Python 3.11 · FastAPI · PostgreSQL · asyncio · WebSocket streaming. bcrypt password auth, DB-backed sessions, multi-tenant data isolation (`user_id` on every row), concurrent pipeline runs.

**Frontend** — React 18 · TypeScript · Vite · Tailwind (layout only). Hand-rolled Linear-style design system: 8 screens (Overview · New run · Live run · CRM · Lead detail · Run history · API usage · Settings) wired to live REST + WebSocket. 267 Vitest + Testing Library tests.

**AI** — Anthropic Claude (Haiku 4.5) for tiering, CSV column mapping, and the failsafe step of the enrichment waterfall.

**Infra** — DigitalOcean droplet · Caddy reverse proxy · uvicorn over Unix socket · Postgres in Docker. Push-to-deploy via GitHub Actions (build UI → rsync → migrate → restart). Daily Postgres backups with restore rehearsed.

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│  Browser                                                          │
│  React app — sidebar nav, live pipeline DAG, streaming leads      │
└────────────────┬─────────────────────────────────────────────────┘
                 │ HTTPS via Caddy
┌────────────────┴─────────────────────────────────────────────────┐
│  FastAPI (uvicorn, Unix socket)                                   │
│  /api/* REST · /ws/runs/{id} WebSocket                            │
│  bcrypt + DB-backed sessions · per-row tenancy filter             │
└────────────────┬─────────────────────────────────────────────────┘
                 │ ThreadPoolExecutor (N concurrent runs)
┌────────────────┴─────────────────────────────────────────────────┐
│  Pipeline                                                         │
│   search → normalize → tier → enrich (waterfall) → retier → Notion│
│   or: demo_run.py — drop-in mock for `is_demo` users              │
└────────────────┬─────────────────────────────────────────────────┘
                 │ psycopg2
┌────────────────┴─────────────────────────────────────────────────┐
│  Postgres · smb_leads (41 cols, JSONB) · pipeline_runs · users    │
│  · sessions · user_pipeline_config                                │
└──────────────────────────────────────────────────────────────────┘
                 │
       External: Anthropic · Google Places · Orthogonal / x402
                 (Hunter, Apollo, Sixtyfour, FullEnrich) · Notion
```

## Architecture highlights

- **Multi-tenant from day one.** Every lead and run row carries `user_id`; every API endpoint filters by `current_user.id`; WebSocket subscribers must own the run they're attaching to.
- **Per-user Notion credentials live in the browser only.** API key + database ID sit in `localStorage` keyed by user id; they travel only in the run-trigger request body and are never persisted server-side or in logs.
- **Concurrent runs.** Up to N pipelines run in parallel inside one uvicorn worker via a `ThreadPoolExecutor` + per-run state dict. Each run owns its own pause event and WebSocket queue.
- **Pause/resume mid-run.** The pipeline polls a `wait_if_paused` closure at every checkpoint; pause flips a `threading.Event` and the pipeline blocks until the user resumes.
- **Insufficient-funds detection.** When a provider returns a credit error, the pipeline emits `insufficient_funds` and the UI auto-pauses + surfaces a dismissible modal so a single 402 doesn't burn budget on a doomed batch.
- **Live event reducers.** The frontend reduces a stream of typed events into (a) the current DAG stage, (b) the activity feed, and (c) a per-lead row map — all pure functions, all unit-tested independent of the WebSocket plumbing.
- **Demo mode.** A drop-in alternate pipeline emits the same event vocabulary against fabricated data so the product can be tour-demoed with zero API spend.

## Enrichment waterfall

Each step fills only still-empty fields. Source attribution recorded per-field in `enrichment_meta` (JSONB) so every value in the UI carries a provider badge.

```
1. Google Places + Maps URL         → website, phone, rating, place_id
2. Domain recovery                  → verified domain when source data lacks one
3. Website scrape (+ Zyte fallback) → owner names, services, evidence
4. OpenMart / Apollo / Hunter       → parallel owner contact + firmographics
5. Sixtyfour                        → owner phone, senior decision-maker fallback
6. FullEnrich                       → final paid fallback
7. Company fallback                 → company email → owner email (only if missing;
                                       company phone is NEVER promoted to owner phone)
8. Claude failsafe                  → infer remaining non-contact fields only
```

Paid providers route through the Orthogonal Run API first with x402 as fallback. A pre-flight balance check and mid-run 402 handling keep a doomed batch from burning credits.

## Local development

```bash
# Backend
python -m venv venv
venv/bin/pip install -r requirements.txt
cp .env.example .env       # then fill in DB creds + provider keys
scripts/migrate.sh
venv/bin/python -m uvicorn api.main:app --port 8000

# Frontend (separate terminal)
cd ui && npm install
npm run dev                # http://localhost:5173 — proxies /api + /ws to :8000

# Tests
cd ui && npm test                                  # 267 Vitest tests
venv/bin/python -m pytest pipeline/tests/ tests/   # pipeline + integration
```

Seed an admin: `venv/bin/python scripts/seed_admin.py --email you@example.com --password '<8+ chars>'`

Provision the demo user: `venv/bin/python scripts/seed_demo_user.py --reset --seed 42`

## Project layout

```
api/                       FastAPI — routes, auth, sessions, pipeline runner
pipeline/
  run.py                     real pipeline (calls external APIs)
  demo_run.py                mock pipeline for is_demo users (no API calls)
  enrichment.py              9-provider waterfall
  tiering.py                 Claude-based fit scoring
  notion.py                  CRM export
  scraper.py · google_places.py · orthogonal.py · firecrawl_client.py · fullenrich.py
ui/
  src/screens/               one file per top-level screen
  src/design/                design system: tokens, primitives, Sidebar, Header, DAG
  src/utils/                 event-stream reducers, format + source helpers
  src/test/                  Vitest + Testing Library
migrations/                  0000_baseline → 0003_user_is_demo
scripts/                     seed_admin · seed_demo_user · migrate · create_notion_database
docs/                        deployment plan, ops runbook, design spec
.github/workflows/deploy.yml CI: build UI → rsync → migrate → restart (~45s)
```

For internal docs, see [`CLAUDE.md`](./CLAUDE.md) and [`docs/architecture/DEPLOYMENT_PLAN.md`](docs/architecture/DEPLOYMENT_PLAN.md).
