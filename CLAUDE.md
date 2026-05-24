# Ne'Source — Agent Notes

Last updated: 2026-05-24

This file is the source of truth for an agent picking up the project. It is
self-contained — you do not need any other doc to get oriented.

## Production

Live at **<https://source.neoud.net>** — per-user login (no anonymous access).
Deployed on a single DigitalOcean droplet (also hosts a Maybe Finance install
under `money.neoud.net`; they share Caddy but nothing else). Push to `main`
auto-deploys in ~45 s via GitHub Actions (workflow at `.github/workflows/deploy.yml`).
Canonical deployment runbook + executed-phase tracker:
[`docs/architecture/DEPLOYMENT_PLAN.md`](docs/architecture/DEPLOYMENT_PLAN.md).

## Project Goal

Ne'Source is an SMB sourcing pipeline for acquisition targeting, built for
Broeren Haile Holdings. The flow:

1. Search for companies by industry/region, or upload a CSV.
2. Geo-filter to Southern California (state → city → distance).
3. Tier each company for acquisition fit with Claude; `hard_remove`s are deleted
   before any paid API call.
4. Enrich each company with a real owner / senior decision-maker name,
   owner-level email and phone, and company evidence.
5. Re-tier with the enriched data.
6. Export call-ready records to a Notion CRM database.

Preserve per-field source attribution and keep company-level contact distinct
from owner-level contact throughout.

## Current Active Work

The deployment plan (Phases 1–11) is complete and live. Wrong-company
enrichment is fixed (company-identity guard merged in `f2e9500`, integrated
through Phase 9). **Next product chapter:** an in-app leads dashboard
(editable table view on `smb_leads` with status/disposition workflow columns)
that will gradually replace Notion as the rep-facing CRM. The multi-tenant
DB plumbing + per-user data isolation built in Phase 9 are the foundation.

Recently completed (this is the current state, not history): per-user auth,
multi-tenant isolation, concurrent pipeline runs, push-to-deploy CI, daily
Postgres backups. See "Current Build Status" below.

## Current Build Status

- FastAPI backend (`api/`) + React SPA (`ui/dist`) — **live at https://source.neoud.net**, single uvicorn worker bound to a Unix socket, reverse-proxied by the existing Caddy.
- **Per-user auth** (`api/auth.py`) — bcrypt password hashing, DB-backed HTTP-only session cookies (`users` + `sessions` tables, migration `0001_users.sql`).
- **Multi-tenant data isolation** — every `smb_leads` / `pipeline_runs` row carries `user_id` (migration `0002_tenancy.sql`); all API reads filter by `current_user.id`; WebSocket subscribers must own the run.
- **Per-user search config** (`user_pipeline_config` table; `pipeline/user_config.py`) — industries / cities / min_reviews / etc. live in the DB, edited via the Settings panel. The pre-Phase-9 runtime rewrite of `pipeline/config.py` by `PUT /api/config` is retired.
- **Per-user Notion creds** — stored ONLY in the browser's `localStorage` keyed by `user_id` (`nesource.notion.apiKey:<id>`); travel only in the run-trigger request body; pipeline holds in memory for one run, then drops. No server-side secret column.
- **Concurrent pipeline runs** — `api/pipeline_runner.py` uses `active_runs: dict[int, dict]` keyed by `run_id`; cap default 3 via `NESOURCE_MAX_CONCURRENT_RUNS`; 4th attempt returns HTTP 429.
- CSV upload works: deterministic/Claude-assisted column mapping, batch insert (tagged with `user_id`), WebSocket-streamed run.
- Search via `pipeline/scraper.py` (Openmart through Orthogonal first, x402 fallback).
- Tiering runs pre- and post-enrichment (`pipeline/tiering.py`).
- Company-identity guard live in the enrichment waterfall — providers can no longer write a larger / similarly-named company's data onto the lead.
- Notion CRM export still works as terminal workflow, now per-user (opt-in via Settings panel).
- **CI/CD** (`.github/workflows/deploy.yml`) — push to `main` triggers build UI → SSH rsync → `pip install` → `scripts/migrate.sh` → `sudo systemctl restart nesource-api`. Pre-deploy guard via `/api/health` aborts if a run is in flight.
- **Daily Postgres backups** — `pg_dump` cron at 03:00 (nesource user), 14-day retention; restore rehearsed.

## Current Enrichment Waterfall

```text
source
  -> normalize + insert
  -> tier
  -> google_places + google_maps
  -> domain_recovery
  -> website scrape with linked leadership-page discovery
  -> openmart_company | apollo | hunter
  -> sixtyfour phone / senior decision-maker fallback
  -> fullenrich if configured
  -> company fallback for owner_email only
  -> claude failsafe for non-contact fields only
  -> re-tier
  -> Notion export
```

Each step only fills empty fields; per-field source attribution is recorded in
`enrichment_meta` (JSONB).

## Notion CRM Export

`pipeline/notion.py` exports each enriched lead as a row in a Notion database —
built as a working CRM surface for a sales team, not a flat data dump.

- The database has **27 columns** in two classes:
  - **System-owned** (the exporter writes these every run): Company, Summary,
    Industry, Tier, Employees, Revenue Estimate, Location, Owner (name + title
    parsed from `key_staff`), Owner Phone/Email, Company Phone/Email, Website,
    Owner LinkedIn, Google Maps, Year Established, Services, Source, Owner
    Sources, Notes, Exported At.
  - **Rep-owned** (the exporter NEVER writes these — they exist for the sales
    team): Status, Disposition, Last Contacted, Next Action, Next Action Date,
    Assigned To.
- The exporter also seeds each lead's Notion page body with `## Background`
  (a deterministic brief), `## Call log`, and `## Next steps`.
- `scripts/create_notion_database.py` creates the database. **Post-Phase-9:**
  `NOTION_API_KEY` and `NOTION_DATABASE_ID` no longer live in the server
  `.env`. Instead, each end-user enters their own pair in the Settings panel,
  which writes to their browser's `localStorage` (`nesource.notion.apiKey:<user_id>`,
  `nesource.notion.databaseId:<user_id>`). The UI ships them in the
  `POST /api/runs` body for that single run; `pipeline/notion.py` accepts
  them as explicit `(api_key, database_id)` args. **The server never persists
  them** — no DB column, no log line.
- Export is idempotent-safe: if either cred is missing for a given run, the
  export step emits `export_skip` and returns cleanly. Postgres-level dedupe
  means only newly-inserted leads reach the exporter.
- The Notion CRM is treated as **transitional**. The planned successor is an
  in-app leads dashboard with editable workflow columns directly on `smb_leads`.
- Design spec (local, gitignored): `docs/superpowers/specs/2026-05-15-notion-crm-schema-design.md`.

## Known Issues / Soft Gaps

- **User onboarding still requires SSH.** Creating, password-resetting, or
  disabling a user is `ssh root@<vps> ... scripts/seed_admin.py`. Fine for the
  current 2-user team; an admin endpoint + password-reset flow are needed before
  the URL is shared with external clients.
- **GitHub Actions deprecation warning** — `actions/checkout@v4` and
  `actions/setup-node@v4` will switch to Node.js 24 mid-2026. Just a warning,
  not a build failure. Bump versions whenever the workflow is next touched.
- The repo `.gitignore` excludes most `docs/*.md`. The few intentional exceptions
  are listed in `.gitignore` itself (`README.md`, `CLAUDE.md`,
  `docs/COMPANY_IDENTITY_TESTING.md`, `docs/architecture/DEPLOYMENT_PLAN.md`).
  A fresh clone gets only those four markdown files.

## Guardrails

- Do not let Claude invent or infer owner contact data.
- Never promote `company_phone` into `owner_phone`.
- Treat `company_fallback` owner_email as non-truthful for owner-contact metrics.
- Do not replace a website-grounded owner/senior-executive name with an
  unrelated provider directory match.
- Enriched org/contact data must belong to the input company; the
  company-identity guard enforces this. See `docs/COMPANY_IDENTITY_TESTING.md`.
- No company-specific logic, lookup tables, or hardcoded fixes — build general
  behavior. Real company names belong only in test fixtures.
- Work with existing dirty changes; do not reset or revert unrelated user work.
- Use `scripts/owner_contact_benchmark.py --mode memory` for repeated benchmark
  runs unless DB behavior is explicitly under test. External-provider benchmarks
  cost money — get explicit approval before sending a new CSV or a larger slice.

## Important Files

```text
pipeline/
  run.py                  main orchestrator; takes user_id + optional notion creds
  enrichment.py           owner/company enrichment waterfall + identity guard
  orthogonal.py           shared Orthogonal Run API client
  google_search.py        verified domain recovery
  google_places.py        Google Places matching
  firecrawl_client.py     direct/Zyte website scrape helpers
  csv_import.py           CSV mapping/parsing/batch insert; takes user_id
  notion.py               Notion export; accepts (api_key, database_id) explicitly
  user_config.py          per-user search config (industries/cities/etc.) in DB
  db.py                   Postgres helpers; user_id-aware reads + inserts
  scraper.py              search provider abstraction
  tiering.py              tier classification
  config.py               static defaults + .env loading (no longer runtime-rewritten)

api/
  main.py                 FastAPI routes + WebSocket; per-user filtering on every read
  pipeline_runner.py      active_runs dict (Phase 10 per-run state); start/pause/resume
  db_queries.py           run/lead queries; create_run takes user_id
  auth.py                 bcrypt, DB-backed sessions, get_current_user dependency
  models.py               Pydantic response models (incl. ActiveRunInfo)

ui/src/
  main.tsx                wraps App in AuthProvider + AuthGate
  App.tsx                 main dashboard; tracks currentRunId per browser tab
  AuthGate.tsx            renders LoginPage if no user; otherwise children
  LoginPage.tsx           email + password form
  api.ts                  fetch wrappers; all use credentials:'include'
  hooks/useAuth.tsx       AuthProvider, useAuth(), login/logout
  hooks/usePipelineSocket.ts
  components/             ConfigPanel, LeadsTable, LiveFeed, PipelineGraph, ...

migrations/                 numbered SQL applied in order by scripts/migrate.sh
  0000_baseline_schema.sql  pre-Phase-9 schema (snapshotted from prod)
  0001_users.sql            users + sessions tables (Phase 8)
  0002_tenancy.sql          user_id columns + user_pipeline_config + backfill (Phase 9)

scripts/
  migrate.sh                idempotent migration runner; invoked by CI on every deploy
  seed_admin.py             create/update an admin user (INSERT ON CONFLICT UPDATE)
  owner_contact_benchmark.py    no-DB enrichment benchmark
  create_notion_database.py     one-time Notion CRM database setup (end-user-runnable)

.github/workflows/
  deploy.yml                push to main → build UI → SSH rsync → migrate → restart

docs/architecture/
  DEPLOYMENT_PLAN.md        canonical deployment runbook (current state: ✅ deployed)
  DEPLOYMENT_PLAN.tasks.json executed-phase tracker
```

## Local Commands

Backend:

```bash
venv/bin/uvicorn api.main:app --port 8000
```

Frontend:

```bash
cd ui && npm run dev
```

Focused tests:

```bash
venv/bin/python -m pytest tests/test_csv_import_guards.py tests/test_enrichment_stages.py \
  tests/test_hunter_extraction.py tests/test_apollo_extraction.py \
  tests/test_orthogonal.py tests/test_notion.py -q
```

Full `pytest` may need DB/network access; sandboxed runs often fail on the
remote-Postgres tests.

## Additional Context (local only — not in a fresh clone)

The repo gitignores most `docs/*.md`. If present locally, these hold deeper
context: `docs/HANDOFF.md` (session handoff), `docs/ACTIVE.md` (doc index),
`docs/TESTING.md` (benchmark procedure), `docs/features/`, `docs/api-reference/`.
Treat anything under `docs/archive/` as historical, not current behavior. If a
local doc disagrees with this file, this file wins.
