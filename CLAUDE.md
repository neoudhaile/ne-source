# Ne'Source — Agent Notes

Last updated: 2026-05-21

This file is the source of truth for an agent picking up the project. It is
self-contained — you do not need any other doc to get oriented.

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

**Enrichment accuracy — fixing wrong-company provider matches.** The enrichment
waterfall has no company-identity check when it accepts provider results, so a
provider can return a larger or similarly-named company and the pipeline writes
*that* company's owner, contacts, and firmographics onto the lead. See
"Known Issues" below. An approved fix plan exists at
`~/.claude/plans/zazzy-painting-prism.md` — "Wrong-Company Enrichment Fix +
Self-Iteration Testing Loop".

Recently completed: the **Notion CRM export redesign** (see "Notion CRM Export").

## Current Build Status

- FastAPI backend (`api/`) and React local UI (`ui/`) are built.
- CSV upload works: deterministic/Claude-assisted column mapping, batch insert,
  WebSocket-streamed run.
- Search works through the provider abstraction in `pipeline/scraper.py`.
- CSV and search runs both route through `enrich_lead()`.
- Tiering runs before enrichment (drops `hard_remove`s) and again after.
- Enrichment uses the Orthogonal Run API first, x402 fallback second.
- Notion CRM export is the terminal workflow — live, against a 27-column
  CRM-shaped database.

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
- `scripts/create_notion_database.py` creates the database. `NOTION_API_KEY` and
  `NOTION_DATABASE_ID` are read from `.env`.
- Export is idempotent-safe: if either env var is missing it emits `export_skip`
  and returns cleanly. Postgres-level dedupe means only newly-inserted leads
  reach the exporter.
- Design spec (local, gitignored): `docs/superpowers/specs/2026-05-15-notion-crm-schema-design.md`.

## Known Issues

- **Wrong-company enrichment.** No company-identity gate exists at the points
  where provider results are accepted (`_step_apollo`, `_step_openmart_company`,
  `_step_sixtyfour`, `_step_hunter`, `_merge`). A provider that doesn't have the
  real SMB returns its closest match — usually a larger, similarly-named
  company — and the pipeline accepts it. Observed: "Orange County Winwater
  Works" enriched as "Winsupply"; "Catalina Material Handling" as "Delta
  Materials Handling"; "The Vellano Companies" as "City of Chino Hills". Fix
  plan: `~/.claude/plans/zazzy-painting-prism.md`.
- The repo `.gitignore` excludes most `docs/*.md`, so a fresh clone gets only
  `CLAUDE.md`, `README.md`, `ui/README.md`. Whether to track more docs is an
  open decision.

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
  run.py                  main orchestrator for search and CSV runs
  enrichment.py           owner/company enrichment waterfall
  orthogonal.py           shared Orthogonal Run API client
  google_search.py        verified domain recovery
  google_places.py        Google Places matching
  firecrawl_client.py     direct/Zyte website scrape helpers
  csv_import.py           CSV mapping/parsing/batch insert
  notion.py               Notion CRM export
  db.py                   Postgres helpers
  scraper.py              search provider abstraction
  tiering.py              tier classification
  config.py               config + .env-sourced settings

api/
  main.py                 FastAPI routes and WebSocket endpoints
  pipeline_runner.py      async bridge, pause/resume
  db_queries.py           run/lead queries

ui/src/
  App.tsx, api.ts
  components/LeadsTable.tsx, LiveFeed.tsx, PipelineGraph.tsx

scripts/
  owner_contact_benchmark.py    no-DB enrichment benchmark
  create_notion_database.py     one-time Notion CRM database setup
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
