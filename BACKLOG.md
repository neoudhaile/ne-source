# Ne'Source — Backlog

Future work, grouped by what unlocks the next thing. Items here are
deliberately *not* in flight. Each entry tries to answer four questions
in one paragraph: **what it is, why we deferred it, what triggers
actually doing it, rough complexity.**

Items move out of this file when you start them — into a plan / spec /
PR. This file is the index, not the spec.

---

## 1. Product — the next chapters

### Onboarding workflow

A guided first-time-use flow that takes a new user from "I just got an
account" to "my first pipeline run is in flight." Today's 2 internal users
set up Notion creds + search config + their first run by reading docs and
poking around. For an external client this needs to be a wizard: paste
your Notion API key → click "Create my CRM" (server-side relay calls the
Notion API once with that key, returns the new database ID, *never
persists the key* — same browser-localStorage contract as today) → set
your initial industries / cities → trigger a sample run with reasonable
defaults.

- **Why deferred:** today's users went through it manually; no urgency
  until non-BH humans need to onboard themselves.
- **Trigger:** first external client opens an account, OR ahead of any
  invite-list rollout.
- **Effort:** medium. A multi-step modal/wizard component on the frontend.
  One new backend endpoint (`POST /api/onboarding/notion-db`) that takes
  a Notion key + a db name, runs the `scripts/create_notion_database.py`
  logic in-process, returns `{database_id}` without persisting the key. A
  small "Setup checklist" widget on the dashboard for users mid-flow.
- **Pairs with:** admin user-management endpoint + password-reset flow
  (Section 2). Together they form the "external client opens an account
  and gets to first run" story.

### UI redesign

The current dashboard is dev-tool aesthetic — dark gray, ReactFlow graph,
terse copy. Functional but utilitarian; reads as an internal admin tool.
For a client-facing surface it needs brand identity, simpler primary
surfaces, a polished empty-state and onboarding screens, a cleaner
information hierarchy when there are many runs / many leads, and probably
mobile responsiveness.

- **Why deferred:** today's UI works for two internal power-users; visual
  polish unlocks no new capability.
- **Trigger:** the URL is about to be shared with clients, OR you want
  the product to feel like a product instead of a tool.
- **Effort:** medium-to-large depending on ambition. A refresh
  (typography, spacing, color, layout) is days. A full design-system swap
  with a component library is weeks. **Worth a design pass first** —
  either with a designer or its own brainstorming session — before
  writing code.
- **Pairs with:** in-app leads dashboard (below). Both touch the same
  screens; doing them together avoids double-work on the same components.

### Per-user tiering rules

Today the tiers (`tier_1`, `tier_2`, `tier_3`, `hard_remove`) and their
criteria are hardcoded in `pipeline/tiering.py` via a Claude prompt
written for BH's acquisition-fit framework. Each user should define their
own tier categories and the natural-language criteria for each, and
Claude should tier leads against *their* rules. Example: a recruiting
client might use `qualified` / `nurture` / `skip` based on hiring
signals; an investor client `lead` / `track` / `pass` based on growth.

Schema sketch: a `user_tiering_config` table (`user_id PK`, `tiers JSONB`
shaped as `[{"name": "must-call", "criteria": "high-fit SMBs in HVAC ..."},
{"name": "maybe", "criteria": "..."}, ...]`). The tiering call loads the
user's tiers + criteria and prompts Claude accordingly.
`smb_leads.tier` becomes the user-defined label (free text, not a fixed
set) — the column already exists, just stops being constrained.

- **Why deferred:** BH's hardcoded tiers are the founding case and have
  worked through every phase. Generalizing requires schema + downstream
  cleanup.
- **Trigger:** first client whose acquisition criteria differ
  meaningfully from BH's, OR you want to A/B test different tiering
  frameworks on the same lead set.
- **Effort:** significant. New migration + per-user tiering UI + tiering
  prompt refactor in `pipeline/tiering.py` + downstream cleanup of the
  hardcoded `tier_*` references (the `VALID_TIERS` set in
  `pipeline/notion.py`, the `tier IN ('tier_1', 'tier_2', 'tier_3')`
  filter in `get_tier1_leads_for_run`, the `select` constraints on the
  Notion DB schema for the user's Notion export). Multi-session project;
  brainstorm first.
- **Pairs with:** in-app leads dashboard — once tiers are user-defined,
  the dashboard's "show me tier 1" filter must work against that user's
  labels, not a hardcoded set.

### In-app leads dashboard (Notion replacement)

A read+write table view on `smb_leads` inside the deployed app, with the
workflow columns that today live in Notion: `status`, `disposition`,
`last_contacted`, `next_action`, `next_action_date`, `assigned_to`. Reps
edit inline; the pipeline still writes leads into `smb_leads` as before.
Once this ships, Notion export becomes optional / legacy for any user
who wants the dual-write, and can be removed later.

- **Why deferred:** the multi-tenant DB plumbing (Phase 9) is the
  foundation; we wanted that solid before building UI on top.
- **Trigger:** you're ready to move off Notion as the rep-facing CRM.
- **Effort:** substantial product project. New schema migration for the
  workflow columns, an inline-edit endpoint family (`PATCH /api/leads/{id}`),
  a real table component on the frontend, optimistic UI, probably a
  `lead_activity` audit table. **Worth its own brainstorming session.**
- **Design pointer:** the column set is already specced in
  `docs/superpowers/specs/2026-05-15-notion-crm-schema-design.md`
  (system-owned vs rep-owned split applies directly).

---

## 2. Soft gaps before opening the URL to external clients

These don't block today's 2-person internal usage. They each take an
hour or two and matter once a non-BH human needs an account.

### Admin user-management endpoint

A `POST /api/users` (admin-only) that creates a new user given an email
and either (a) a random initial password the admin shares, or (b) an
invitation token the recipient redeems to set their own password.
Today the only path is `ssh root@vps ... scripts/seed_admin.py` — fine
for two admins, not fine for a real onboarding flow.

- **Trigger:** first external client needs an account.
- **Effort:** ~1–2 hours. Endpoint + a small admin-only modal in the UI.

### Password-reset flow

User clicks "Forgot password?", enters their email, receives a
one-time link, sets a new password. Requires an outbound email path
(SES / Postmark / Resend — pick one). Today the only path is admin
re-running `seed_admin.py` to overwrite the hash.

- **Trigger:** same as above, or when one of you forgets your password.
- **Effort:** ~2–4 hours including email provider setup.

---

## 3. Operational / infra (tracker `deferred[]`)

These are listed in `docs/architecture/DEPLOYMENT_PLAN.tasks.json` →
`deferred`. They're things we explicitly chose not to build during the
deployment phase.

### APScheduler recurring runs

UI-configurable schedule that fires `POST /api/runs` on a cron
expression, persists across restarts, surfaces "next run at" in the
header. Stopgap today: a system `cron` line with `curl`.

- **Trigger:** "I want this to run nightly at 3 AM without me clicking."
- **Effort:** a few hours. Old DEPLOYMENT_PLAN.md Phase 5 (now retired)
  specced it; the design carries over.

### Staging environment

A second droplet (or namespace on the same droplet under a different
subdomain like `staging.source.neoud.net`) that mirrors prod for testing
risky changes.

- **Trigger:** you ship something that breaks prod once. Or you onboard
  enough clients that you can't afford to break prod even briefly.
- **Effort:** ~half a day. Mostly: pick a host strategy, parameterize
  the deploy workflow on environment.

### CI test gating

Run `pytest` in the CI workflow and block deploy on failure. Today's
deploy just builds the UI + ships; tests aren't blocking.

- **Trigger:** the test suite is actually green deterministically (some
  current tests need a live DB / live network). Until then, gating
  would cause spurious deploy failures.
- **Effort:** ~1 hour for the workflow change. The real work is making
  the affected tests hermetic.

### Per-user concurrency limits

Today's cap (`NESOURCE_MAX_CONCURRENT_RUNS=3`) is global across all
users. Per-user limits would prevent one user from saturating the pool
with three runs while others wait.

- **Trigger:** more than ~5 active users; cap contention becomes real.
- **Effort:** small. A count-per-user check in `start_run` /
  `start_csv_run` alongside the existing global check.

### Horizontal scaling (Tier 3)

Move runner state out of process memory (Redis or Postgres
LISTEN/NOTIFY) so multiple uvicorn workers / replicas can share it.
Adds an externalized job queue.

- **Trigger:** you can't fit the load on a single droplet, or the
  uptime requirement passes "best-effort." Dozens of concurrent users
  minimum to justify.
- **Effort:** large — real distributed-system project. New infra
  (Redis), refactor the runner from in-process dict to job-queue
  producer/consumer.

### Frontend asset CDN

Cloudflare in front of Caddy, or push `ui/dist/` to object storage.
Today FastAPI serves the bundle directly through Caddy.

- **Trigger:** geographically distributed users see latency, or asset
  serving becomes a measurable load. Internal-scale doesn't care.
- **Effort:** ~2 hours.

---

## 4. Multi-tenancy extensions (tracker `deferred[]`)

### Team tenancy

Users belong to a team; the team owns the leads/configs. Today's
tenancy is per-user. A team grain matters when multiple Broeren Haile
analysts want to collaborate on one shared lead pool.

- **Trigger:** you actually want shared lead pools (right now you and
  Rigel each have your own).
- **Effort:** real schema refactor — `teams` table, `user_team`
  membership table, swap `user_id` filters for `team_id` filters, UI
  for team management. Half a day to a day.

### Per-client API keys / billing layer

Today every user's runs draw on BH's shared Anthropic / Orthogonal /
Google budget. For external clients, either each brings their own
keys (stored encrypted per-user, the design we explicitly skipped in
Phase 9 because Notion-only didn't justify it) or you meter usage and
charge for it.

- **Trigger:** first paying external client.
- **Effort:** medium. Per-user encrypted credential storage (now we
  *would* need `pipeline/secrets.py` with Fernet) + plumbing into the
  provider clients. Billing meter is its own project.

---

## 5. Cosmetic / quality of life

### Bump `actions/checkout` and `actions/setup-node` to v5

GitHub flags a yellow deprecation warning every CI run: Node.js 20
will be removed from runners on 2026-09-16. Drop-in upgrade whenever
you next touch the workflow.

- **Effort:** 30 seconds. Two line changes in `.github/workflows/deploy.yml`.

### Surface `user_id` in `RunRecord` API responses

The `pipeline_runs.user_id` column is populated and queried correctly,
but the `RunRecord` Pydantic model in `api/models.py` doesn't list it,
so it's stripped from `/api/runs` JSON. Cosmetic; doesn't affect
isolation. Add the field if the UI ever wants to display it.

- **Effort:** 1 line in `api/models.py`.

### Clean up the deployment-plan worktree

`~/.config/superpowers/worktrees/bh-pipeline/docs-deployment-plan/`
is no longer load-bearing — main has everything it had. `git worktree
remove` it whenever, or keep for parallel future work (e.g., the
in-app dashboard project could fork from here).

- **Effort:** one command.

---

## How to use this file

When you decide to start an item:

1. Move it out of here into either a `docs/superpowers/plans/<date>-<topic>.md`
   plan (for execution-style work) or `docs/superpowers/specs/<date>-<topic>-design.md`
   (for design-first work).
2. Remove the entry from this backlog (or strike through with a date +
   pointer to the plan/spec).
3. Build it.

The point of the backlog is to keep things *out* of your head without
losing them, so each new session can start with a clean slate.
