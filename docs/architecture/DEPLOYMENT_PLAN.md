# Ne'Source — Production Deployment Plan

**Last updated:** 2026-05-24
**Branch this lives on:** `docs/deployment-plan` (merged into `main`)
**Status:** ✅ **DEPLOYED.** Phases 1–11 all complete and live at <https://source.neoud.net>. Push-to-deploy via GitHub Actions on every push to `main` (~45 s). This doc is preserved as the canonical runbook for re-creating the deployment from scratch or onboarding a new operator.
**Tracking:** [DEPLOYMENT_PLAN.tasks.json](./DEPLOYMENT_PLAN.tasks.json)

---

## TL;DR

Deploy the existing FastAPI + React + PostgreSQL pipeline to **one DigitalOcean droplet (shared)**, reachable at **`https://source.neoud.net`**, behind a real **per-user login**, with **per-user data tenancy**, **concurrent runs** (3 simultaneous, configurable), and **GitHub Actions push-to-deploy**. Twelve phases (0–11). Each phase is one executable chunk with a verifiable deliverable.

The droplet is the one already running your `bh-postgres` Docker container — **also home to a Maybe Finance install** whose **Caddy v2** container (`maybe-caddy-1`) owns ports 80/443. We integrate with that existing Caddy rather than installing nginx beside it. **FastAPI serves both the built React bundle (via `SPAStaticFiles`) and the API**, listening on a **Unix domain socket** that Caddy proxies to. No port exposure to the public internet; Caddy auto-manages the Let's Encrypt cert. Everything is same-origin (no CORS, cookie auth works automatically over WebSocket).

---

## Goal

Move Ne'Source from "runs on your laptop" to "runs on the cloud, reachable from anywhere":

- Public URL: `https://source.neoud.net` (TLS via Let's Encrypt).
- **Login wall** — app-level per-user accounts (HTTP-only session cookie). The app is never reachable without authentication, including during deployment bring-up (a temporary Caddy `basic_auth` gate covers the gap).
- **Multi-tenant**: each user sees only their own leads, runs, and configuration. Designed to extend to external clients later.
- **Per-user Notion export**: each user can configure their own Notion API key + database ID. Per-user secrets are **encrypted at rest** in the database.
- **Concurrent runs**: up to N pipelines (default 3) in parallel within the single uvicorn process.
- **CI/CD**: push to `main` → GitHub Actions builds and deploys.

The pipeline (Claude calls, paid provider calls, scrapes, Notion export) all run on the droplet. A user kicks off a run from any browser; the run executes server-side; closing the browser does not stop it.

---

## Confirmed design decisions

| Decision | Choice | Why |
|---|---|---|
| Architecture | Single (shared) VPS, one subdomain | All same-origin → no CORS, no cross-site cookies, near-zero frontend code change. Vercel would *add* a platform without removing the VPS. |
| Process supervision | systemd unit for uvicorn (single worker, listens on a Unix socket) | The pipeline runner keeps run state in process memory; multi-worker would break it. systemd gives auto-restart, boot-start, journald logs with no new tooling. |
| Web server / TLS | **Existing Caddy** (`maybe-caddy-1` container) — add a `source.neoud.net` block | The droplet already runs Caddy for `money.neoud.net`. Standing up nginx beside it would fight for ports 80/443. Caddy auto-handles ACME (no certbot), forwards WebSocket upgrades natively, and reloads gracefully. |
| Static frontend serving | **FastAPI `SPAStaticFiles` mount** at `/`, after all `/api` and `/ws` routes | One process serves everything → no second compose volume to mount the bundle into Caddy. Slightly less efficient than a dedicated static server, irrelevant for internal-scale. |
| App ↔ Caddy transport | **Unix domain socket** at `/run/nesource-api/api.sock`, mounted into the Caddy container | Avoids exposing uvicorn on any TCP port (the host has no firewall — `ufw` is inactive). Caddy `reverse_proxy unix//run/...` just works. |
| Database | Reuse existing `bh-postgres` Docker container on the droplet | Already provisioned with data. App moves *onto* the droplet → DB connection becomes local. |
| Auth | App-level per-user accounts, HTTP-only signed session cookies, bcrypt-hashed passwords | Same-origin makes cookies strictly better than localStorage JWTs: no XSS token theft, auto-sent on the WebSocket handshake. |
| Tenancy | **Per-user** (not per-team) | Each user has private leads, runs, configs. Simpler schema; sharing/teams can come later. |
| Concurrent runs | Yes — default 3, env-configurable (`NESOURCE_MAX_CONCURRENT_RUNS`) | Required for multi-tenant — Alice's run shouldn't block Bob's. |
| Secret storage | Fernet (AES-128-CBC + HMAC) for per-user API keys in DB; `NESOURCE_SECRET_KEY` in `.env` | Plaintext third-party keys in DB would be a real footgun. |
| Spend cap | **None** | Removed by design — clients pay for their own usage in the long run. Flagged as a future decision (per-client keys / billing layer). |
| Deploy mechanism | GitHub Actions CI/CD on push to `main` | Repo is already on GitHub. Build UI in CI, rsync to VPS, restart. |
| Recurring scheduler | Deferred | APScheduler is documented for a future phase; a system cron hitting `POST /api/runs` is a stopgap. |
| Notion | Per-user encrypted config; global `.env` values as fallback | Each user/client can export to their own database. |

---

## Architecture

```
Browser ──HTTPS / WSS──> source.neoud.net  (DigitalOcean droplet — shared with money.neoud.net)
                              │
                  Caddy :443  (existing maybe-caddy-1 container)
                       - Automatic Let's Encrypt cert
                       - WebSocket upgrade native
                       - Temporary basic_auth gate (Phase 6, removed in Phase 8)
                              │
                              └─ reverse_proxy  unix//run/nesource-api/api.sock
                                              │
                                  uvicorn (systemd: nesource-api, 1 worker, --uds)
                                  FastAPI app  (api.main:app)
                                     │   - /api/*  HTTP routes
                                     │   - /ws/*   WebSocket
                                     │   - "/"     SPAStaticFiles → /home/nesource/app/ui/dist
                                     │             (defined last, so /api and /ws win first;
                                     │              unknown paths fall back to index.html)
                                     │   - in-process async + ThreadPoolExecutor(max_workers=3)
                                     │   - per-run state in `active_runs` dict
                                     ▼
                                  PostgreSQL  (bh-postgres Docker container, 127.0.0.1:5432)
```

**Why everything is on one box.** The pipeline runner (`api/pipeline_runner.py`) keeps run state — the per-run pause state, the WebSocket event queues, and the rolling buffer of recent run logs — in **module-level dicts**. That state can't be shared across processes, so the API must run as a single uvicorn worker on a single box. Externalising it (Redis / Postgres LISTEN-NOTIFY / a job queue) is the path to horizontal scaling and is documented as the deferred "Tier 3" upgrade.

**Why same-origin matters.** The frontend's HTTP calls all use **relative paths** (`/api/...`). Under one subdomain, they resolve against `source.neoud.net` with zero code change. The session cookie is sent automatically — including on the WebSocket handshake — so the WebSocket doesn't need a token-in-query-param hack.

**Why a Unix socket.** Caddy lives in a Docker container on its own bridge network (`maybe_net`). It can't reach `127.0.0.1` on the host. The droplet has no host firewall (`ufw` is inactive), so binding uvicorn to `0.0.0.0:<port>` would expose `/api` to the public internet bypassing Caddy's auth gate — bad. A Unix socket mounted into the Caddy container avoids both problems: no exposed port, Caddy reaches it directly via `reverse_proxy unix//run/nesource-api/api.sock`.

**Concurrency model.** Within the single uvicorn process, `ThreadPoolExecutor(max_workers=N)` lets N pipelines run in parallel; async FastAPI handles many simultaneous HTTP/WS clients on the same worker. Per-run state is keyed by `run_id` in a dict (`active_runs`).

---

## Cross-cutting things to know before executing

1. **Single uvicorn worker, in-memory run state.** Restarting the API process drops the rolling log buffer and orphans any in-flight runs. **Deploy when no run is active.** The CI workflow has a pre-deploy guard that aborts if `/api/status` shows an active run.

2. **`PUT /api/config` rewrites `pipeline/config.py` on disk (today, pre-Phase 9).** This is a tracked source file being mutated at runtime. The CI deploy excludes it from rsync until Phase 9 retires that code path entirely (config moves to the DB per-user). After Phase 9 ships, the exclusion is no longer needed.

3. **The app is never publicly reachable without a login.** Phase 6 ships Caddy with a temporary `basic_auth` gate. Phase 8 builds real per-user auth and only then removes the temp gate. The order is non-negotiable.

4. **DB co-location.** The app currently runs on your laptop talking to the droplet's Postgres. After deploy, `DB_HOST=127.0.0.1` (or the Docker bridge, depending on networking — see Phase 3).

5. **Per-user secret encryption (Phase 9).** Per-user API keys (Notion key today; per-client provider keys later) are stored in DB columns as Fernet ciphertext. Losing `NESOURCE_SECRET_KEY` from `.env` means those keys become unrecoverable. **Back it up with the rest of `.env` secrets.**

6. **Anthropic rate limit.** 50 req/min on Haiku. 3 concurrent runs × 3 internal Claude concurrency = 9 simultaneous calls. Comfortably under the cap.

7. **Schema migrations.** There is no migration runner today. Phase 2 captures a baseline schema dump; Phase 11 introduces a tiny `scripts/migrate.sh` that tracks applied files in a `schema_migrations` table. Migrations are numbered SQL files in `migrations/` (e.g., `0000_baseline_schema.sql`, `0001_users.sql`).

---

## What this plan needs from you (consolidated)

Each row links to the phase that uses it. Gather these before starting Phase 1.

| Item | Phase | Notes |
|---|---|---|
| VPS public IP | 1, 2 | **Confirmed: `137.184.11.14`** (Ubuntu 24.04.3 LTS, SSH as `root` via `~/.ssh/id_ed25519`). Note: shared with `money.neoud.net` (Maybe Finance + Caddy). |
| `bh-postgres` container details | 2, 3 | **Confirmed:** container `bh-postgres`, user `bh_admin`, port 5432 mapped to host. App `.env` uses `DB_HOST=127.0.0.1` once co-located on the droplet. |
| All `.env` secret values | 3 | Source: `/Users/neoudhaile/Desktop/bh-pipeline/.env`. Copied to the droplet with `DB_HOST` rewritten to `127.0.0.1` and two added: `NESOURCE_SECRET_KEY` (Fernet, generated in Phase 3) + `NESOURCE_MAX_CONCURRENT_RUNS=3`. |
| Domain control for `neoud.net` | 1 | You confirmed you own it and can create records. |
| Temp gate credentials | 6 | `<TEMP_GATE_USER>` + `<TEMP_GATE_PASS>` for the **Caddy `basic_auth`** gate (bcrypt — produced via `docker exec maybe-caddy-1 caddy hash-password`). |
| GitHub repo admin | 7 | To add Actions secrets and the deploy key. Deferred until after the rest is live. |
| Deploy SSH keypair | 7 | Generated locally; public key copied to VPS; private key as a GitHub Actions secret. |
| First admin email + password | 8 | Seeded as the initial app user. |
| Decision: admin-only user creation vs self-register | 9 | Default: admin-only for v1. |

**No longer needed:** Let's Encrypt notice email (Caddy provisions the cert automatically with default ACME flow), nginx/certbot install (we integrate with the existing Caddy instead).

---

## What this plan deliberately does NOT cover (deferred)

Documented here so future you knows what's missing — not built in this deployment.

- **APScheduler recurring runs.** UI-configurable schedule that triggers `POST /api/runs` on a cron expression, persists across restarts, surfaces "next run at" in the header. Stopgap: a system `cron` line that hits `/api/runs` with a session cookie.
- **In-house CRM.** Successor to Notion as the export sink. Design TBD.
- **Team tenancy.** Users belong to a team; the team owns the leads. Current tenancy is per-user.
- **Per-client API keys / billing layer.** When clients are real strangers, BH-paid spend doesn't scale. Either each client brings their own Anthropic / Orthogonal / provider keys (encrypted per-user just like Notion), or BH charges them for usage.
- **Staging environment.** A second VPS or namespace for pre-prod testing.
- **CI test gating.** Run pytest in CI and block deploy on failure.
- **Per-user concurrency limits.** Current limit is global across all users; per-user is a later refinement.
- **Horizontal scaling (Tier 3).** Pull run state out of process memory (Redis / Postgres LISTEN-NOTIFY) so multiple uvicorn workers or replicas can share it. Required only past dozens of concurrent users.
- **Frontend asset CDN.** Cloudflare in front of Caddy, or push to an object-storage bucket. Internal-scale doesn't need it.

---

# Phases

Each phase has the same shape: **Goal · Prerequisites · Steps (exact commands / file contents) · Verify · Deliverable · Needs from you**. Track progress in `DEPLOYMENT_PLAN.tasks.json`.

Placeholder convention — values you fill in are in `<ANGLE_BRACKETS>`:
- `<VPS_IP>` — droplet public IPv4.
- `<VPS_ROOT>` — the user you SSH as initially (typically `root` for a fresh DO droplet).
- `<PG_USER>`, `<PG_PASSWORD>`, `<PG_DB>` — Postgres credentials inside `bh-postgres`.
- `<YOUR_EMAIL>` — for Let's Encrypt notices.
- `<TEMP_GATE_USER>`, `<TEMP_GATE_PASS>` — for the temporary Basic Auth gate.
- `<ADMIN_EMAIL>`, `<ADMIN_PASSWORD>` — first app user.

---

## Phase 0 — Prerequisites

**Goal.** Have every value, credential, and access right needed before touching anything.

**Prerequisites.** None.

### Steps

1. **VPS access** — confirm:
   - Public IP: `<VPS_IP>` (last known `137.184.11.14`).
   - SSH method: key-based, as `<VPS_ROOT>` (typically `root`).
   - OS: `ssh <VPS_ROOT>@<VPS_IP> 'lsb_release -a'` — record the Ubuntu version.

2. **Postgres** — confirm `bh-postgres` is running and you have its credentials:
   ```bash
   ssh <VPS_ROOT>@<VPS_IP> 'docker ps --filter name=bh-postgres'
   ```
   Record: container name, mapped host port (likely `5432:5432`), DB name `<PG_DB>`, superuser/app user `<PG_USER>` + password `<PG_PASSWORD>`.

3. **Gather all `.env` secret values** from your password manager:
   - `ANTHROPIC_API_KEY`
   - `GOOGLE_MAPS_API_KEY`
   - `ORTHOGONAL_API_KEY` (optional)
   - `ORTH_FIND_WEBSITE_API`, `ORTH_FIND_WEBSITE_PATH` (optional)
   - `PRIVATE_KEY` (optional, x402 fallback)
   - `GOOGLE_CSE_API_KEY`, `GOOGLE_CSE_ID` (optional)
   - `FULLENRICH_API_KEY` (optional)
   - `ZYTE_API_KEY` (optional)
   - `NOTION_API_KEY`, `NOTION_DATABASE_ID` (default/fallback; per-user values supersede in Phase 9)

4. **GitHub repo admin** — confirm you can:
   - Add Actions secrets to `github.com/neoudhaile/ne-source`.
   - Add an SSH deploy key.

5. **DNS provider** — confirm you can create an `A` record on `neoud.net`.

6. **Decide first admin**: `<ADMIN_EMAIL>` and `<ADMIN_PASSWORD>` (will be created in Phase 8).

### Verify

A short facts table in your notes — IP, OS, PG creds, DB name, all `.env` values, GitHub admin confirmed, DNS provider confirmed, admin email.

### Deliverable

Facts table filled in. Nothing installed yet.

### Needs from you

Everything above.

---

## Phase 1 — DNS

**Goal.** `source.neoud.net` resolves to the droplet.

**Prerequisites.** Phase 0 (VPS IP).

### Steps

1. In your DNS provider for `neoud.net`, create:
   ```
   Type: A      Name: source      Value: <VPS_IP>      TTL: 300
   ```
   (Optionally add an `AAAA` record if the droplet has IPv6.)

2. Wait for propagation (usually under 5 minutes with TTL 300).

### Verify

```bash
dig +short source.neoud.net A
# → <VPS_IP>
```

### Deliverable

DNS resolution working.

### Needs from you

DNS provider access (already confirmed in Phase 0).

---

## Phase 2 — VPS provisioning + baseline schema dump

**Goal.** A clean service user, the repo, a Python venv, and a captured schema baseline on the VPS.

**Prerequisites.** Phase 0 (SSH access, PG creds).

### Steps

1. **SSH in** as `<VPS_ROOT>`.

2. **Install OS packages** (Ubuntu 24.04 ships Python 3.12 natively, which the app's deps support; no deadsnakes PPA needed). We *don't* install nginx or certbot — the existing Caddy handles both:
   ```bash
   apt update
   apt install -y git build-essential libpq-dev \
                  python3.12 python3.12-venv python3.12-dev \
                  curl rsync
   ```

3. **Create the service user** (does not get a login shell except for maintenance):
   ```bash
   useradd --create-home --shell /bin/bash nesource
   usermod -aG docker nesource    # so it can talk to bh-postgres via docker exec if needed
   ```

4. **As `nesource`**, clone the repo:
   ```bash
   su - nesource
   cd ~
   git clone https://github.com/neoudhaile/ne-source.git app
   cd app
   git checkout main
   ```

5. **Build the Python venv**:
   ```bash
   python3.11 -m venv venv
   venv/bin/pip install --upgrade pip
   venv/bin/pip install -r requirements.txt
   ```

6. **Verify DB connectivity** to the existing container:
   ```bash
   docker ps --filter name=bh-postgres            # confirm running
   docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c '\dt'
   ```
   You should see `smb_leads`, `pipeline_runs` in the list.

7. **Decide DB networking from the app's POV.** The app talks to Postgres via psycopg2; it needs a reachable `DB_HOST`. Two options:
   - **(a) Host-port mapping** (recommended if `bh-postgres` already does `-p 5432:5432`): the app uses `DB_HOST=127.0.0.1`.
   - **(b) Docker network**: put the app and Postgres on the same Docker bridge; the app uses `DB_HOST=bh-postgres`. Requires the API to also run in Docker — out of scope here since supervision is systemd.
   Default: **(a)**. Confirm with `docker port bh-postgres`.

8. **Capture the baseline schema** of the existing database — this becomes `migrations/0000_baseline_schema.sql`:
   ```bash
   docker exec bh-postgres pg_dump -U <PG_USER> -d <PG_DB> \
       --schema-only --no-owner --no-privileges \
       > /tmp/baseline.sql
   ```
   Copy `/tmp/baseline.sql` off the box (scp or `cat` and paste) and commit it locally as `migrations/0000_baseline_schema.sql` on the `main` branch. Push it.

9. **Add the migrations tracking table** (used by `scripts/migrate.sh`; safe to create now):
   ```bash
   docker exec -i bh-postgres psql -U <PG_USER> -d <PG_DB> <<'SQL'
   CREATE TABLE IF NOT EXISTS schema_migrations (
       filename    TEXT PRIMARY KEY,
       applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
   );
   INSERT INTO schema_migrations (filename) VALUES ('0000_baseline_schema.sql')
   ON CONFLICT DO NOTHING;
   SQL
   ```

10. **Commit the migration runner** `scripts/migrate.sh` — once it's in the repo, CI (Phase 7+) applies any pending migration automatically on every deploy, which is what Phases 8 and 9 rely on. Locally on your laptop:

    ```bash
    cat > scripts/migrate.sh <<'BASH'
    #!/usr/bin/env bash
    # Apply pending SQL migrations to bh-postgres in order.
    # Each file in migrations/[0-9]*.sql is applied exactly once; tracked in schema_migrations.
    set -euo pipefail
    cd "$(dirname "$0")/.."

    # Load .env (DB_USER, DB_NAME, etc.). Assumes unquoted values (template format).
    set -a
    . .env
    set +a

    PG_USER="${PG_USER:-$DB_USER}"
    PG_DB="${PG_DB:-$DB_NAME}"
    CONTAINER="${PG_CONTAINER:-bh-postgres}"

    shopt -s nullglob
    for f in migrations/[0-9]*.sql; do
        base=$(basename "$f")
        applied=$(docker exec "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc \
                  "SELECT 1 FROM schema_migrations WHERE filename = '$base'")
        if [ "$applied" = "1" ]; then
            continue
        fi
        echo "Applying $base"
        docker exec -i "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 < "$f"
        docker exec "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -c \
            "INSERT INTO schema_migrations (filename) VALUES ('$base')"
    done
    echo "Migrations up to date."
    BASH
    chmod +x scripts/migrate.sh
    git add scripts/migrate.sh && git commit -m "chore(deploy): migration runner"
    git push
    ```

### Verify

```bash
# Repo present, venv built, package importable
ls /home/nesource/app/{venv,api,pipeline,ui}/   # all four exist
/home/nesource/app/venv/bin/python -c 'import api.main; print("ok")'

# DB reachable
docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c '\dt'

# Baseline + migration runner committed
cd <local-clone>; git pull
ls migrations/0000_baseline_schema.sql scripts/migrate.sh
test -x scripts/migrate.sh && echo "migrate.sh is executable"
```

### Deliverable

- Repo + venv on the VPS at `/home/nesource/app`.
- `migrations/0000_baseline_schema.sql` committed and pushed.
- `schema_migrations` table exists with the baseline marked applied.
- `scripts/migrate.sh` committed and executable (CI invokes it automatically from Phase 7 onward).

### Needs from you

OS confirmation (assume Ubuntu 22.04 unless otherwise), PG creds, decision on DB networking (default 127.0.0.1).

---

## Phase 3 — Secrets (`.env`) + smoke test

**Goal.** A locked-down `.env` on the VPS; uvicorn starts and responds locally.

**Prerequisites.** Phase 2 (venv, repo, DB reachable). Phase 0 (all secret values).

### Steps

1. **Create `/home/nesource/app/.env`** as the `nesource` user. Template (replace bracketed values):

   ```env
   # ── Database (bh-postgres on this host) ─────────────────────────────────
   DB_HOST=127.0.0.1
   DB_PORT=5432
   DB_NAME=<PG_DB>
   DB_USER=<PG_USER>
   DB_PASSWORD=<PG_PASSWORD>

   # ── Anthropic Claude ────────────────────────────────────────────────────
   ANTHROPIC_API_KEY=<sk-ant-…>

   # ── Google ──────────────────────────────────────────────────────────────
   GOOGLE_MAPS_API_KEY=<…>
   GOOGLE_CSE_API_KEY=                # optional, for domain recovery
   GOOGLE_CSE_ID=                     # optional, pairs with GOOGLE_CSE_API_KEY

   # ── Orthogonal Run API (preferred payment fabric) ──────────────────────
   ORTHOGONAL_API_KEY=<…>
   ORTH_FIND_WEBSITE_API=             # optional, domain-recovery via Orthogonal
   ORTH_FIND_WEBSITE_PATH=

   # ── x402 fallback ───────────────────────────────────────────────────────
   PRIVATE_KEY=                       # optional, Ethereum private key for x402

   # ── Other paid providers ────────────────────────────────────────────────
   FULLENRICH_API_KEY=                # optional
   ZYTE_API_KEY=                      # optional, website scrape fallback

   # ── Notion (default/fallback; per-user values supersede after Phase 9) ─
   NOTION_API_KEY=<…>
   NOTION_DATABASE_ID=<…>

   # ── Tuning ──────────────────────────────────────────────────────────────
   SIXTYFOUR_TIMEOUT=90

   # ── Multi-tenant secret encryption (Phase 9) — set now, used later ─────
   NESOURCE_SECRET_KEY=<fernet-key>

   # ── Concurrency cap (Phase 10) — set now, used later ───────────────────
   NESOURCE_MAX_CONCURRENT_RUNS=3
   ```

2. **Generate the Fernet key** for `NESOURCE_SECRET_KEY` (44 chars, urlsafe base64):
   ```bash
   /home/nesource/app/venv/bin/python -c \
     "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```
   Paste the output into `.env` as `NESOURCE_SECRET_KEY=…`. **Save this value in your password manager** — losing it makes Phase-9-encrypted per-user keys unrecoverable.

   *(Note: `cryptography` lands in `requirements.txt` in Phase 8. If it isn't there yet at the time you run this, install it ad-hoc: `venv/bin/pip install cryptography`.)*

3. **Lock the file**:
   ```bash
   chmod 600 /home/nesource/app/.env
   chown nesource:nesource /home/nesource/app/.env
   ```

4. **Smoke-test uvicorn** as `nesource` (a brief TCP listen on a free port; production binding switches to a Unix socket in Phase 4):
   ```bash
   cd /home/nesource/app
   venv/bin/uvicorn api.main:app --host 127.0.0.1 --port 8001 &
   sleep 2
   curl -s http://127.0.0.1:8001/api/status
   # → {"is_running":false,"is_paused":false,"active_run_id":null,"next_run_at":null}
   kill %1
   ```
   (Port 8000 is occupied by another container on this VPS — `lepro-controller`. Port 8001 is free for the transient smoke test.)

### Verify

`curl http://127.0.0.1:8000/api/status` returns the expected JSON. No 500 errors in stderr.

### Deliverable

`.env` present at `0600 nesource:nesource`; smoke test passes.

### Needs from you

All secret values from Phase 0.

---

## Phase 4 — systemd service

**Goal.** uvicorn runs as a managed service: auto-restart, boot-start, journald logs.

**Prerequisites.** Phase 3 (smoke test passing).

### Steps

1. **Write the unit file** as root: `/etc/systemd/system/nesource-api.service`

   ```ini
   [Unit]
   Description=Ne'Source FastAPI backend (uvicorn, Unix socket)
   After=network-online.target docker.service
   Wants=network-online.target docker.service

   [Service]
   Type=simple
   User=nesource
   Group=nesource
   WorkingDirectory=/home/nesource/app

   # /run/nesource-api is auto-created by systemd at start, owned by nesource:nesource.
   # 0755 lets Caddy (running as root inside its container, via host-mounted volume)
   # traverse the directory; the socket inside is auto-created by uvicorn at 0666
   # (set via --uds-permissions below) so Caddy can read+write it.
   RuntimeDirectory=nesource-api
   RuntimeDirectoryMode=0755
   # Keep /run/nesource-api across stop/restart. Without this, systemd
   # removes the directory on stop, which invalidates the bind mount
   # inside the maybe-caddy-1 container — yielding 502 from Caddy on every
   # restart until the container is recreated.
   RuntimeDirectoryPreserve=yes

   # Stale socket from a previous run prevents uvicorn from rebinding.
   ExecStartPre=/bin/sh -c 'rm -f /run/nesource-api/api.sock'

   ExecStart=/home/nesource/app/venv/bin/uvicorn api.main:app \
             --uds /run/nesource-api/api.sock \
             --workers 1 \
             --proxy-headers --forwarded-allow-ips='*'

   # Ensure the socket is reachable from the (root-owned) Caddy container.
   # uvicorn does not have a --uds-permissions flag; we chmod it after start.
   # Type=simple makes ExecStartPost run in parallel with ExecStart, so we
   # poll for up to ~30s (cold venv import of FastAPI + deps takes ~3s).
   ExecStartPost=/bin/sh -c 'for i in $(seq 1 60); do [ -S /run/nesource-api/api.sock ] && chmod 666 /run/nesource-api/api.sock && exit 0; sleep 0.5; done; exit 1'

   Restart=always
   RestartSec=5
   StandardOutput=journal
   StandardError=journal

   # Hardening (relaxed where the app needs disk access)
   NoNewPrivileges=true
   PrivateTmp=true
   ProtectSystem=strict
   ProtectHome=read-only
   ReadWritePaths=/home/nesource/app /run/nesource-api
   ProtectKernelTunables=true
   ProtectKernelModules=true
   ProtectControlGroups=true

   [Install]
   WantedBy=multi-user.target
   ```

   Notes:
   - The single worker (`--workers 1`) is **load-bearing**: run state lives in process memory.
   - `--uds /run/...sock` makes uvicorn listen on a Unix socket instead of a TCP port. Caddy reverse-proxies to this socket via a volume mount (Phase 6); no port is exposed to the public internet.
   - `--proxy-headers --forwarded-allow-ips='*'` is safe here because *only Caddy* can connect to the socket (no network exposure).
   - `RuntimeDirectory=nesource-api` makes systemd create `/run/nesource-api` owned by `nesource` at service start, and remove it on stop. `ExecStartPost` chmods the socket once uvicorn has created it (uvicorn lacks a `--uds-permissions` flag).
   - `WorkingDirectory=/home/nesource/app` is required so `load_dotenv()` finds `.env`.
   - `ReadWritePaths=/home/nesource/app` allows the (pre-Phase-9) `pipeline/config.py` rewrites by `PUT /api/config` to succeed.

2. **Enable + start**:
   ```bash
   systemctl daemon-reload
   systemctl enable nesource-api
   systemctl start nesource-api
   systemctl status nesource-api --no-pager
   ```

3. **Tail logs** to confirm clean startup:
   ```bash
   journalctl -u nesource-api -n 50 --no-pager
   ```

### Verify

```bash
systemctl is-active nesource-api                                           # → active
ls -la /run/nesource-api/api.sock                                          # srw-rw-rw- nesource nesource
curl -s --unix-socket /run/nesource-api/api.sock http://x/api/status       # → JSON
systemctl restart nesource-api                                             # restart cleanly
sleep 1 && ls -la /run/nesource-api/api.sock                               # socket recreated, 0666
curl -s --unix-socket /run/nesource-api/api.sock http://x/api/status       # still JSON
# Optional: reboot the VPS and re-verify the service comes back up.
```

### Deliverable

`nesource-api.service` active, journaled, enabled at boot; socket at `/run/nesource-api/api.sock` (mode 0666) answers `/api/status` over `--unix-socket`.

### Needs from you

Nothing additional.

---

## Phase 5 — Frontend build + WebSocket URL fix + SPA static mount

**Goal.** `ui/dist/` populated on the VPS, the same-origin WebSocket fix applied, and FastAPI mounting the bundle via `SPAStaticFiles` so Caddy can reverse-proxy *everything* to one upstream.

**Prerequisites.** Phase 4 (uvicorn running on the socket).

### Required code change 1 — WebSocket URL (already committed in `25abaaa`)

`ui/src/api.ts`'s `openRunSocket` now derives the WS URL from `window.location`, so the same code works in dev (Vite proxies `/ws`) and prod (Caddy proxies `/ws`):

```ts
export function openRunSocket(runId: number, onEvent: (e: PipelineEvent) => void): WebSocket {
  const scheme = window.location.protocol === 'https:' ? 'wss' : 'ws'
  const host   = window.location.host || '127.0.0.1:8000'   // dev fallback if SSR'd
  const ws = new WebSocket(`${scheme}://${host}/ws/runs/${runId}`)
  …
}
```

*No CORS change is required.* Production is same-origin, so the existing `allow_origins=['http://localhost:5173']` setting (in `api/main.py`) is fine — it's exercised only in dev.

### Required code change 2 — `SPAStaticFiles` mount

Add a small `SPAStaticFiles` class (Starlette's `StaticFiles` subclass that falls back to `index.html` for unknown paths — proper SPA routing) and mount it at `/` at the *very end* of `api/main.py`, so all explicit `/api/*` and `/ws/*` routes win first:

```python
# At the very bottom of api/main.py — after all routes + the WS handler.

from pathlib import Path
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

_DIST = Path(__file__).resolve().parent.parent / 'ui' / 'dist'

class _SPAStaticFiles(StaticFiles):
    """StaticFiles + SPA fallback: any path that does not match a real file
    returns index.html so client-side routing works on deep links."""
    async def get_response(self, path, scope):
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as exc:
            if exc.status_code == 404:
                return FileResponse(self.directory / 'index.html')
            raise

if _DIST.is_dir():
    app.mount('/', _SPAStaticFiles(directory=_DIST, html=True), name='spa')
```

The `if _DIST.is_dir()` guard means the mount is a no-op in dev (where `ui/dist` hasn't been built — Vite serves the SPA on `:5173`). In prod, the bundle exists and FastAPI serves it.

Commit this change to the `docs/deployment-plan` branch before Phase 6 (Caddy needs the SPA to actually exist behind the socket).

### Steps to build

Pick one for the first deploy. After Phase 7, CI/CD owns ongoing builds.

**Option A — Build on the VPS (default).** Requires Node 20 on the VPS.

   ```bash
   # As root
   curl -fsSL https://deb.nodesource.com/setup_20.x | bash -
   apt install -y nodejs

   # As nesource
   cd /home/nesource/app/ui
   npm ci
   npm run build
   ls -la dist/index.html   # confirm
   ```

**Option B — Build locally, copy to VPS.** Avoids installing Node on the box.

   ```bash
   # Local
   cd ui && npm ci && npm run build
   rsync -avz dist/ nesource@<VPS_IP>:/home/nesource/app/ui/dist/
   ```

### Verify

```bash
ls /home/nesource/app/ui/dist/index.html                                              # exists
ls /home/nesource/app/ui/dist/assets/                                                 # hashed JS + CSS

# After systemd reloads (or restart nesource-api so it picks up the mount):
curl -s --unix-socket /run/nesource-api/api.sock http://x/ | head -c 200              # → <!DOCTYPE html>... (index.html)
curl -s --unix-socket /run/nesource-api/api.sock http://x/api/status                  # → JSON, not HTML
curl -s --unix-socket /run/nesource-api/api.sock http://x/leads/deep-link             # → index.html (SPA fallback)
```

### Deliverable

`ui/dist/` present on the VPS, FastAPI mounts it via `SPAStaticFiles`, the socket serves both `/api/*` JSON and the SPA HTML correctly. Ready for Caddy to reverse-proxy in Phase 6.

### Needs from you

Decision: Option A (install Node on VPS) or Option B (build locally). Default A.

---

## Phase 6 — Caddy integration + TLS + temporary gate

**Goal.** `https://source.neoud.net` serves the app through the **existing Caddy** (`maybe-caddy-1` container), gated by HTTP Basic Auth as a temporary safety while real app auth is being built.

**Prerequisites.** Phase 1 (DNS), Phase 4 (systemd-supervised uvicorn answering on `/run/nesource-api/api.sock`), Phase 5 (`SPAStaticFiles` mount committed + `ui/dist` built).

**Background — the shared VPS.** The droplet already runs **Caddy v2** in a Docker container (`maybe-caddy-1`) that owns ports 80/443 and serves `money.neoud.net` for a Maybe Finance install. Its config lives at `/root/docker-apps/maybe/Caddyfile` and the compose file at `/root/docker-apps/maybe/compose.yml`. We add a `source.neoud.net` block to that Caddyfile and a single volume mount to the compose. Caddy handles ACME automatically (no certbot, no timer) and forwards WebSocket upgrades natively.

### Steps

1. **Generate a bcrypt hash for the temp-gate password** using Caddy's own helper (so the hash format is exactly what `basic_auth` expects):
   ```bash
   ssh root@<VPS_IP> 'docker exec maybe-caddy-1 caddy hash-password --plaintext "<TEMP_GATE_PASS>"'
   # → $2a$14$AbcDef…
   ```
   Save the resulting `$2a$14$…` hash for the Caddyfile below.

2. **Add the `extra_hosts` mount AND a volume for the socket directory** to `/root/docker-apps/maybe/compose.yml`. Edit the `caddy:` service block to add the bolded lines:

   ```yaml
     caddy:
       image: caddy:2
       restart: unless-stopped
       ports:
         - 80:80
         - 443:443
       volumes:
         - ./Caddyfile:/etc/caddy/Caddyfile:ro
         - caddy-data:/data
         - caddy-config:/config
         - /run/nesource-api:/run/nesource-api:ro   # ← ADD: socket dir mount
       depends_on:
         - web
       networks:
         - maybe_net
   ```

   *(`extra_hosts` is not needed — we use a Unix socket, not `host.docker.internal`.)*

3. **Edit `/root/docker-apps/maybe/Caddyfile`** as root, adding a new server block *alongside* the existing `money.neoud.net` block:

   ```caddyfile
   money.neoud.net {
       # ── existing Maybe Finance app — DO NOT TOUCH ──
       reverse_proxy web:3000
   }

   source.neoud.net {
       # ── Ne'Source (proxied via Unix socket to systemd-managed uvicorn) ──

       # Temporary HTTP Basic Auth gate — REMOVE in Phase 8 once app auth is live.
       basic_auth {
           <TEMP_GATE_USER> <bcrypt-hash-from-step-1>
       }

       # WebSocket + API + SPA static all flow to the same upstream (FastAPI).
       reverse_proxy unix//run/nesource-api/api.sock {
           # Caddy v2 forwards WebSocket Upgrade headers automatically.
           # Long-running run streams need a tolerant read timeout.
           transport http {
               read_timeout 1h
               write_timeout 1h
           }
       }

       # CSV upload limit (FastAPI rejects > 10 MB internally; let Caddy through).
       request_body {
           max_size 12MB
       }
   }
   ```

4. **Apply the changes.** Because `volumes:` changed, the Caddy container needs to be **recreated** (a plain `caddy reload` won't pick up new mounts):

   ```bash
   ssh root@<VPS_IP> 'cd /root/docker-apps/maybe && docker compose up -d caddy'
   ```
   This drops Caddy for ~5 s (Maybe will be unreachable briefly), then comes back up with the socket mount and the new Caddyfile loaded. Caddy auto-fetches the Let's Encrypt cert for `source.neoud.net` on first HTTPS request (uses the existing `caddy-data` volume's ACME account).

   For subsequent Caddyfile-only edits (e.g., removing the temp gate in Phase 8), use the non-disruptive reload:
   ```bash
   ssh root@<VPS_IP> 'docker exec maybe-caddy-1 caddy reload --config /etc/caddy/Caddyfile'
   ```

### Verify

```bash
# Unauthed → 401
curl -I https://source.neoud.net/                                                      # HTTP/2 401

# Authed → 200 (SPA's index.html, served by FastAPI through Caddy)
curl -I -u <TEMP_GATE_USER>:<TEMP_GATE_PASS> https://source.neoud.net/                # HTTP/2 200; content-type: text/html

# Authed API → JSON
curl -s -u <TEMP_GATE_USER>:<TEMP_GATE_PASS> https://source.neoud.net/api/status      # → {"is_running":false,...}

# Caddy successfully obtained the cert
ssh root@<VPS_IP> 'docker exec maybe-caddy-1 ls /data/caddy/certificates/acme-v02.api.letsencrypt.org-directory/source.neoud.net/ 2>/dev/null'

# Browser smoke: visit https://source.neoud.net, enter Basic Auth, the app should load
# and a /api/status fetch in the network tab should succeed.

# Maybe Finance still works (sanity check we didn't break it):
curl -fsS -I https://money.neoud.net/                                                  # HTTP/2 200
```

### Deliverable

`https://source.neoud.net` serves the app over TLS (Caddy-managed), gated by `basic_auth`. The existing `money.neoud.net` continues to work unchanged.

### Needs from you

`<TEMP_GATE_USER>` + `<TEMP_GATE_PASS>` for the Caddy `basic_auth` gate. (No Let's Encrypt email needed — Caddy uses its default ACME flow with no contact email by default.)

---

## Phase 7 — CI/CD wiring (GitHub Actions)

**Goal.** Pushes to `main` build and deploy automatically. All later phases ship via this pipeline.

**Prerequisites.** Phase 6 (app reachable behind temp gate).

### Steps

1. **Generate a deploy SSH key locally** (do NOT reuse your personal key):
   ```bash
   ssh-keygen -t ed25519 -f ~/.ssh/nesource_deploy -N "" -C "github-actions-deploy"
   ```

2. **Authorize it on the VPS** for the `nesource` user:
   ```bash
   ssh-copy-id -i ~/.ssh/nesource_deploy.pub nesource@<VPS_IP>
   # or, manually: append the .pub to /home/nesource/.ssh/authorized_keys (mode 600)
   ```

3. **Grant `nesource` permission to restart only the API service**, via sudoers:
   ```bash
   # As root on the VPS:
   visudo -f /etc/sudoers.d/nesource-deploy
   ```
   Add exactly:
   ```
   nesource ALL=(root) NOPASSWD: /usr/bin/systemctl restart nesource-api, /usr/bin/systemctl status nesource-api
   ```

   (`/usr/bin/systemctl` is the canonical path on Ubuntu 22.04. If your distro puts it elsewhere, run `which systemctl` first and adjust.)

4. **Add GitHub Actions secrets** (repo → Settings → Secrets and variables → Actions):
   - `VPS_HOST` — `<VPS_IP>` (or hostname)
   - `VPS_USER` — `nesource`
   - `VPS_SSH_KEY` — full contents of `~/.ssh/nesource_deploy` (the **private** key)
   - `VPS_PORT` — `22` (only if non-default)

5. **Create `.github/workflows/deploy.yml`** in the repo:

   ```yaml
   name: Deploy
   on:
     push:
       branches: [main]
     workflow_dispatch:

   concurrency:
     group: deploy
     cancel-in-progress: false

   jobs:
     deploy:
       runs-on: ubuntu-latest
       timeout-minutes: 20
       steps:
         - uses: actions/checkout@v4

         - name: Setup Node
           uses: actions/setup-node@v4
           with:
             node-version: '20'
             cache: 'npm'
             cache-dependency-path: ui/package-lock.json

         - name: Build UI
           working-directory: ui
           run: |
             npm ci
             npm run build

         - name: Set up SSH
           run: |
             mkdir -p ~/.ssh
             echo "${{ secrets.VPS_SSH_KEY }}" > ~/.ssh/deploy_key
             chmod 600 ~/.ssh/deploy_key
             ssh-keyscan -H -p ${{ secrets.VPS_PORT || '22' }} \
                         ${{ secrets.VPS_HOST }} >> ~/.ssh/known_hosts

         - name: Refuse if a pipeline run is active
           run: |
             set -euo pipefail
             status=$(ssh -i ~/.ssh/deploy_key -p ${{ secrets.VPS_PORT || '22' }} \
                          ${{ secrets.VPS_USER }}@${{ secrets.VPS_HOST }} \
                          'curl -fsS --unix-socket /run/nesource-api/api.sock http://x/api/status || echo {}')
             echo "Server status: $status"
             if echo "$status" | grep -Eq '"is_running":[[:space:]]*true'; then
               echo "::error::A pipeline run is in progress; aborting deploy."
               exit 1
             fi

         - name: Rsync repo (excluding VPS-local state)
           run: |
             rsync -avz --delete \
               --exclude='.env' \
               --exclude='pipeline/config.py' \
               --exclude='venv/' \
               --exclude='node_modules/' \
               --exclude='__pycache__/' \
               --exclude='*.pyc' \
               --exclude='.git/' \
               --exclude='logs/' \
               --exclude='ui/dist/' \
               -e "ssh -i ~/.ssh/deploy_key -p ${{ secrets.VPS_PORT || '22' }}" \
               ./ ${{ secrets.VPS_USER }}@${{ secrets.VPS_HOST }}:/home/nesource/app/

         - name: Rsync built UI
           run: |
             rsync -avz --delete \
               -e "ssh -i ~/.ssh/deploy_key -p ${{ secrets.VPS_PORT || '22' }}" \
               ui/dist/ ${{ secrets.VPS_USER }}@${{ secrets.VPS_HOST }}:/home/nesource/app/ui/dist/

         - name: Install Python deps, apply migrations, restart
           run: |
             ssh -i ~/.ssh/deploy_key -p ${{ secrets.VPS_PORT || '22' }} \
                 ${{ secrets.VPS_USER }}@${{ secrets.VPS_HOST }} bash <<'EOF'
             set -euo pipefail
             cd /home/nesource/app
             venv/bin/pip install --upgrade -r requirements.txt
             if [ -x scripts/migrate.sh ]; then
                 scripts/migrate.sh
             fi
             sudo systemctl restart nesource-api
             sleep 3
             curl -fsS --unix-socket /run/nesource-api/api.sock http://x/api/status >/dev/null
             EOF
   ```

   Notes:
   - `--exclude='.env'` and `--exclude='pipeline/config.py'` protect VPS-local state. The `config.py` exclusion can be **removed after Phase 9** ships (since config moves to DB and the file stops being mutated).
   - `--delete` keeps the VPS in sync with `main`; the excludes protect local-only files.
   - The pre-deploy guard reads `/api/status` over SSH (no auth needed *at this phase* — that endpoint is unauth until Phase 8). **Phase 8 adds `/api/health` (auth-exempt) and switches this guard's URL to it,** because Phase 8 puts auth on `/api/status` along with every other `/api/*` route.
   - `concurrency: group: deploy` prevents two deploys racing.

6. **Test it.** Commit a trivial change (a comment, README line), push to `main`, watch the Action under the repo's Actions tab. Confirm the change reaches the VPS.

### Verify

- A push to `main` triggers the workflow.
- All steps green; total runtime under ~5 min for typical changes.
- Visiting `https://source.neoud.net` (with the Basic Auth gate) shows the change.

### Deliverable

Push-to-deploy working. All subsequent phase work ships via this.

### Needs from you

GitHub repo admin (to add secrets and the deploy key).

---

## Phase 8 — Authentication (per-user accounts)

**Goal.** App reachable only after a real per-user login. Temporary Caddy `basic_auth` gate retired.

**Prerequisites.** Phase 7 (CI in place so this phase can iterate via push-to-deploy).

### Approach

- **HTTP-only signed session cookie**, server-side session row in DB. Same-origin makes this strictly better than a localStorage JWT (no XSS exposure; cookie auto-sent on WS handshake; "log out everywhere" by deleting the row).
- **bcrypt** for password hashing (`passlib[bcrypt]`).
- Sessions table keyed by random 32-byte hex token; cookie value = token.
- Frontend gate: an `<AuthGate>` wraps the app; unauthenticated users see `<LoginPage>`.

### Dependencies to add (`requirements.txt`)

```
passlib[bcrypt]
cryptography           # also used by Phase 9 secret encryption
```

(itsdangerous is not needed if the cookie value is just a random token looked up in the DB.)

### Migration — `migrations/0001_users.sql`

```sql
CREATE TABLE users (
    id              SERIAL PRIMARY KEY,
    email           TEXT UNIQUE NOT NULL,
    password_hash   TEXT NOT NULL,
    is_admin        BOOLEAN NOT NULL DEFAULT false,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sessions (
    token       TEXT PRIMARY KEY,                                  -- 64-char hex
    user_id     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ NOT NULL,
    user_agent  TEXT
);

CREATE INDEX sessions_user_id    ON sessions(user_id);
CREATE INDEX sessions_expires_at ON sessions(expires_at);
```

### Backend — `api/auth.py` (new module)

Shape:
```python
import secrets
from datetime import datetime, timedelta, timezone
from fastapi import Cookie, HTTPException, Request, WebSocket
from passlib.context import CryptContext
from pipeline.db import get_connection

COOKIE_NAME = 'nesource_session'
SESSION_TTL = timedelta(days=14)
pwd = CryptContext(schemes=['bcrypt'], deprecated='auto')

def hash_password(p: str) -> str: ...
def verify_password(p: str, h: str) -> bool: ...

def create_session(user_id: int, user_agent: str | None) -> tuple[str, datetime]:
    token   = secrets.token_hex(32)
    expires = datetime.now(timezone.utc) + SESSION_TTL
    # INSERT INTO sessions (token, user_id, expires_at, user_agent) ...
    return token, expires

def revoke_session(token: str): ...
def cleanup_expired_sessions(): ...  # called opportunistically on login

def get_user_from_token(token: str | None) -> dict | None: ...

def get_current_user(
    request: Request,
    nesource_session: str | None = Cookie(default=None),
) -> dict:
    user = get_user_from_token(nesource_session)
    if not user:
        raise HTTPException(status_code=401, detail='Not authenticated')
    return user

async def get_current_user_ws(websocket: WebSocket) -> dict | None:
    token = websocket.cookies.get(COOKIE_NAME)
    return get_user_from_token(token)
```

### Backend — endpoints in `api/auth.py`

```
POST /api/auth/login    body {email, password}  → 200 + Set-Cookie  /  401
POST /api/auth/logout   (cookie)                → 204, revoke + clear
GET  /api/auth/me       (cookie)                → user JSON  /  401
```

Cookie attributes when setting:
```
nesource_session=<token>; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=1209600
```

### Backend — wire into `api/main.py`

- Add `Depends(get_current_user)` to **every** `/api/*` route except the three auth endpoints **and `/api/health`** (the deploy-guard endpoint added below).
- WebSocket: in `ws_run`, after `await websocket.accept()`, call `await get_current_user_ws(websocket)`; close with 1008 if absent. (Per-run ownership authorization is added in Phase 9 once runs gain `user_id`.)
- Routes like `/api/runs` and `/api/leads` start filtering by `current_user.id` here in shape, but the actual `user_id` column lands in Phase 9 — for Phase 8 keep behavior backward-compatible (auth required, but data still global).

### New auth-exempt health endpoint — `/api/health`

The deploy workflow's pre-deploy guard (Phase 7) used `/api/status`, which is fine while it's unauth — but Phase 8 puts auth on every `/api/*` route. To keep CI deploys functional, add a minimal unauth health endpoint and update the workflow to use it:

```python
# api/main.py — no Depends, no auth
@app.get('/api/health')
def health():
    return {
        'ok': True,
        'active_runs': len(runner.active_runs)   # after Phase 10: dict; today (Phase 8): int(runner.is_running)
    }
```

For Phase 8 (before the concurrent-runs refactor), `runner.active_runs` doesn't yet exist; substitute `int(runner.is_running)`. Phase 10 changes the body to `len(runner.active_runs)` as part of the refactor.

Then update `.github/workflows/deploy.yml`'s "Refuse if a pipeline run is active" step to call `/api/health` and check `active_runs > 0`:

```yaml
- name: Refuse if a pipeline run is active
  run: |
    set -euo pipefail
    status=$(ssh -i ~/.ssh/deploy_key -p ${{ secrets.VPS_PORT || '22' }} \
                 ${{ secrets.VPS_USER }}@${{ secrets.VPS_HOST }} \
                 'curl -fsS http://127.0.0.1:8000/api/health || echo {"active_runs":0}')
    echo "Server health: $status"
    if echo "$status" | python3 -c "import sys,json; sys.exit(1 if json.load(sys.stdin).get('active_runs',0) > 0 else 0)"; then
      echo "OK to deploy."
    else
      echo "::error::A pipeline run is in progress; aborting deploy."
      exit 1
    fi
```

### Seed admin script — `scripts/seed_admin.py`

```python
"""Create or replace the first admin user.

Usage:
    venv/bin/python scripts/seed_admin.py --email <email> --password <pw>
"""
import argparse, sys
from pipeline.db import get_connection
from api.auth import hash_password

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--email', required=True)
    ap.add_argument('--password', required=True)
    args = ap.parse_args()

    conn = get_connection()
    cur  = conn.cursor()
    cur.execute(
        'INSERT INTO users (email, password_hash, is_admin) VALUES (%s, %s, true) '
        'ON CONFLICT (email) DO UPDATE SET password_hash = EXCLUDED.password_hash',
        (args.email, hash_password(args.password)),
    )
    conn.commit()
    print(f'Seeded admin {args.email}')

if __name__ == '__main__':
    main()
```

### Frontend — `ui/src/pages/LoginPage.tsx`

Minimal email + password form, POSTs to `/api/auth/login`, calls `useAuth().login()` on success.

### Frontend — `ui/src/hooks/useAuth.ts`

```ts
// On mount: GET /api/auth/me. If 200, user is set; if 401, user = null.
// Exposes: { user, loading, login(email, pw), logout() }
// All fetch calls in api.ts must include `credentials: 'include'` so the cookie travels.
```

### Frontend — `ui/src/AuthGate.tsx`

```tsx
const AuthGate: React.FC<{children: ReactNode}> = ({children}) => {
  const {user, loading} = useAuth()
  if (loading) return <Spinner />
  if (!user)   return <LoginPage />
  return <>{children}</>
}
```

Wrap `<App />` in `<AuthGate>` in `ui/src/main.tsx`.

### Frontend — `ui/src/api.ts`

Add `credentials: 'include'` to every `fetch(...)` call. Add a logout button somewhere in the header.

### Steps to execute (in order)

1. Commit all backend + frontend changes (including `migrations/0001_users.sql` and the updated `deploy.yml`) on a feature branch; open PR; merge to `main`.
2. CI deploys, **automatically applying `0001_users.sql` via `scripts/migrate.sh`** (committed in Phase 2) and restarting the service.
3. (Optional) Confirm the migration applied: `docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c "SELECT * FROM schema_migrations ORDER BY applied_at"`.
4. **Seed the admin user**:
   ```bash
   venv/bin/python scripts/seed_admin.py \
       --email <ADMIN_EMAIL> --password <ADMIN_PASSWORD>
   ```
5. **Test login** in a browser (with the temp gate still up — you'll be prompted for *both* Basic Auth and the app login this time):
   - Basic Auth dialog: `<TEMP_GATE_USER>` / `<TEMP_GATE_PASS>`.
   - App login form: `<ADMIN_EMAIL>` / `<ADMIN_PASSWORD>`.
   - Confirm: dashboard loads, `/api/auth/me` returns the user, logout works.
6. **Test that unauthenticated requests are blocked** at the app layer (still via Basic Auth):
   ```bash
   curl -u <TEMP_GATE_USER>:<TEMP_GATE_PASS> -i https://source.neoud.net/api/status
   # → HTTP/2 401 (app layer; not the Basic Auth layer)
   ```
7. **Remove the temporary Caddy `basic_auth` gate.** Edit `/root/docker-apps/maybe/Caddyfile`, delete the `basic_auth { ... }` block inside the `source.neoud.net` server, then reload Caddy (non-disruptive, no container restart):
   ```bash
   ssh root@<VPS_IP> 'docker exec maybe-caddy-1 caddy reload --config /etc/caddy/Caddyfile'
   ```
8. **Verify final state**:
   ```bash
   curl -i https://source.neoud.net/api/status
   # → HTTP/2 401  (app layer, no Basic Auth prompt)

   # Visit https://source.neoud.net in a browser — only the app's LoginPage is shown.
   ```

### Verify

- Unauthenticated `GET /api/*` returns 401.
- After login, the dashboard works as before.
- Logout clears the cookie; subsequent requests are 401 again.
- WebSocket without the cookie is closed (code 1008).
- No Caddy Basic Auth prompt anywhere.

### Deliverable

App is reachable **only** via per-user app login. Temporary Caddy `basic_auth` gate removed.

### Needs from you

`<ADMIN_EMAIL>` + `<ADMIN_PASSWORD>` for the seed step.

---

## Phase 9 — Multi-tenant schema + per-user config (incl. per-user Notion, encrypted)

**Goal.** Each user sees only their own leads/runs/configs. The `PUT /api/config` → `pipeline/config.py` rewrite path is retired (config moves to the DB per user). Per-user Notion settings are encrypted at rest.

**Prerequisites.** Phase 8 (users table + auth + a real admin user).

### Migration — `migrations/0002_tenancy.sql`

```sql
-- 1. Ownership columns
ALTER TABLE pipeline_runs ADD COLUMN user_id INTEGER REFERENCES users(id);
ALTER TABLE smb_leads     ADD COLUMN user_id INTEGER REFERENCES users(id);

-- 2. Per-user pipeline configuration
CREATE TABLE user_pipeline_config (
    user_id              INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    industries           JSONB NOT NULL DEFAULT '[]'::jsonb,
    cities               JSONB NOT NULL DEFAULT '[]'::jsonb,
    min_reviews          INTEGER NOT NULL DEFAULT 5,
    min_rating           NUMERIC(3,2) NOT NULL DEFAULT 3.5,
    geo_radius_miles     INTEGER NOT NULL DEFAULT 40,
    max_leads_per_run    INTEGER NOT NULL DEFAULT 1,
    notion_api_key_enc   BYTEA,        -- Fernet ciphertext (nullable)
    notion_database_id   TEXT,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 3. Backfill: assign every existing row to the seed admin
WITH admin AS (SELECT id FROM users WHERE is_admin = true ORDER BY id ASC LIMIT 1)
UPDATE pipeline_runs SET user_id = (SELECT id FROM admin) WHERE user_id IS NULL;

WITH admin AS (SELECT id FROM users WHERE is_admin = true ORDER BY id ASC LIMIT 1)
UPDATE smb_leads     SET user_id = (SELECT id FROM admin) WHERE user_id IS NULL;

-- Seed a default config row for the admin (mirroring current pipeline/config.py defaults)
INSERT INTO user_pipeline_config (user_id, industries, cities, min_reviews, min_rating, geo_radius_miles, max_leads_per_run)
SELECT id, '[]'::jsonb, '[]'::jsonb, 5, 3.5, 40, 1
FROM users WHERE is_admin = true
ON CONFLICT (user_id) DO NOTHING;

-- 4. Enforce ownership going forward
ALTER TABLE pipeline_runs ALTER COLUMN user_id SET NOT NULL;
ALTER TABLE smb_leads     ALTER COLUMN user_id SET NOT NULL;

-- 5. Tenant-filter indexes
CREATE INDEX smb_leads_user_id     ON smb_leads(user_id);
CREATE INDEX pipeline_runs_user_id ON pipeline_runs(user_id);
```

### New module — `pipeline/secrets.py`

```python
"""Symmetric encryption for per-user secrets stored in the DB."""
import os
from cryptography.fernet import Fernet

def _fernet() -> Fernet:
    key = os.getenv('NESOURCE_SECRET_KEY')
    if not key:
        raise RuntimeError('NESOURCE_SECRET_KEY is not set')
    return Fernet(key.encode())

def encrypt(plaintext: str) -> bytes:
    return _fernet().encrypt(plaintext.encode())

def decrypt(ciphertext: bytes) -> str:
    return _fernet().decrypt(bytes(ciphertext)).decode()
```

### New module — `pipeline/user_config.py`

```python
"""Per-user pipeline configuration: load/save + Notion key encryption."""
from pipeline.db import get_connection
from pipeline.secrets import encrypt, decrypt

def get_config(user_id: int) -> dict:
    """Return a dict with industries, cities, min_reviews, min_rating,
    geo_radius_miles, max_leads_per_run, notion_api_key (decrypted or None),
    notion_database_id."""

def update_config(user_id: int, payload: dict) -> dict:
    """Upsert into user_pipeline_config. If payload['notion_api_key'] is
    given, encrypt and store in notion_api_key_enc."""
```

### Backend changes — `api/main.py`

- `GET /api/config` → returns the **current user's** config via `pipeline.user_config.get_config(user.id)`. **Never reads `pipeline/config.py` for INDUSTRIES/CITIES/etc. anymore.**
- `PUT /api/config` → calls `pipeline.user_config.update_config(user.id, payload)`. **Stops writing to `pipeline/config.py`.** The `_write_config_list`/`_write_config_scalar` helpers and the file-rewrite path can be deleted in this phase.
- `GET /api/runs`, `/api/leads`, `/api/leads/{id}`, `/api/runs/{run_id}`, `/api/runs/{run_id}/logs`, `/api/runs/{run_id}/leads`, `/api/runs/{run_id}/tier1-export`, `/api/stats` → all add `WHERE user_id = %s` filtering or pass `user.id` down.
- `POST /api/runs` → `runner.start_run(user.id)`.
- `POST /api/upload-csv` → `runner.start_csv_run(user.id, lead_ids)`. Inserted leads get `user_id = user.id`.

### Backend changes — `pipeline/db.py`

- Add `user_id` to `LEAD_COLUMNS` and `INSERT_LEAD_SQL`.
- All read helpers (`get_lead`, `get_leads_by_ids`, `count_leads`, `get_lead_by_google_place_id`, `get_tier1_leads_for_run`) take and filter by `user_id`.
- New helper `count_leads_for_user(conn, user_id)`.

### Backend changes — `api/db_queries.py`

- `create_run` takes `user_id`; inserts it.
- `get_runs` filters by `user_id`.
- `get_stats` filters by `user_id`.
- `get_leads_by_run_id` adds user check (or trusts the route-level check).

### Backend changes — `api/pipeline_runner.py`

- `start_run(user_id: int)` and `start_csv_run(user_id: int, lead_ids: list[int])` accept and propagate the user.
- `create_run(conn, user_id=...)` writes ownership.
- The emit / DB-update paths don't need user_id directly (the `run_id` carries the ownership via the row).

### Backend changes — WebSocket ownership

`api/main.py` `ws_run` must authorize the subscriber against the run's owner once runs have a `user_id`. After `await get_current_user_ws(websocket)` (added in Phase 8) and after locating the run's queue, look up the run's owner (in-memory via the active-runs dict if present, else from `pipeline_runs.user_id` in the DB) and close with code `1008` if it doesn't match `current_user.id`. Every user, including admins — there is no admin data override in v1 (per the per-user tenancy decision).

### Backend changes — `pipeline/run.py`

- `run_pipeline(user_id, emit, run_id, wait_if_paused)` and `run_csv_pipeline(user_id, lead_ids, ...)`:
  - Load search config via `pipeline.user_config.get_config(user_id)` instead of importing `pipeline.config`.
  - Use the per-user Notion credentials when populated; fall back to env defaults otherwise.
  - All leads inserted get `user_id`.

### Backend changes — `pipeline/notion.py`

- Accept `(api_key, database_id)` as explicit arguments instead of reading env directly.
- The caller (`run_pipeline`/`run_csv_pipeline`) chooses per-user-or-env.
- Emits `export_skip` cleanly when neither is configured.

### Frontend changes

- **Settings page** (extend the existing config panel): add fields for Notion API key (write-only; never displayed once saved) and Notion database ID.
- The settings page already exists as a config panel; extend it. Save flow: `PUT /api/config` with the full payload (industries, cities, min_reviews, …, `notion_api_key` optional, `notion_database_id` optional). If `notion_api_key` is empty string, the backend leaves the stored key unchanged; if it's `null`, the backend clears it. Document this contract in the API.
- Show "Using personal Notion ✓" or "Using shared default" indicator on the settings page.

### Steps to execute

1. Commit + push (including `migrations/0002_tenancy.sql`). CI deploys and applies the migration automatically via `scripts/migrate.sh` (committed in Phase 2).
2. (Optional) Confirm the migration applied: `docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c "SELECT * FROM schema_migrations ORDER BY applied_at"`.
3. **Verify backfill**:
   ```bash
   docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c \
       'SELECT user_id, COUNT(*) FROM smb_leads GROUP BY user_id;'
   # → all rows assigned to the admin user_id.
   ```
4. **Smoke test as admin**: log in, see existing leads/runs unchanged.
5. **Create a second user** (admin-only path):
   ```bash
   venv/bin/python scripts/seed_admin.py --email <user2-email> --password <user2-pw>
   ```
   *(For v1, user creation is admin-only via this script. Self-register is a future feature.)*
   Then mark them non-admin: `UPDATE users SET is_admin = false WHERE email = '<user2-email>';`
6. **Verify isolation**: log out, log in as user 2. Lead list is empty. Runs list is empty. Settings page shows defaults. Triggering a run inserts leads owned by user 2 only.
7. **Once stable**, the CI rsync exclude for `pipeline/config.py` is no longer needed (the file isn't being mutated anymore). Remove `--exclude='pipeline/config.py'` from `.github/workflows/deploy.yml` and commit.

### Verify

- Two users have entirely separate views of leads, runs, stats, and config.
- Notion export uses per-user key when set; env default when not.
- `pipeline/config.py` is no longer touched during normal use (`git status` on the VPS stays clean across UI config changes).
- DB row counts match between users (each user's `COUNT(*) FROM smb_leads WHERE user_id = X`).

### Deliverable

Per-user multi-tenancy live; per-user Notion config (encrypted); `pipeline/config.py` rewrite path retired.

### Needs from you

Decision: admin-only user creation (default) vs self-register endpoint (deferred). Second user email + password for the isolation test.

---

## Phase 10 — Concurrent runs (Tier 2 refactor)

**Goal.** N pipelines (default 3) run in parallel within the single uvicorn process. Per-user — Alice's run doesn't block Bob's.

**Prerequisites.** Phase 9 (per-user tenancy, so concurrent runs are meaningful).

### Refactor — `api/pipeline_runner.py`

Replace the single-run module globals with a per-run state dict.

Before (current):
```python
executor      = ThreadPoolExecutor(max_workers=1)
is_running    = False
is_paused     = False
active_run_id = None
active_queues = {}             # already keyed by run_id
pause_event   = threading.Event()
active_emit   = None
```

After:
```python
import os

_MAX = int(os.getenv('NESOURCE_MAX_CONCURRENT_RUNS', '3'))
executor = ThreadPoolExecutor(max_workers=_MAX)

active_runs: dict[int, dict] = {}   # run_id -> {
                                    #   'user_id':    int,
                                    #   'started_at': datetime,
                                    #   'is_paused':  bool,
                                    #   'pause_event': threading.Event,
                                    #   'queue':       asyncio.Queue,
                                    #   'emit':        Callable,
                                    # }
```

- `start_run(user_id)`: if `len(active_runs) >= _MAX`, raise HTTP 429 ("concurrency limit reached"). Otherwise create the entry; submit to `executor`; return `run_id`.
- `pause_run(run_id)` / `resume_run(run_id)`: operate on the per-run pause event.
- `_wait_if_paused(run_id)`: closes over the per-run pause event when constructed.
- On finish: pop from `active_runs`.
- `get_run_logs(run_id)` keeps the existing rolling log buffer logic (still in-memory; cleared on restart).

### Endpoint changes — `api/main.py`

- `GET /api/status` returns:
  ```json
  {
    "active_runs": [
      { "run_id": 123, "user_id": 1, "started_at": "...", "is_paused": false }
    ],
    "next_run_at": null
  }
  ```
  Every user sees only **their own** active runs (filter by `current_user.id`). There is no admin data override in v1 — `is_admin` controls only privileged operations like creating other users (which is itself deferred to a later admin-endpoint phase). For ops visibility into the full process state, use `/api/health` on the VPS (returns the global count without per-run detail).
- `POST /api/runs` returns 429 when at capacity (drop the existing 409 logic).
- `POST /api/runs/{run_id}/pause` and `/api/runs/{run_id}/resume` take `run_id` as a path param. Authorization: the run's `user_id` must match the current user; otherwise 404 (don't leak whether the run exists).

### Frontend changes

- The header's single "active run" banner becomes a small list (the current user's active runs).
- The Run button is disabled when `active_runs.length(current-user) >= 1` *and* `active_runs.length(global) >= _MAX`. (Tooltip explains.)
- The pipeline graph / live feed already keys off `run_id` — keep one open per run the user is watching.

### Steps to execute

1. Commit + push. CI deploys.
2. No migration; this is a code-only phase.
3. **Restart** is automatic via CI.
4. **Test**: two browsers logged in as different users. Both click Run. Both runs progress in parallel. WebSocket streams independent. Pausing one does not pause the other. The admin's `/api/status` shows both.
5. **Stress check**: trigger 4 runs (above the cap). The 4th gets 429. Once one finishes, the 4th succeeds.

### Verify

- `/api/status` (admin) shows up to `NESOURCE_MAX_CONCURRENT_RUNS` parallel runs.
- Non-admin status shows only that user's runs.
- Pause/resume operate per-run.
- Run-time logs and event streams stay isolated per `run_id`.

### Deliverable

Concurrent runs working, per-user, no spend cap.

### Needs from you

Default `NESOURCE_MAX_CONCURRENT_RUNS` value (suggest **3**).

---

## Phase 11 — Backups & operations

**Goal.** Daily Postgres backups with retention; a real migration runner; documented day-2 operations.

**Prerequisites.** Phase 4 (running service) — backups can in principle start any time after Phase 2.

### Backups

1. **Create the backup directory** (as `nesource`):
   ```bash
   mkdir -p /home/nesource/backups
   chmod 700 /home/nesource/backups
   ```

2. **Add the daily dump + retention cron** (`crontab -e` as `nesource`):
   ```
   # Daily dump at 03:00 (off-peak)
   0  3 * * *  /usr/bin/docker exec bh-postgres pg_dump -U <PG_USER> <PG_DB> | gzip > /home/nesource/backups/nesource-$(date +\%Y\%m\%d).sql.gz
   # Retention: drop dumps older than 14 days
   30 3 * * *  find /home/nesource/backups -name 'nesource-*.sql.gz' -mtime +14 -delete
   ```

3. **Off-box copy** — at least one of:
   - **DigitalOcean droplet snapshots** (paid; enable in DO control panel; weekly is typical).
   - **rclone / aws cli** push to DO Spaces / S3 in another cron line.

4. **Rehearse a restore** once. Into a scratch DB:
   ```bash
   docker exec bh-postgres createdb -U <PG_USER> nesource_restore_test
   gunzip -c /home/nesource/backups/nesource-<date>.sql.gz \
     | docker exec -i bh-postgres psql -U <PG_USER> -d nesource_restore_test
   docker exec bh-postgres psql -U <PG_USER> -d nesource_restore_test -c \
     'SELECT COUNT(*) FROM smb_leads;'
   docker exec bh-postgres dropdb -U <PG_USER> nesource_restore_test
   ```

### Migration workflow (script committed in Phase 2)

`scripts/migrate.sh` was committed in Phase 2, so the CI workflow (Phase 7) has been applying migrations automatically on every deploy from then on. To add a new migration:

1. Create `migrations/NNNN_<name>.sql` (NNNN = next number, zero-padded).
2. Commit + push. CI deploys; `scripts/migrate.sh` applies it once and records it in `schema_migrations`.
3. Verify: `docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c "SELECT * FROM schema_migrations ORDER BY applied_at"`.

To re-run a migration intentionally (rare, careful):
```bash
docker exec bh-postgres psql -U <PG_USER> -d <PG_DB> -c \
    "DELETE FROM schema_migrations WHERE filename = 'NNNN_<name>.sql'"
# next deploy will re-apply it
```

### Operations reference

| Task | Command (on VPS) |
|---|---|
| Tail API logs | `journalctl -u nesource-api -f` |
| Restart API | `sudo systemctl restart nesource-api` |
| Service status | `systemctl status nesource-api` |
| Active runs | `curl -fsS http://127.0.0.1:8000/api/status` |
| DB shell | `docker exec -it bh-postgres psql -U <PG_USER> <PG_DB>` |
| Apply migrations | `cd /home/nesource/app && scripts/migrate.sh` |
| Cert renewal | Caddy auto-renews (no action needed). Inspect: `ssh root@<VPS_IP> 'docker exec maybe-caddy-1 ls /data/caddy/certificates/acme-v02.api.letsencrypt.org-directory/source.neoud.net/'` |
| Caddy reload (config-only) | `ssh root@<VPS_IP> 'docker exec maybe-caddy-1 caddy reload --config /etc/caddy/Caddyfile'` |
| Disk usage of backups | `du -sh /home/nesource/backups/` |
| Recent CI deploys | `gh run list --workflow=Deploy --limit 5` (locally) |

### Verify

- `ls /home/nesource/backups/nesource-*.sql.gz` shows yesterday's dump after the cron fires.
- A practice restore into `nesource_restore_test` succeeds and shows expected row counts.
- A trivial PR that touches `migrations/` applies cleanly on the next deploy.

### Deliverable

Backups running daily, retention enforced, restore rehearsed; migration runner in place; operations cheat-sheet in this doc.

### Needs from you

DigitalOcean snapshot enablement (paid feature toggle).

---

## Done

After Phase 11, you have:

- `https://source.neoud.net` reachable from anywhere, behind a per-user login.
- Each user with their own leads, runs, configs, and Notion target.
- Up to 3 concurrent runs.
- Push-to-deploy via GitHub Actions.
- Daily Postgres backups with 14-day retention.
- A migration workflow you can extend.
- Per-user provider keys, scheduler, an in-house CRM, teams, billing — all documented as the next chapters.

---

## Terminology

| Term | Meaning |
|---|---|
| `bh-postgres` | The existing Docker container running PostgreSQL 15 on the droplet. |
| `nesource` | The Linux service user created in Phase 2 that owns the app directory and runs uvicorn. |
| `nesource-api` | The systemd unit that runs uvicorn. |
| `temp gate` | The HTTP Basic Auth restriction in Caddy (`basic_auth` directive) that covers bring-up (Phase 6) and is removed in Phase 8. |
| `maybe-caddy-1` | The existing Caddy v2 container on the droplet (serves `money.neoud.net` for a Maybe Finance install). We add `source.neoud.net` to its Caddyfile. |
| `/run/nesource-api/api.sock` | The Unix domain socket uvicorn listens on (created by systemd via `RuntimeDirectory`). Mounted into the Caddy container so Caddy can `reverse_proxy` to it. |
| `NESOURCE_SECRET_KEY` | Fernet key used to encrypt per-user secrets in the DB. Set in `.env`; must be backed up. |
| `NESOURCE_MAX_CONCURRENT_RUNS` | Cap on parallel pipeline runs in the single uvicorn process. |
| `schema_migrations` | Table tracking which migration files have been applied. |
| `active_runs` | In-process dict in `api/pipeline_runner.py` keyed by `run_id`. |
