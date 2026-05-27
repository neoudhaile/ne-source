# Ne'Source — Day 2 Operations

Common operator tasks for the running deployment at
<https://source.neoud.net>. Until the admin UI ships (see `BACKLOG.md`
§ Soft gaps), most user-management is done over SSH on the production
droplet. Everything below assumes you can SSH in as `root@137.184.11.14`
(the same private key that GitHub Actions uses is fine, or any other
authorized key).

The DB credentials below (`bh_admin` / `broeren_haile`) match the
existing `bh-postgres` Docker container. Adjust if you rename.

---

## Users

### Add a new user

```bash
# 1. Generate a strong random password (24 chars, urlsafe).
PW=$(python3 -c "import secrets; print(secrets.token_urlsafe(18))")
echo "$PW"   # share via password manager / Signal — NEVER chat or email

# 2. Run the seed script as the nesource service user on the droplet.
ssh -i ~/.ssh/id_ed25519 root@137.184.11.14 \
    "sudo -u nesource bash -lc 'cd /home/nesource/app && \
        venv/bin/python scripts/seed_admin.py \
            --email USER@EXAMPLE.COM \
            --password \"$PW\"'"

# 3. (Optional) Verify by attempting login through the public URL.
curl -s -X POST -H 'Content-Type: application/json' \
     -d "{\"email\":\"USER@EXAMPLE.COM\",\"password\":\"$PW\"}" \
     https://source.neoud.net/api/auth/login
# → {"id":N,"email":"...","is_admin":true}
```

Notes:

- The script is `seed_admin.py` — every user it creates is `is_admin = true`
  by default. For non-admin status, run a one-liner after:
  ```sql
  UPDATE users SET is_admin = false WHERE email = 'USER@EXAMPLE.COM';
  ```
  (Currently `is_admin` does not change data visibility — every user
  sees only their own leads/runs/configs per Phase 9's strict per-user
  tenancy. The flag matters only for future admin-only operations.)
- Minimum password length: 8 characters (the script enforces this).
- The script is **idempotent** — re-running with an existing email
  updates the password hash and keeps the user. This is also how you
  reset a password (see below).
- Each user starts with a default `user_pipeline_config` row
  (industries `["Car Wash"]`, cities `["Los Angeles, CA"]`, etc.,
  matching the BH defaults). They can change it via the Settings panel.

### Reset a user's password

Same script. The `INSERT ... ON CONFLICT DO UPDATE` clause rotates the
hash:

```bash
PW=$(python3 -c "import secrets; print(secrets.token_urlsafe(18))")
ssh -i ~/.ssh/id_ed25519 root@137.184.11.14 \
    "sudo -u nesource bash -lc 'cd /home/nesource/app && \
        venv/bin/python scripts/seed_admin.py \
            --email USER@EXAMPLE.COM \
            --password \"$PW\"'"
echo "$PW"
```

Old sessions for that user keep working until they expire (14-day TTL).
To revoke **all** sessions for that user immediately:

```bash
ssh root@137.184.11.14 \
    "docker exec bh-postgres psql -U bh_admin broeren_haile -c \
      \"DELETE FROM sessions WHERE user_id = (SELECT id FROM users WHERE email = 'USER@EXAMPLE.COM');\""
```

### List users

```bash
ssh root@137.184.11.14 \
    'docker exec bh-postgres psql -U bh_admin broeren_haile \
      -c "SELECT id, email, is_admin, created_at FROM users ORDER BY id;"'
```

### Disable / remove a user

There is no soft "disabled" flag yet. Two options:

1. **Rotate their password to something you do not share** — they are
   locked out as soon as their current session expires (14 days max).
   Their data stays intact.

2. **Hard delete** — the FK on `sessions.user_id` cascades, removing
   their sessions. Their `smb_leads` and `pipeline_runs` rows still
   carry the deleted user_id (orphaned but harmless; no other user can
   see them because tenancy filters by `WHERE user_id = current_user`):

   ```bash
   ssh root@137.184.11.14 \
       "docker exec bh-postgres psql -U bh_admin broeren_haile -c \
         \"DELETE FROM users WHERE email = 'USER@EXAMPLE.COM';\""
   ```

### Why all of this is SSH and not a UI

Documented in `BACKLOG.md` § "Soft gaps before opening URL to external
clients" — the admin user-management endpoint and password-reset flow
are on the backlog. Each is ~1-2 hours of work; the trigger to actually
build them is the first external (non-BH) client.

---

## Deploys

### Make a code change

Standard: commit on `main`, push. GitHub Actions builds the UI and
deploys via SSH in ~45 seconds. Watch the run at
<https://github.com/neoudhaile/ne-source/actions>.

```bash
cd /Users/neoudhaile/Documents/Projects/Code/bh-pipeline
git checkout main
# ... edit files ...
git add . && git commit -m "..." && git push origin main
```

### Watch a CI run from the terminal

```bash
gh run watch -R neoudhaile/ne-source --exit-status
```

### Manually trigger a deploy without a code change

```bash
gh workflow run Deploy -R neoudhaile/ne-source --ref main
```

### Skip a deploy (CI's pre-deploy guard aborts when a run is active)

If a long pipeline run is in flight and you push code that you'd rather
deploy after it finishes — let it finish. The pre-deploy guard sees
`/api/health` reporting `active_runs > 0` and aborts the workflow with
a clear error. Re-trigger after the run drains.

---

## Service control on the VPS

| Task | Command |
|---|---|
| Service status | `ssh root@137.184.11.14 'systemctl status nesource-api --no-pager'` |
| Tail live logs | `ssh root@137.184.11.14 'journalctl -u nesource-api -f'` |
| Restart (CI does this automatically on deploy) | `ssh root@137.184.11.14 'sudo systemctl restart nesource-api'` |
| Active pipeline runs (loopback, no auth) | `ssh root@137.184.11.14 'curl -s --unix-socket /run/nesource-api/api.sock http://x/api/health'` |
| Reload Caddy after Caddyfile edit | `ssh root@137.184.11.14 'docker exec maybe-caddy-1 caddy reload --config /etc/caddy/Caddyfile'` |

---

## Database

### Open a psql shell

```bash
ssh -t root@137.184.11.14 'docker exec -it bh-postgres psql -U bh_admin broeren_haile'
```

### Run a one-off query

```bash
ssh root@137.184.11.14 \
    "docker exec bh-postgres psql -U bh_admin broeren_haile -c \"<SQL>\""
```

### Apply a new migration

1. Add a numbered SQL file to `migrations/NNNN_<name>.sql` (next free
   number; current is `0002_tenancy.sql`).
2. Commit + push to `main`.
3. CI's `scripts/migrate.sh` step applies it idempotently on the next
   deploy. Already-applied migrations are skipped via the
   `schema_migrations` table.
4. Verify: `SELECT * FROM schema_migrations ORDER BY applied_at;`

### Backups + restore

- Daily `pg_dump` runs at 03:00 (UTC) on the VPS, gzipped to
  `/home/nesource/backups/nesource-YYYYMMDD.sql.gz`.
- Retention: 14 days.
- See `docs/architecture/DEPLOYMENT_PLAN.md` § Phase 11 for the cron +
  rehearsed restore procedure.

---

## Notion export (per-user)

Each user enters their own Notion API key + database ID in the
**Settings panel** in the running app. The values are stored *only* in
that user's browser localStorage (scoped by user_id) and are sent to
the server only inside the `POST /api/runs` request body — never
persisted server-side. If a user clears site data or moves browsers,
they re-enter the creds. See `BACKLOG.md` § Onboarding workflow for
the planned guided setup.

To mint a fresh Notion CRM database for a user:

```bash
# Run from the end-user's own machine, with their own Notion API key:
export NOTION_API_KEY=secret_xxxx
venv/bin/python scripts/create_notion_database.py
# → prints the new database_id; paste into the Settings panel
```

---

## See also

- `BACKLOG.md` — items that retire the SSH workflows above (admin
  endpoint, password reset flow, onboarding wizard).
- `docs/architecture/DEPLOYMENT_PLAN.md` — canonical deployment
  runbook; Phase 8 covers the auth design, Phase 11 the operations
  cheat-sheet.
- `scripts/seed_admin.py` — the user-management script itself, ~55
  lines, well-commented.
- `CLAUDE.md` — agent-facing notes; § "Current Build Status" lists
  every capability and where it lives.
