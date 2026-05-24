-- Phase 9 — multi-tenant data isolation + per-user search config.
--
-- Notion API keys + database IDs are intentionally NOT stored here. They
-- live in the end user's browser localStorage (or their local agent env)
-- and travel only inside the run-trigger request body. The pipeline holds
-- them in process memory for one run, then drops them.

BEGIN;

-- 1. Ownership columns (nullable for backfill, then SET NOT NULL below).
ALTER TABLE pipeline_runs ADD COLUMN user_id INTEGER REFERENCES users(id);
ALTER TABLE smb_leads     ADD COLUMN user_id INTEGER REFERENCES users(id);

-- 2. Per-user pipeline configuration. No secrets — only search knobs.
CREATE TABLE user_pipeline_config (
    user_id              INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    industries           JSONB NOT NULL DEFAULT '[]'::jsonb,
    cities               JSONB NOT NULL DEFAULT '[]'::jsonb,
    min_reviews          INTEGER NOT NULL DEFAULT 5,
    min_rating           NUMERIC(3,2) NOT NULL DEFAULT 3.5,
    geo_radius_miles     INTEGER NOT NULL DEFAULT 40,
    max_leads_per_run    INTEGER NOT NULL DEFAULT 1,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 3. Backfill existing pre-Phase-9 rows to the first admin user.
--    (At migration time on the live droplet: neoudhaile@gmail.com, id=1.)
WITH admin AS (SELECT id FROM users WHERE is_admin = true ORDER BY id ASC LIMIT 1)
UPDATE pipeline_runs SET user_id = (SELECT id FROM admin) WHERE user_id IS NULL;

WITH admin AS (SELECT id FROM users WHERE is_admin = true ORDER BY id ASC LIMIT 1)
UPDATE smb_leads     SET user_id = (SELECT id FROM admin) WHERE user_id IS NULL;

-- 4. Seed a starter config row for every existing user. Values match the
--    pre-Phase-9 global pipeline/config.py defaults the admin had been
--    running with; new users override via the settings UI.
INSERT INTO user_pipeline_config
    (user_id, industries, cities, min_reviews, min_rating, geo_radius_miles, max_leads_per_run)
SELECT id, '["Car Wash"]'::jsonb, '["Los Angeles, CA"]'::jsonb, 5, 3.5, 40, 1
FROM users
ON CONFLICT (user_id) DO NOTHING;

-- 5. Enforce ownership going forward.
ALTER TABLE pipeline_runs ALTER COLUMN user_id SET NOT NULL;
ALTER TABLE smb_leads     ALTER COLUMN user_id SET NOT NULL;

-- 6. Tenant-filter indexes.
CREATE INDEX smb_leads_user_id     ON smb_leads(user_id);
CREATE INDEX pipeline_runs_user_id ON pipeline_runs(user_id);

COMMIT;
