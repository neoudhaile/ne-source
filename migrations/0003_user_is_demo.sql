-- Demo accounts — users whose pipeline runs go through pipeline/demo_run.py
-- instead of pipeline/run.py. No external API calls, no real cost. Seeded
-- with fabricated lead data by scripts/seed_demo_user.py.

ALTER TABLE users ADD COLUMN IF NOT EXISTS is_demo BOOLEAN NOT NULL DEFAULT false;
