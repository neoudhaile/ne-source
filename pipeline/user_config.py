"""Per-user pipeline configuration: search knobs only.

Notion API keys + database IDs are intentionally NOT stored here. They
live in the end user's browser localStorage (or their local agent env)
and arrive in the request body of a run-trigger call. See DEPLOYMENT_PLAN.md
§9 for the rationale.
"""

import json
from typing import Optional

from pipeline.db import get_connection


DEFAULTS: dict = {
    'industries': [],
    'cities': [],
    'min_reviews': 5,
    'min_rating': 3.5,
    'geo_radius_miles': 40,
    'max_leads_per_run': 1,
}


def get_config(user_id: int) -> dict:
    """Return the user's stored config, or DEFAULTS if no row exists yet.

    Does NOT create a row on read — callers should treat a missing row as
    "use defaults" and write via update_config() only on explicit save.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            '''SELECT industries, cities, min_reviews, min_rating,
                      geo_radius_miles, max_leads_per_run
               FROM user_pipeline_config WHERE user_id = %s''',
            (user_id,),
        )
        row = cur.fetchone()
        cur.close()
        if not row:
            return dict(DEFAULTS)
        industries, cities, min_reviews, min_rating, geo_radius_miles, max_leads_per_run = row
        return {
            'industries': list(industries) if industries is not None else [],
            'cities':     list(cities)     if cities     is not None else [],
            'min_reviews':       int(min_reviews),
            'min_rating':        float(min_rating),
            'geo_radius_miles':  int(geo_radius_miles),
            'max_leads_per_run': int(max_leads_per_run),
        }
    finally:
        conn.close()


def update_config(user_id: int, payload: dict) -> dict:
    """Upsert the user's config from `payload`. Unspecified keys keep their
    prior values (or DEFAULTS if no row existed). Returns the new effective
    config."""
    current = get_config(user_id)
    merged = dict(current)
    for k in DEFAULTS:
        if k in payload and payload[k] is not None:
            merged[k] = payload[k]

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            '''INSERT INTO user_pipeline_config
                   (user_id, industries, cities, min_reviews, min_rating,
                    geo_radius_miles, max_leads_per_run, updated_at)
               VALUES (%s, %s::jsonb, %s::jsonb, %s, %s, %s, %s, now())
               ON CONFLICT (user_id) DO UPDATE SET
                   industries        = EXCLUDED.industries,
                   cities            = EXCLUDED.cities,
                   min_reviews       = EXCLUDED.min_reviews,
                   min_rating        = EXCLUDED.min_rating,
                   geo_radius_miles  = EXCLUDED.geo_radius_miles,
                   max_leads_per_run = EXCLUDED.max_leads_per_run,
                   updated_at        = now()''',
            (
                user_id,
                json.dumps(merged['industries']),
                json.dumps(merged['cities']),
                merged['min_reviews'],
                merged['min_rating'],
                merged['geo_radius_miles'],
                merged['max_leads_per_run'],
            ),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()
    return merged
