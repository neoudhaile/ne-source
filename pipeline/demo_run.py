"""Mock pipeline for demo accounts (users.is_demo = true).

Emits the same event vocabulary as pipeline/run.py so LiveRunScreen renders
the DAG / feed / leads table with no UI changes. Inserts a handful of
fabricated SoCal SMB leads into smb_leads (tagged with the demo user_id +
run_id) so they show up in the CRM after the run. NO external API calls,
NO orthogonal / x402 / Apollo / Hunter / etc. cost.

Pacing: short sleeps between events so the live screen has time to render
each transition (DAG stage flips, lead-stream rows, FeedCard popping in).
The whole run takes ~25-35s wall-clock.
"""

import random
import time
from typing import Callable

from psycopg2.extras import Json

from pipeline.db import get_connection, insert_lead


# ── Fabricated lead catalog ───────────────────────────────────────────────
# Deterministic-ish: random.choice over the pool each run, but the pool is
# the source of truth. Realistic SoCal SMB names + phone area codes.

_DEMO_LEADS = [
    {
        'company': 'Pacific Crest HVAC',
        'industry': 'HVAC',
        'city': 'Pasadena',
        'state': 'California',
        'address': '1450 N Lake Ave',
        'owner_name': 'Marcus Reyes',
        'owner_email': 'marcus@paccresthvac.com',
        'owner_phone': '+1 (626) 555-0142',
        'company_phone': '+1 (626) 555-0188',
        'company_email': 'info@paccresthvac.com',
        'website': 'paccresthvac.com',
        'rating': 4.8, 'review_count': 214,
        'employee_count': 18, 'revenue_estimate': '$2.4M',
        'year_established': 2011,
        'tier_reason': 'Owner-operated, 12 yrs, 18 staff, family ownership signals.',
    },
    {
        'company': 'Sunbelt Pool Care',
        'industry': 'Pool Service',
        'city': 'Anaheim',
        'state': 'California',
        'address': '2200 S Anaheim Blvd',
        'owner_name': 'Diego Martinez',
        'owner_email': 'diego@sunbeltpoolcare.com',
        'owner_phone': '+1 (714) 555-0207',
        'company_phone': '+1 (714) 555-0200',
        'company_email': 'service@sunbeltpoolcare.com',
        'website': 'sunbeltpoolcare.com',
        'rating': 4.7, 'review_count': 318,
        'employee_count': 24, 'revenue_estimate': '$3.1M',
        'year_established': 2008,
        'tier_reason': '24 employees, $3.1M est, single owner since 2008.',
    },
    {
        'company': 'Avalon Plumbing & Drain',
        'industry': 'Plumbing',
        'city': 'Burbank',
        'state': 'California',
        'address': '801 N Hollywood Way',
        'owner_name': "Tom O'Brien",
        'owner_email': 'tom@avalonplumbingla.com',
        'owner_phone': '+1 (818) 555-0163',
        'company_phone': '+1 (818) 555-0160',
        'company_email': 'info@avalonplumbingla.com',
        'website': 'avalonplumbingla.com',
        'rating': 4.9, 'review_count': 187,
        'employee_count': 14, 'revenue_estimate': '$2.0M',
        'year_established': 2009,
        'tier_reason': 'Re-tier: revenue exceeded threshold after FullEnrich.',
    },
    {
        'company': 'Bay Coast Commercial Cleaning',
        'industry': 'Commercial Cleaning',
        'city': 'Santa Monica',
        'state': 'California',
        'address': '1437 4th St',
        'owner_name': 'Rebecca Walsh',
        'owner_email': 'rebecca@baycoastcleaning.co',
        'owner_phone': '+1 (310) 555-0344',
        'company_phone': '+1 (310) 555-0340',
        'company_email': 'contracts@baycoastcleaning.co',
        'website': 'baycoastcleaning.co',
        'rating': 4.7, 'review_count': 73,
        'employee_count': 22, 'revenue_estimate': '$2.8M',
        'year_established': 2010,
        'tier_reason': 'Owner-op, contract revenue, single LLC.',
    },
    {
        'company': 'Verdant Grounds Landscaping',
        'industry': 'Landscaping',
        'city': 'Riverside',
        'state': 'California',
        'address': '4055 University Ave',
        'owner_name': 'Sarah Chen',
        'owner_email': 'sarah@verdantgrounds.com',
        'owner_phone': '+1 (951) 555-0119',
        'company_phone': '+1 (951) 555-0118',
        'company_email': 'hello@verdantgrounds.com',
        'website': 'verdantgrounds.com',
        'rating': 4.6, 'review_count': 142,
        'employee_count': 11, 'revenue_estimate': '$1.2M',
        'year_established': 2014,
        'tier_reason': 'Mid-size, owner age signal weak, multiple LLC partners.',
    },
]

# Enrichment steps + their per-lead nominal cost (demo only).
_ENRICH_STEPS: list[tuple[str, float, list[str]]] = [
    ('Google Places',        0.04, ['google_maps_url']),
    ('Domain recovery',      0.02, []),
    ('Website scrape',       0.04, ['employee_count', 'year_established']),
    ('Openmart company enrich', 0.08, ['owner_name', 'owner_linkedin']),
    ('Apollo',               0.12, ['owner_email', 'owner_phone']),
    ('Hunter.io',            0.08, []),
    ('Sixtyfour',            0.18, []),
    ('FullEnrich',           0.22, ['revenue_estimate']),
    ('Claude failsafe',      0.04, []),
]

# Each step's source attribution as recorded in enrichment_meta.
_STEP_PROVIDER = {
    'Google Places':            'google_places',
    'Domain recovery':          'domain_recovery',
    'Website scrape':           'scrape',
    'Openmart company enrich':  'openmart',
    'Apollo':                   'apollo',
    'Hunter.io':                'hunter',
    'Sixtyfour':                'sixtyfour',
    'FullEnrich':               'fullenrich',
    'Claude failsafe':          'claude_inferred',
}


def _sleep(seconds: float, wait_if_paused: Callable[[], None] | None) -> None:
    """Sleep `seconds`, but honor pause requests every 0.2s."""
    end = time.monotonic() + seconds
    while True:
        remaining = end - time.monotonic()
        if remaining <= 0:
            return
        if wait_if_paused is not None:
            wait_if_paused()
        time.sleep(min(0.2, remaining))


def _insert_demo_lead(conn, lead: dict, user_id: int, run_id: int) -> int | None:
    """Insert one fabricated lead, tagged with the demo user + run."""
    row = {
        'company': lead['company'],
        'owner_name': None,  # filled by mock enrich step
        'company_email': None,
        'company_phone': lead['company_phone'],
        'address': lead['address'],
        'city': lead['city'],
        'state': lead['state'],
        'zipcode': None,
        'website': lead['website'],
        'company_linkedin': None,
        'industry': lead['industry'],
        'google_place_id': f"demo-{user_id}-{run_id}-{random.randint(1_000_000, 9_999_999)}",
        'rating': lead['rating'],
        'review_count': lead['review_count'],
        'ownership_type': 'PRIVATE',
        'distance_miles': round(random.uniform(2.0, 15.0), 1),
        'latitude': None,
        'longitude': None,
        'openmart_id': None,
        'run_id': run_id,
        'user_id': user_id,
        'owner_email': None,
        'owner_phone': None,
        'owner_linkedin': None,
        'employee_count': None,
        'key_staff': None,
        'year_established': None,
        'services_offered': None,
        'company_description': None,
        'revenue_estimate': None,
        'certifications': None,
        'review_summary': None,
        'facebook_url': None,
        'yelp_url': None,
        'google_maps_url': None,
        'enrichment_meta': Json({}),
        'status': 'pending',
        'source': 'demo',
        'raw_data': Json({}),
    }
    return insert_lead(conn, row)


def _apply_step(conn, lead_id: int, step_name: str, target_fields: list[str], demo_data: dict) -> dict:
    """Update the lead with the step's target field values + record source
    attribution in enrichment_meta. Returns the field_values that were set."""
    provider = _STEP_PROVIDER.get(step_name, 'demo')
    values: dict = {}
    meta_updates: dict = {}
    for field in target_fields:
        v = demo_data.get(field)
        if v is None:
            continue
        values[field] = v
        meta_updates[field] = {'source': provider}
    if not values:
        return {}
    cur = conn.cursor()
    try:
        # Merge enrichment_meta JSONB rather than overwrite.
        set_clauses = [f"{k} = %s" for k in values] + [
            "enrichment_meta = COALESCE(enrichment_meta, '{}'::jsonb) || %s::jsonb"
        ]
        params = list(values.values()) + [_jsonable(meta_updates), lead_id]
        cur.execute(
            f"UPDATE smb_leads SET {', '.join(set_clauses)} WHERE id = %s",
            params,
        )
        conn.commit()
    finally:
        cur.close()
    # Return string-rendered values (matches real pipeline event shape).
    return {k: (str(v) if v is not None else None) for k, v in values.items()}


def _jsonable(meta: dict) -> str:
    """Serialize a JSON-compatible dict the same way psycopg2 wants the
    jsonb concatenation operator's right-hand side (i.e. a JSON-string)."""
    import json
    return json.dumps(meta)


# ── Public entry point ────────────────────────────────────────────────────

def demo_run_pipeline(
    *,
    user_id: int,
    emit: Callable[[dict], None],
    run_id: int,
    wait_if_paused: Callable[[], None] | None = None,
    notion_api_key: str | None = None,  # noqa: ARG001 — accepted for signature parity
    notion_database_id: str | None = None,  # noqa: ARG001
    sleep_scale: float = 1.0,
):
    """Drop-in replacement for pipeline.run.run_pipeline for demo accounts.

    Emits the same event types in the same order, sleeps between steps so
    the LiveRunScreen has time to animate, and inserts a handful of demo
    leads tagged with this run_id. NO external API calls.
    """
    # Pick 3-5 leads from the pool for this run.
    pool = _DEMO_LEADS.copy()
    random.shuffle(pool)
    picked = pool[:random.randint(3, 5)]

    industries = sorted({l['industry'] for l in picked})
    cities = sorted({l['city'] for l in picked})
    total_queries = len(industries) * len(cities)

    emit({
        'type': 'start',
        'industries': industries,
        'cities': cities,
        'total_queries': total_queries,
    })
    _sleep(0.4 * sleep_scale, wait_if_paused)

    conn = get_connection()
    try:
        # ── Source / search stage ─────────────────────────────────────────
        inserted_ids: list[int] = []
        inserted_records: list[tuple[int, dict]] = []
        query_idx = 0
        for industry in industries:
            for city in cities:
                query_idx += 1
                emit({'type': 'search', 'query': industry, 'city': city,
                      'index': query_idx, 'total': total_queries})
                _sleep(0.3 * sleep_scale, wait_if_paused)

                in_query = [l for l in picked if l['industry'] == industry and l['city'] == city]
                emit({'type': 'results', 'query': industry, 'city': city,
                      'count': len(in_query) + random.randint(0, 4)})
                _sleep(0.2 * sleep_scale, wait_if_paused)
                emit({'type': 'geo', 'query': industry, 'city': city})
                _sleep(0.2 * sleep_scale, wait_if_paused)

                for lead in in_query:
                    lid = _insert_demo_lead(conn, lead, user_id, run_id)
                    if lid is None:
                        continue
                    inserted_ids.append(lid)
                    inserted_records.append((lid, lead))
                    emit({
                        'type': 'insert',
                        'lead_id': lid,
                        'company': lead['company'],
                        'industry': industry,
                        'city': city,
                        'distance_miles': round(random.uniform(2.0, 15.0), 1),
                        'ownership_type': 'PRIVATE',
                    })
                    _sleep(0.4 * sleep_scale, wait_if_paused)

                emit({
                    'type': 'progress',
                    'query': industry,
                    'city': city,
                    'index': query_idx,
                    'total': total_queries,
                    'inserted_so_far': len(inserted_ids),
                    'skipped_geo_so_far': 0,
                    'skipped_dupe_so_far': 0,
                    'batch_inserted': len(in_query),
                    'batch_rejected': 0,
                })
                _sleep(0.3 * sleep_scale, wait_if_paused)

        # ── Tier stage ────────────────────────────────────────────────────
        emit({'type': 'tier_start', 'count': len(inserted_records)})
        _sleep(0.5 * sleep_scale, wait_if_paused)
        # All demo leads tier_1 or tier_2 with a small split.
        tier_choices = ['tier_1', 'tier_1', 'tier_2']
        kept = 0
        for lid, lead in inserted_records:
            tier = random.choice(tier_choices)
            emit({
                'type': 'tier_lead',
                'lead_id': lid,
                'company': lead['company'],
                'tier': tier,
                'tier_reason': lead['tier_reason'],
                'decision_source': 'demo',
            })
            cur = conn.cursor()
            try:
                cur.execute(
                    'UPDATE smb_leads SET tier = %s, tier_reason = %s WHERE id = %s',
                    (tier, lead['tier_reason'], lid),
                )
                conn.commit()
            finally:
                cur.close()
            kept += 1
            _sleep(0.4 * sleep_scale, wait_if_paused)
        emit({'type': 'tier_done', 'kept': kept, 'removed': 0, 'metrics': {}})
        _sleep(0.4 * sleep_scale, wait_if_paused)

        # ── Enrich stage ──────────────────────────────────────────────────
        emit({'type': 'enrich_start', 'count': len(inserted_records)})
        _sleep(0.3 * sleep_scale, wait_if_paused)

        total_cost = 0.0
        for idx, (lid, lead) in enumerate(inserted_records, start=1):
            for step_name, cost, target_fields in _ENRICH_STEPS:
                emit({
                    'type': 'enrich_step_start',
                    'lead_id': lid,
                    'company': lead['company'],
                    'step': step_name,
                })
                _sleep(0.2 * sleep_scale, wait_if_paused)
                # ~25% chance to "skip" a step that produces no fields.
                will_fill = target_fields and random.random() > 0.15
                if will_fill:
                    fields_filled = list(target_fields)
                    field_values = _apply_step(conn, lid, step_name, fields_filled, lead)
                    field_sources = {k: _STEP_PROVIDER.get(step_name, 'demo') for k in field_values}
                    emit({
                        'type': 'enrich_step_done',
                        'lead_id': lid,
                        'company': lead['company'],
                        'step': step_name,
                        'cost': cost,
                        'elapsed': round(random.uniform(0.4, 1.8), 1),
                        'fields_filled': fields_filled,
                        'field_values': field_values,
                        'field_sources': field_sources,
                        'detail': None,
                    })
                    total_cost += cost
                else:
                    emit({
                        'type': 'enrich_step_skip',
                        'lead_id': lid,
                        'company': lead['company'],
                        'step': step_name,
                        'cost': 0.0,
                        'elapsed': round(random.uniform(0.1, 0.4), 1),
                        'fields_filled': [],
                        'detail': 'No new fields produced.',
                    })
                _sleep(0.25 * sleep_scale, wait_if_paused)

            emit({
                'type': 'enrich_lead',
                'index': idx,
                'total': len(inserted_records),
                'lead_id': lid,
                'company': lead['company'],
                'sources': list({_STEP_PROVIDER[s[0]] for s in _ENRICH_STEPS if s[2]}),
            })
            _sleep(0.3 * sleep_scale, wait_if_paused)

        emit({'type': 'enrich_done', 'count': len(inserted_records)})
        _sleep(0.4 * sleep_scale, wait_if_paused)

        # ── Export stage ──────────────────────────────────────────────────
        emit({'type': 'export_start', 'count': len(inserted_records)})
        _sleep(0.3 * sleep_scale, wait_if_paused)
        for idx, (lid, lead) in enumerate(inserted_records, start=1):
            emit({
                'type': 'export_lead',
                'lead_id': lid,
                'company': lead['company'],
                'index': idx,
                'total': len(inserted_records),
            })
            _sleep(0.3 * sleep_scale, wait_if_paused)
        emit({
            'type': 'export_done',
            'exported': len(inserted_records),
            'skipped': 0,
            'errors': 0,
        })
        _sleep(0.3 * sleep_scale, wait_if_paused)

        # ── Done ──────────────────────────────────────────────────────────
        # Total leads in DB for this user — counted after the inserts.
        from pipeline.db import count_leads
        total_leads = count_leads(conn)
        emit({
            'type': 'done',
            'inserted': len(inserted_records),
            'skipped_geo': 0,
            'skipped_dupe': 0,
            'total_leads': total_leads,
            'cost': round(total_cost, 3),
        })
    finally:
        conn.close()
