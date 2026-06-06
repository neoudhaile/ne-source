"""Create or refresh a demo user with fabricated lead + run data.

Usage:
    venv/bin/python scripts/seed_demo_user.py \\
        --email demo@nesource.app --password 'demoaccess' \\
        --reset      # optional: nuke this user's existing leads + runs first

The created user has is_admin=false, is_demo=true. Their pipeline runs go
through pipeline/demo_run.py (no real API calls — see migration 0003).

This script is idempotent on the user row (upserts via email) but appends
leads + runs on every invocation unless --reset is passed.
"""
import argparse
import os
import random
import sys
from datetime import datetime, timedelta, timezone

from psycopg2.extras import Json

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from api.auth import hash_password
from pipeline.db import get_connection, insert_lead
from pipeline.demo_run import _DEMO_LEADS

# Industries used to round out the seed beyond the demo_run pool.
_EXTRA_LEADS = [
    {
        'company': 'Foothill Dental Group',
        'industry': 'Dental Practice', 'city': 'Glendale', 'state': 'California',
        'address': '500 N Brand Blvd',
        'owner_name': 'Dr. Amir Hassan',
        'owner_email': 'a.hassan@foothilldental.com',
        'owner_phone': '+1 (818) 555-0291',
        'company_phone': '+1 (818) 555-0290',
        'company_email': 'office@foothilldental.com',
        'website': 'foothilldentalgroup.com',
        'rating': 4.8, 'review_count': 96,
        'employee_count': 9, 'revenue_estimate': '$1.6M',
        'year_established': 2013,
        'tier_reason': '3 partners, professional services overhead.',
    },
    {
        'company': 'SoCal Electric Co.',
        'industry': 'Electrical', 'city': 'Torrance', 'state': 'California',
        'address': '21800 Hawthorne Blvd',
        'owner_name': 'Daniel Kim',
        'owner_email': 'daniel@socalelectric.us',
        'owner_phone': '+1 (310) 555-0612',
        'company_phone': '+1 (310) 555-0610',
        'company_email': 'info@socalelectric.us',
        'website': 'socalelectric.us',
        'rating': 4.9, 'review_count': 92,
        'employee_count': 28, 'revenue_estimate': '$4.2M',
        'year_established': 2003,
        'tier_reason': 'Solid C&I revenue, owner age 58, succession candidate.',
    },
    {
        'company': 'Mission Hills Roofing',
        'industry': 'Roofing', 'city': 'El Segundo', 'state': 'California',
        'address': '420 Main St',
        'owner_name': 'Jennifer Park',
        'owner_email': 'jen@missionhillsroofing.com',
        'owner_phone': '+1 (310) 555-0721',
        'company_phone': '+1 (310) 555-0720',
        'company_email': 'info@missionhillsroofing.com',
        'website': 'missionhillsroofing.com',
        'rating': 4.4, 'review_count': 67,
        'employee_count': 13, 'revenue_estimate': '$1.5M',
        'year_established': 2015,
        'tier_reason': 'Within band, lower rating drag.',
    },
    {
        'company': 'Pacific Pest Solutions',
        'industry': 'Pest Control', 'city': 'Irvine', 'state': 'California',
        'address': '17891 Cartwright Rd',
        'owner_name': 'Carla Mendez',
        'owner_email': 'c.mendez@pacificpestsoc.com',
        'owner_phone': '+1 (949) 555-0509',
        'company_phone': '+1 (949) 555-0500',
        'company_email': 'service@pacificpestsoc.com',
        'website': 'pacificpestsoc.com',
        'rating': 4.6, 'review_count': 124,
        'employee_count': 16, 'revenue_estimate': '$1.9M',
        'year_established': 2012,
        'tier_reason': 'Discovered franchisee, not owner-op.',
    },
    {
        'company': 'Costa Auto Repair',
        'industry': 'Auto Repair', 'city': 'Long Beach', 'state': 'California',
        'address': '3100 E 7th St',
        'owner_name': 'Ricky Tran',
        'owner_email': 'ricky@costaautorepairlb.com',
        'owner_phone': '+1 (562) 555-0411',
        'company_phone': '+1 (562) 555-0410',
        'company_email': 'info@costaautorepairlb.com',
        'website': 'costaautorepairlb.com',
        'rating': 4.5, 'review_count': 58,
        'employee_count': 4, 'revenue_estimate': '$420K',
        'year_established': 2017,
        'tier_reason': 'Below revenue floor, single bay shop.',
    },
]

ALL_TEMPLATES = list(_DEMO_LEADS) + _EXTRA_LEADS


def upsert_demo_user(conn, email: str, password: str) -> int:
    cur = conn.cursor()
    try:
        cur.execute(
            '''INSERT INTO users (email, password_hash, is_admin, is_demo)
               VALUES (%s, %s, false, true)
               ON CONFLICT (email) DO UPDATE
                 SET password_hash = EXCLUDED.password_hash,
                     is_demo = true
               RETURNING id, (xmax = 0) AS inserted''',
            (email, hash_password(password)),
        )
        user_id, inserted = cur.fetchone()
        conn.commit()
        return user_id, inserted
    finally:
        cur.close()


def reset_user_data(conn, user_id: int) -> tuple[int, int]:
    cur = conn.cursor()
    try:
        cur.execute('DELETE FROM smb_leads WHERE user_id = %s', (user_id,))
        leads = cur.rowcount
        cur.execute('DELETE FROM pipeline_runs WHERE user_id = %s', (user_id,))
        runs = cur.rowcount
        conn.commit()
        return leads, runs
    finally:
        cur.close()


def fabricate_leads(conn, user_id: int, count: int = 40) -> list[int]:
    """Insert `count` leads sampled from the templates with randomized
    google_place_id + run_id NULL (these are pre-existing leads, not part
    of any one run)."""
    ids: list[int] = []
    for i in range(count):
        tpl = random.choice(ALL_TEMPLATES)
        tier = random.choice(['tier_1', 'tier_1', 'tier_2', 'tier_2', 'tier_3'])
        # Pre-fill some enrichment to make Lead detail look populated.
        meta = {
            'owner_name':     {'source': 'openmart'},
            'owner_email':    {'source': random.choice(['hunter', 'apollo', 'openmart'])},
            'owner_phone':    {'source': random.choice(['apollo', 'sixtyfour'])},
            'owner_linkedin': {'source': 'apollo'},
            'revenue_estimate': {'source': 'fullenrich'},
            'employee_count': {'source': 'google_places'},
            'year_established': {'source': 'scrape'},
        }
        row = {
            'company': tpl['company'],
            'owner_name': tpl['owner_name'],
            'company_email': tpl['company_email'],
            'company_phone': tpl['company_phone'],
            'address': tpl['address'],
            'city': tpl['city'],
            'state': tpl['state'],
            'zipcode': None,
            'website': tpl['website'],
            'company_linkedin': None,
            'industry': tpl['industry'],
            'google_place_id': f"demo-{user_id}-seed-{random.randint(10_000_000, 99_999_999)}",
            'rating': tpl['rating'],
            'review_count': tpl['review_count'] + random.randint(-10, 10),
            'ownership_type': 'PRIVATE',
            'distance_miles': round(random.uniform(2.0, 22.0), 1),
            'latitude': None,
            'longitude': None,
            'openmart_id': None,
            'run_id': None,
            'user_id': user_id,
            'owner_email': tpl['owner_email'],
            'owner_phone': tpl['owner_phone'],
            'owner_linkedin': f"https://linkedin.com/in/demo-{random.randint(1000, 9999)}",
            'employee_count': tpl['employee_count'] + random.randint(-3, 3),
            'key_staff': None,
            'year_established': tpl['year_established'],
            'services_offered': None,
            'company_description': None,
            'revenue_estimate': tpl['revenue_estimate'],
            'certifications': None,
            'review_summary': None,
            'facebook_url': None,
            'yelp_url': None,
            'google_maps_url': f"https://maps.google.com/?cid=demo-{random.randint(10**14, 10**15)}",
            'enrichment_meta': Json(meta),
            'status': 'pending',
            'source': 'demo_seed',
            'raw_data': Json({}),
        }
        lid = insert_lead(conn, row)
        if lid is not None:
            # Update tier (insert_lead doesn't take tier).
            cur = conn.cursor()
            try:
                cur.execute(
                    'UPDATE smb_leads SET tier = %s, tier_reason = %s WHERE id = %s',
                    (tier, tpl['tier_reason'], lid),
                )
                conn.commit()
            finally:
                cur.close()
            ids.append(lid)
        # Progress dot every 10.
        if i and i % 10 == 0:
            print(f'  ... inserted {i} leads')
    return ids


def fabricate_runs(conn, user_id: int, count: int = 10):
    """Insert `count` completed runs spread over the last 60 days."""
    cur = conn.cursor()
    now = datetime.now(timezone.utc)
    try:
        for i in range(count):
            days_ago = random.randint(1, 60)
            started = now - timedelta(days=days_ago, minutes=random.randint(0, 1440))
            duration_min = random.randint(8, 25)
            finished = started + timedelta(minutes=duration_min)
            inserted = random.randint(8, 35)
            total = inserted + random.randint(0, 8)
            cost = round(inserted * random.uniform(0.30, 0.55), 2)
            status = 'completed' if random.random() > 0.1 else 'failed'
            error_msg = None if status == 'completed' else 'Apollo 429 mid-batch'
            cur.execute(
                '''INSERT INTO pipeline_runs
                   (user_id, started_at, finished_at, status, inserted,
                    skipped_geo, skipped_dupe, total_leads, error_message,
                    triggered_by, cost)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)''',
                (user_id, started, finished, status, inserted,
                 random.randint(0, 12), random.randint(0, 5), total, error_msg,
                 'demo_seed', cost),
            )
        conn.commit()
    finally:
        cur.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--email', default='demo@nesource.app')
    ap.add_argument('--password', default='demoaccess')
    ap.add_argument('--reset', action='store_true',
                    help='Clear existing leads + runs for this user first.')
    ap.add_argument('--leads', type=int, default=40,
                    help='How many fabricated leads to insert (default 40).')
    ap.add_argument('--runs', type=int, default=10,
                    help='How many fabricated past runs to insert (default 10).')
    ap.add_argument('--seed', type=int, default=None,
                    help='Random seed for reproducible runs (default: time).')
    args = ap.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    if len(args.password) < 8:
        sys.exit('Password must be at least 8 characters.')

    conn = get_connection()
    try:
        user_id, inserted_user = upsert_demo_user(conn, args.email.strip().lower(), args.password)
        print(f'Demo user {args.email} {"created" if inserted_user else "updated"} (id={user_id})')

        if args.reset:
            leads_del, runs_del = reset_user_data(conn, user_id)
            print(f'  reset: deleted {leads_del} leads, {runs_del} runs')

        print(f'Seeding {args.leads} leads...')
        lead_ids = fabricate_leads(conn, user_id, args.leads)
        print(f'  inserted {len(lead_ids)} leads')

        print(f'Seeding {args.runs} runs...')
        fabricate_runs(conn, user_id, args.runs)
        print(f'  inserted {args.runs} runs')
    finally:
        conn.close()

    print('Done. Login with:')
    print(f'  email:    {args.email}')
    print(f'  password: {args.password}')


if __name__ == '__main__':
    main()
