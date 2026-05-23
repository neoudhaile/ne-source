"""Create or update the first admin user.

Usage:
    venv/bin/python scripts/seed_admin.py --email <email> --password <password>

Idempotent: if the email already exists, updates the password hash and
keeps is_admin=true. Used once at Phase 8 deploy time and again only if
you need to rotate the admin password without going through the UI.
"""
import argparse
import os
import sys

# Ensure imports work whether run from repo root or the scripts/ dir.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from api.auth import hash_password
from pipeline.db import get_connection


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--email', required=True, help='Admin login email')
    ap.add_argument('--password', required=True, help='Plaintext password (>= 8 chars)')
    args = ap.parse_args()

    email = args.email.strip().lower()
    if not email or '@' not in email:
        sys.exit(f'Invalid email: {args.email!r}')
    if len(args.password) < 8:
        sys.exit('Password must be at least 8 characters.')

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            '''INSERT INTO users (email, password_hash, is_admin)
               VALUES (%s, %s, true)
               ON CONFLICT (email) DO UPDATE
                 SET password_hash = EXCLUDED.password_hash, is_admin = true
               RETURNING id, (xmax = 0) AS inserted''',
            (email, hash_password(args.password)),
        )
        user_id, inserted = cur.fetchone()
        conn.commit()
        cur.close()
    finally:
        conn.close()

    action = 'created' if inserted else 'updated'
    print(f'Admin {email} {action} (id={user_id})')


if __name__ == '__main__':
    main()
