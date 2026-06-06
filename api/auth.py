"""Per-user authentication: bcrypt password hashes + DB-backed sessions.

Same-origin design: an opaque random session token is set as an HTTP-only
cookie; each request looks the token up in the `sessions` table. No JWT,
so revocation ("log out everywhere") is a single DELETE.

Phase 8 of the deployment plan.
"""

import os
import secrets
from datetime import datetime, timedelta, timezone
from typing import Optional

import bcrypt
from fastapi import Cookie, HTTPException, WebSocket
from pydantic import BaseModel

from pipeline.db import get_connection


COOKIE_NAME = 'nesource_session'
SESSION_TTL = timedelta(days=14)

# Secure=true cookies require HTTPS. Default true (prod via Caddy). Set
# NESOURCE_SECURE_COOKIES=false in local dev .env if testing auth on http.
SECURE_COOKIES = os.getenv('NESOURCE_SECURE_COOKIES', 'true').lower() != 'false'

# bcrypt has a 72-byte password limit; truncate defensively. (Passlib used
# to be a nicer wrapper, but passlib 1.7.4's bcrypt backend mis-detects
# the bcrypt>=4 wrapper-bug check and crashes on init. Using bcrypt direct.)
_BCRYPT_ROUNDS = int(os.getenv('NESOURCE_BCRYPT_ROUNDS', '12'))
_MAX_PW_BYTES = 72


# ── Pydantic models ────────────────────────────────────────────────────────

class LoginRequest(BaseModel):
    email: str
    password: str


class UserResponse(BaseModel):
    id: int
    email: str
    is_admin: bool
    is_demo: bool = False


# ── Password hashing ───────────────────────────────────────────────────────

def hash_password(plaintext: str) -> str:
    pw = plaintext.encode('utf-8')[:_MAX_PW_BYTES]
    return bcrypt.hashpw(pw, bcrypt.gensalt(rounds=_BCRYPT_ROUNDS)).decode('utf-8')


def verify_password(plaintext: str, hashed: str) -> bool:
    if not hashed:
        return False
    try:
        pw = plaintext.encode('utf-8')[:_MAX_PW_BYTES]
        return bcrypt.checkpw(pw, hashed.encode('utf-8'))
    except Exception:
        return False


# ── User lookup ────────────────────────────────────────────────────────────

def get_user_by_email(email: str) -> Optional[dict]:
    if not email:
        return None
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            'SELECT id, email, password_hash, is_admin, is_demo FROM users WHERE email = %s',
            (email.strip().lower(),),
        )
        row = cur.fetchone()
        cur.close()
        if not row:
            return None
        return {
            'id': row[0], 'email': row[1], 'password_hash': row[2],
            'is_admin': row[3], 'is_demo': row[4],
        }
    finally:
        conn.close()


# ── Session lifecycle ──────────────────────────────────────────────────────

def create_session(user_id: int, user_agent: Optional[str] = None) -> tuple[str, datetime]:
    token = secrets.token_hex(32)  # 64-char hex
    expires = datetime.now(timezone.utc) + SESSION_TTL
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            'INSERT INTO sessions (token, user_id, expires_at, user_agent) '
            'VALUES (%s, %s, %s, %s)',
            (token, user_id, expires, user_agent),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()
    return token, expires


def revoke_session(token: Optional[str]) -> None:
    if not token:
        return
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute('DELETE FROM sessions WHERE token = %s', (token,))
        conn.commit()
        cur.close()
    finally:
        conn.close()


def cleanup_expired_sessions() -> int:
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute('DELETE FROM sessions WHERE expires_at < now()')
        deleted = cur.rowcount
        conn.commit()
        cur.close()
        return deleted
    finally:
        conn.close()


def get_user_from_token(token: Optional[str]) -> Optional[dict]:
    if not token:
        return None
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            '''SELECT u.id, u.email, u.is_admin, u.is_demo
               FROM sessions s
               JOIN users u ON u.id = s.user_id
               WHERE s.token = %s AND s.expires_at > now()''',
            (token,),
        )
        row = cur.fetchone()
        cur.close()
        if not row:
            return None
        return {'id': row[0], 'email': row[1], 'is_admin': row[2], 'is_demo': row[3]}
    finally:
        conn.close()


# ── FastAPI dependencies ───────────────────────────────────────────────────

def get_current_user(
    nesource_session: Optional[str] = Cookie(default=None),
) -> dict:
    """Raise 401 unless the request carries a valid session cookie."""
    user = get_user_from_token(nesource_session)
    if not user:
        raise HTTPException(status_code=401, detail='Not authenticated')
    return user


async def get_current_user_ws(websocket: WebSocket) -> Optional[dict]:
    """WebSocket handshake auth: returns user dict or None if no/invalid
    cookie. The caller is responsible for closing the socket if None."""
    token = websocket.cookies.get(COOKIE_NAME)
    return get_user_from_token(token)
