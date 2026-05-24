import sys
import os
import asyncio
import re

from fastapi import (
    FastAPI, WebSocket, WebSocketDisconnect, HTTPException,
    UploadFile, File, Form, Depends, Response, Request, Cookie,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from pipeline.db import get_connection, get_lead, get_tier1_leads_for_run
from pipeline.csv_import import import_csv
from pipeline import user_config as user_cfg
from api.db_queries import (
    create_run, update_run, get_runs, get_stats, get_leads_by_run_id,
    get_run_owner,
)
from api.models import (
    RunRecord, StatsResponse, StatusResponse,
    ConfigPayload, TriggerResponse
)
import api.pipeline_runner as runner
from api import auth
from api.auth import get_current_user, get_current_user_ws, LoginRequest, UserResponse


class TriggerRunBody(BaseModel):
    """Optional body for POST /api/runs. Notion credentials travel only
    in this request — they are never stored on the server."""
    notion_api_key: str | None = None
    notion_database_id: str | None = None

app = FastAPI(title="Ne'Source API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=['http://localhost:5173'],
    allow_methods=['*'],
    allow_headers=['*'],
)

def _assert_owns_active_run(user_id: int) -> int:
    """Validate that the in-flight runner.active_run_id belongs to user_id.
    Returns the run_id. Raises 409 if no run active; 404 if active run is
    owned by someone else (don't leak its existence)."""
    rid = runner.active_run_id
    if rid is None:
        raise HTTPException(status_code=409, detail='No run is in progress')
    conn = get_connection()
    try:
        owner = get_run_owner(conn, rid)
    finally:
        conn.close()
    if owner is None or owner != user_id:
        raise HTTPException(status_code=404, detail='No run is in progress')
    return rid


def _get_next_run_at() -> str | None:
    try:
        import subprocess
        result = subprocess.run(['crontab', '-l'], capture_output=True, text=True)
        for line in result.stdout.splitlines():
            if 'pipeline.py' in line and not line.startswith('#'):
                return line.strip()
    except Exception:
        pass
    return None


# ── Auth + health ───────────────────────────────────────────────────────────
# These four are the ONLY /api/* routes that don't require a session cookie.

@app.get('/api/health')
def health():
    """Auth-exempt liveness probe (used by the CI deploy guard).
    Phase 10 swaps the body to {'ok': True, 'active_runs': len(runner.active_runs)}."""
    return {
        'ok': True,
        'active_runs': int(getattr(runner, 'is_running', False)),
    }


@app.post('/api/auth/login', response_model=UserResponse)
def auth_login(req: LoginRequest, request: Request, response: Response):
    user = auth.get_user_by_email(req.email)
    if not user or not auth.verify_password(req.password, user['password_hash']):
        raise HTTPException(status_code=401, detail='Invalid email or password')
    token, _expires = auth.create_session(
        user['id'],
        user_agent=request.headers.get('user-agent'),
    )
    # Opportunistic cleanup of stale rows (cheap; only on login).
    auth.cleanup_expired_sessions()
    response.set_cookie(
        key=auth.COOKIE_NAME,
        value=token,
        max_age=int(auth.SESSION_TTL.total_seconds()),
        httponly=True,
        secure=auth.SECURE_COOKIES,
        samesite='lax',
        path='/',
    )
    return {'id': user['id'], 'email': user['email'], 'is_admin': user['is_admin']}


@app.post('/api/auth/logout', status_code=204)
def auth_logout(
    response: Response,
    nesource_session: str | None = Cookie(default=None),
):
    auth.revoke_session(nesource_session)
    response.delete_cookie(auth.COOKIE_NAME, path='/')


@app.get('/api/auth/me', response_model=UserResponse)
def auth_me(user: dict = Depends(get_current_user)):
    return user


# ── Routes ──────────────────────────────────────────────────────────────────

@app.post('/api/runs', response_model=TriggerResponse)
async def trigger_run(
    body: TriggerRunBody | None = None,
    user: dict = Depends(get_current_user),
):
    if runner.is_running:
        # Phase 10 will allow parallel runs; for now still single-pipeline-at-a-time.
        raise HTTPException(status_code=409, detail='A run is already in progress')
    notion_api_key = body.notion_api_key if body else None
    notion_database_id = body.notion_database_id if body else None
    run_id = await runner.start_run(
        user_id=user['id'],
        notion_api_key=notion_api_key,
        notion_database_id=notion_database_id,
    )
    return TriggerResponse(run_id=run_id)


@app.get('/api/runs', response_model=list[RunRecord])
def list_runs(limit: int = 20, user: dict = Depends(get_current_user)):
    conn = get_connection()
    try:
        return get_runs(conn, user_id=user['id'], limit=limit)
    finally:
        conn.close()


@app.get('/api/runs/{run_id}', response_model=RunRecord)
def get_run(run_id: int, user: dict = Depends(get_current_user)):
    conn = get_connection()
    try:
        rows = get_runs(conn, user_id=user['id'], limit=100)
        for row in rows:
            if row['id'] == run_id:
                return row
        raise HTTPException(status_code=404, detail='Run not found')
    finally:
        conn.close()


@app.get('/api/runs/{run_id}/logs')
def download_run_logs(run_id: int, user: dict = Depends(get_current_user)):
    # Ownership check (run must belong to current user).
    conn = get_connection()
    try:
        owner = get_run_owner(conn, run_id)
    finally:
        conn.close()
    if owner is None or owner != user['id']:
        raise HTTPException(status_code=404, detail='Run not found')

    logs = runner.get_run_logs(run_id)
    if logs is None:
        raise HTTPException(status_code=404, detail='No logs found for this run (logs are kept in memory for the last 10 runs)')

    lines: list[str] = []
    for ev in logs:
        lines.append(_format_log_event(ev))

    filename = f'run-{run_id}.log'
    return PlainTextResponse(
        '\n'.join(lines),
        media_type='text/plain',
        headers={'Content-Disposition': f'attachment; filename="{filename}"'},
    )


def _format_log_event(ev: dict) -> str:
    t = ev.get('type', '?')
    company = ev.get('company', '')
    step = ev.get('step', '')

    if t == 'done':
        return f"Run complete — Inserted: {ev.get('inserted', 0)} | Geo: {ev.get('skipped_geo', 0)} | Dupes: {ev.get('skipped_dupe', 0)}"
    if t == 'error':
        return f"ERROR: {ev.get('message', ev.get('error', '?'))}"
    if t == 'tier_result':
        return f"{company} → {ev.get('tier', '?')} · {ev.get('tier_reason', '')}"
    if t == 'tier_done':
        return f"Tiering complete — {ev.get('kept', 0)} kept, {ev.get('removed', 0)} removed"
    if t == 'tier_start':
        return f"Tiering {ev.get('count', '?')} leads..."
    if t == 'enrich_start':
        return f"Enriching {ev.get('count', '?')} leads..."
    if t == 'enrich_done':
        return f"Enrichment complete — {ev.get('count', ev.get('total', '?'))} leads enriched"
    if t == 'enrich_lead_done':
        sources = ', '.join(ev.get('sources', [])) or 'no sources'
        return f"Enriched {company} ({ev.get('index', '?')}/{ev.get('total', '?')}) — {sources}"
    if t == 'enrich_step_start':
        return f"⟳ {company} → {step}"
    if t == 'enrich_step_done':
        fields = ', '.join(ev.get('fields_filled', []))
        elapsed = ev.get('elapsed', 0)
        cost = ev.get('cost', 0)
        if fields:
            return f"✓ {company} → {step} ({elapsed}s, ${cost:.3f}) — {fields}"
        return f"✓ {company} → {step} ({elapsed}s, ${cost:.3f})"
    if t == 'enrich_step_skip':
        return f"· {company} → {step} — {ev.get('detail', ev.get('reason', ev.get('message', 'skipped')))}"
    if t == 'generate_done':
        return f"Generated email for {company}"
    if t == 'generate_start':
        return f"Generating emails for {ev.get('count', '?')} leads..."
    if t == 'search_start':
        return f"Searching: {ev.get('query', '?')} in {ev.get('city', '?')}"
    if t == 'search_done':
        return f"Search complete — {ev.get('count', '?')} results"
    if t == 'search_batch':
        return f"Batch: +{ev.get('batch_inserted', 0)} inserted, {ev.get('batch_rejected', 0)} rejected"
    if t == 'csv_start':
        return f"CSV import pipeline started"
    if t == 'csv_lead':
        return f"+ {company} — {ev.get('tier', '?')} · {ev.get('industry', 'Unknown')}"
    if t == 'insufficient_funds':
        return f"Insufficient funds — balance: ${ev.get('balance', 0):.2f}, estimated: ${ev.get('estimated_cost', 0):.2f}"
    if t == 'paused':
        return "Run paused"
    if t == 'resumed':
        return "Run resumed"
    if t == 'export_start':
        return f"Notion export starting — {ev.get('count', '?')} leads"
    if t == 'export_lead':
        return f"Exported {company} ({ev.get('index', '?')}/{ev.get('total', '?')})"
    if t == 'export_skip':
        return f"Skipped lead · {ev.get('reason', ev.get('message', ''))}"
    if t == 'export_done':
        return f"Notion export complete — {ev.get('exported', 0)} exported, {ev.get('skipped', 0)} skipped, {ev.get('errors', 0)} errors"
    if t == 'export_error':
        return f"Notion export error: {ev.get('error', ev.get('message', '?'))}"

    # Fallback: dump the event type and any message/detail
    msg = ev.get('message', ev.get('detail', ''))
    return f"[{t}] {company} {msg}".strip()


@app.get('/api/runs/{run_id}/tier1-export')
def export_tier1_leads(run_id: int, user: dict = Depends(get_current_user)):
    leads = get_tier1_leads_for_run(run_id, user_id=user['id'])
    if not leads:
        raise HTTPException(status_code=404, detail='No tiered leads found for this run')

    lines = [
        f'# Outreach Brief — Run #{run_id}',
        '',
    ]
    def _fmt_list(val):
        if isinstance(val, list):
            return ', '.join(str(s) for s in val) if val else '—'
        return str(val) if val else '—'

    def _fmt(val):
        if val is None or val == '':
            return '—'
        return str(val)

    for lead in leads:
        location_parts = [lead.get('address'), lead.get('city'), lead.get('state'), lead.get('zipcode')]
        location = ', '.join(p for p in location_parts if p) or '—'

        lines.extend([
            f'## {lead.get("company") or "Unknown company"}',
            '',
            '### Classification',
            f'- **Tier:** {(lead.get("tier") or "unknown").replace("_", " ").title()}',
            f'- **Tier Reason:** {_fmt(lead.get("tier_reason"))}',
            f'- **Industry:** {_fmt(lead.get("industry"))}',
            f'- **Ownership Type:** {_fmt(lead.get("ownership_type"))}',
            '',
            '### Contact — Owner',
            f'- **Owner Name:** {_fmt(lead.get("owner_name"))}',
            f'- **Owner Email:** {_fmt(lead.get("owner_email"))}',
            f'- **Owner Phone:** {_fmt(lead.get("owner_phone"))}',
            f'- **Owner LinkedIn:** {_fmt(lead.get("owner_linkedin"))}',
            '',
            '### Contact — Company',
            f'- **Email:** {_fmt(lead.get("email"))}',
            f'- **Phone:** {_fmt(lead.get("phone"))}',
            f'- **Website:** {_fmt(lead.get("website"))}',
            '',
            '### Location',
            f'- **Address:** {location}',
            f'- **Latitude:** {_fmt(lead.get("latitude"))}',
            f'- **Longitude:** {_fmt(lead.get("longitude"))}',
            f'- **Distance (mi):** {_fmt(lead.get("distance_miles"))}',
            '',
            '### Company Details',
            f'- **Employee Count:** {_fmt(lead.get("employee_count"))}',
            f'- **Year Established:** {_fmt(lead.get("year_established"))}',
            f'- **Revenue Estimate:** {_fmt(lead.get("revenue_estimate"))}',
            f'- **Rating:** {_fmt(lead.get("rating"))}',
            f'- **Review Count:** {_fmt(lead.get("review_count"))}',
            f'- **Key Staff:** {_fmt_list(lead.get("key_staff"))}',
            '',
            '### Company Summary',
            lead.get('company_description') or f'{lead.get("industry") or "Business"} in {lead.get("city") or "unknown location"}.',
            '',
            '### Services',
            _fmt_list(lead.get('services_offered')),
            '',
            '### Certifications',
            _fmt_list(lead.get('certifications')),
            '',
            '### Reviews',
            _fmt(lead.get('review_summary')),
            '',
            '### Links',
            f'- **Google Maps:** {_fmt(lead.get("google_maps_url"))}',
            f'- **Facebook:** {_fmt(lead.get("facebook_url"))}',
            f'- **Yelp:** {_fmt(lead.get("yelp_url"))}',
            '',
            '### Generated Outreach',
            f'- **Subject:** {_fmt(lead.get("generated_subject"))}',
            '',
            lead.get('generated_email') or '—',
            '',
        ])

    filename = f'leads-run-{run_id}.md'
    return PlainTextResponse(
        '\n'.join(lines),
        media_type='text/markdown',
        headers={'Content-Disposition': f'attachment; filename="{filename}"'},
    )


@app.get('/api/stats', response_model=StatsResponse)
def stats(user: dict = Depends(get_current_user)):
    conn = get_connection()
    try:
        return get_stats(conn, user_id=user['id'])
    finally:
        conn.close()


@app.get('/api/status', response_model=StatusResponse)
def status(user: dict = Depends(get_current_user)):
    """Per-user status view: only surfaces the active run if this user owns it."""
    rid = runner.active_run_id
    next_at = _get_next_run_at()
    if rid is None:
        return StatusResponse(is_running=False, is_paused=False, active_run_id=None, next_run_at=next_at)
    conn = get_connection()
    try:
        owner = get_run_owner(conn, rid)
    finally:
        conn.close()
    if owner != user['id']:
        # Don't leak that someone else has a run going.
        return StatusResponse(is_running=False, is_paused=False, active_run_id=None, next_run_at=next_at)
    return StatusResponse(
        is_running=runner.is_running,
        is_paused=runner.is_paused,
        active_run_id=rid,
        next_run_at=next_at,
    )


@app.post('/api/runs/pause', response_model=StatusResponse)
def pause_run(user: dict = Depends(get_current_user)):
    _assert_owns_active_run(user['id'])
    if not runner.pause_run():
        raise HTTPException(status_code=409, detail='Run is already paused')
    return status(user=user)


@app.post('/api/runs/resume', response_model=StatusResponse)
def resume_run(user: dict = Depends(get_current_user)):
    _assert_owns_active_run(user['id'])
    if not runner.resume_run():
        raise HTTPException(status_code=409, detail='Run is not paused')
    return status(user=user)


@app.get('/api/leads')
def list_leads(limit: int = 50, offset: int = 0, user: dict = Depends(get_current_user)):
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            'SELECT * FROM smb_leads WHERE user_id = %s ORDER BY created_at DESC LIMIT %s OFFSET %s',
            (user['id'], limit, offset)
        )
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        return [_serialize_lead(dict(zip(cols, row))) for row in rows]
    finally:
        cur.close()
        conn.close()


@app.get('/api/leads/{lead_id}')
def get_lead_detail(lead_id: int, user: dict = Depends(get_current_user)):
    lead = get_lead(lead_id, user_id=user['id'])
    if not lead:
        raise HTTPException(status_code=404, detail='Lead not found')
    return _serialize_lead(lead)


@app.get('/api/runs/{run_id}/leads')
def get_run_leads(run_id: int, user: dict = Depends(get_current_user)):
    conn = get_connection()
    try:
        leads = get_leads_by_run_id(conn, run_id, user_id=user['id'])
        return [_serialize_lead(lead) for lead in leads]
    finally:
        conn.close()


def _serialize_lead(lead: dict) -> dict:
    """Convert non-JSON-serializable types (datetime, Decimal) to strings."""
    import datetime
    from decimal import Decimal
    out = {}
    for k, v in lead.items():
        if isinstance(v, datetime.datetime):
            out[k] = v.isoformat()
        elif isinstance(v, Decimal):
            out[k] = float(v)
        else:
            out[k] = v
    return out


@app.get('/api/config')
def get_config(user: dict = Depends(get_current_user)):
    """Return the current user's pipeline config from user_pipeline_config."""
    return user_cfg.get_config(user['id'])


@app.put('/api/config')
def update_config(payload: ConfigPayload, user: dict = Depends(get_current_user)):
    """Upsert the current user's pipeline config. Notion creds are NOT
    accepted here — they travel only in the run-trigger request body and
    are never persisted server-side."""
    return user_cfg.update_config(user['id'], payload.model_dump(exclude_none=True))


# ── CSV Upload ───────────────────────────────────────────────────────────────

@app.post('/api/upload-csv')
async def upload_csv(
    file: UploadFile = File(...),
    notion_api_key: str = Form(default=''),
    notion_database_id: str = Form(default=''),
    user: dict = Depends(get_current_user),
):
    """
    Upload a CSV of leads. Claude maps columns to the DB schema automatically.
    Inserts rows synchronously (tagged with the current user_id), then kicks
    off enrichment + Notion export via WebSocket.

    Notion creds (if exporting) are passed as form fields, held in memory
    for the duration of the run, and NEVER persisted.

    Returns {run_id, inserted, skipped, total, mapping} immediately.
    """
    import logging
    logger = logging.getLogger('uvicorn.error')

    logger.info(f'CSV upload started: {file.filename}')

    if not file.filename or not file.filename.endswith('.csv'):
        raise HTTPException(status_code=400, detail='File must be a .csv')

    content = await file.read()
    logger.info(f'CSV read: {len(content)} bytes')

    if len(content) > 10 * 1024 * 1024:  # 10MB limit
        raise HTTPException(status_code=400, detail='File too large (max 10MB)')

    try:
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(
            None,
            lambda: import_csv(content, user_id=user['id']),
        )
        logger.info(f'CSV import done: inserted={result["inserted"]}, skipped={result["skipped"]}')
    except ValueError as e:
        logger.error(f'CSV import ValueError: {e}')
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.error(f'CSV import error: {e}')
        raise HTTPException(status_code=500, detail=f'Import failed: {e}')

    run_id = None
    if result['lead_ids']:
        # Empty-string form fields → None, so export step skips cleanly.
        run_id = await runner.start_csv_run(
            result['lead_ids'],
            user_id=user['id'],
            notion_api_key=notion_api_key or None,
            notion_database_id=notion_database_id or None,
        )
        logger.info(f'CSV enrichment kicked off: run_id={run_id}')
    else:
        logger.info('CSV import produced no new leads; skipping enrichment run')

    return {
        'run_id': run_id,
        'inserted': result['inserted'],
        'skipped': result['skipped'],
        'total': result['total'],
        'mapping': result['mapping'],
        'message': 'No new leads were inserted from this CSV.' if not result['lead_ids'] else None,
    }


# ── WebSocket ────────────────────────────────────────────────────────────────

@app.websocket('/ws/runs/{run_id}')
async def ws_run(websocket: WebSocket, run_id: int):
    await websocket.accept()

    # Phase 8: same-origin cookie auth on the WS handshake.
    auth_user = await get_current_user_ws(websocket)
    if not auth_user:
        await websocket.close(code=1008)
        return

    # Phase 9: subscriber must OWN this run (or its queue isn't theirs to read).
    # No admin override — strict per-user tenancy.
    conn = get_connection()
    try:
        owner = get_run_owner(conn, run_id)
    finally:
        conn.close()
    if owner is None or owner != auth_user['id']:
        await websocket.close(code=1008)
        return

    queue = runner.active_queues.get(run_id)
    if queue is None:
        await websocket.close(code=1008)
        return

    async def keepalive():
        while True:
            await asyncio.sleep(15)
            try:
                await websocket.send_json({'type': 'ping'})
            except Exception:
                break

    keepalive_task = asyncio.create_task(keepalive())

    try:
        while True:
            event = await queue.get()
            try:
                await websocket.send_json(event)
            except RuntimeError:
                # Client disconnected — stop sending but don't crash
                break
            if event.get('type') in ('done', 'error'):
                break

    except WebSocketDisconnect:
        pass
    finally:
        keepalive_task.cancel()


# ── SPA static files (served only in prod, where ui/dist exists) ────────────
# Must be the LAST mount: it catches anything not matched by /api/* or /ws/*
# above. In dev (no ui/dist), Vite serves the SPA on :5173 and proxies /api;
# the mount is skipped so it does not shadow the dev workflow.

from pathlib import Path
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

_DIST = Path(__file__).resolve().parent.parent / 'ui' / 'dist'


class _SPAStaticFiles(StaticFiles):
    """StaticFiles + SPA fallback: any 404 returns index.html so React
    Router can handle the path client-side (deep links work)."""

    async def get_response(self, path, scope):
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as exc:
            if exc.status_code == 404:
                return FileResponse(self.directory / 'index.html')
            raise


if _DIST.is_dir():
    app.mount('/', _SPAStaticFiles(directory=_DIST, html=True), name='spa')
