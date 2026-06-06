"""Per-run state for the FastAPI process.

Phase 10 refactor: up to NESOURCE_MAX_CONCURRENT_RUNS pipelines run in
parallel inside this single uvicorn worker. Each run owns its own pause
event + WebSocket queue inside the `active_runs` dict (keyed by run_id).
The pre-Phase-10 module globals (is_running, pause_event, active_emit,
active_queues, active_run_id) are gone — derived from `active_runs` now.
"""

import asyncio
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from pipeline.run import run_pipeline, run_csv_pipeline
from pipeline.demo_run import demo_run_pipeline
from pipeline.db import get_connection, set_leads_run_id
from api.db_queries import create_run, update_run


MAX_CONCURRENT = int(os.getenv('NESOURCE_MAX_CONCURRENT_RUNS', '3'))
executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT)


class ConcurrencyLimitError(Exception):
    """Raised by start_run / start_csv_run when MAX_CONCURRENT is hit."""


# Per-run state. Entry shape:
#   {
#     'user_id':     int,
#     'started_at':  datetime,            (UTC)
#     'is_paused':   bool,
#     'pause_event': threading.Event,     (cleared = paused)
#     'queue':       asyncio.Queue,       (WS event stream)
#     'emit':        Callable[[dict], None],
#   }
active_runs: dict[int, dict] = {}


# ── per-run log storage (in-memory, last N runs across all users) ───────────
MAX_STORED_RUNS = 10
run_logs: dict[int, list[dict]] = {}
_run_log_order: list[int] = []


def _store_event(run_id: int, event: dict):
    if run_id not in run_logs:
        run_logs[run_id] = []
        _run_log_order.append(run_id)
        while len(_run_log_order) > MAX_STORED_RUNS:
            old = _run_log_order.pop(0)
            run_logs.pop(old, None)
    run_logs[run_id].append(event)


def get_run_logs(run_id: int) -> list[dict] | None:
    return run_logs.get(run_id)


# ── pause/resume ────────────────────────────────────────────────────────────

def _make_wait_if_paused(run_id: int):
    """Returns the closure passed into pipeline.run. Polls the run's own
    pause event; returns immediately once cleared (resumed) or the run is
    no longer active."""
    def _wait():
        while True:
            entry = active_runs.get(run_id)
            if entry is None:
                return  # Run finished while paused — no-op out
            if entry['pause_event'].is_set():
                return  # Resumed
            time.sleep(0.2)
    return _wait


def pause_run(run_id: int) -> bool:
    entry = active_runs.get(run_id)
    if entry is None or entry['is_paused']:
        return False
    entry['is_paused'] = True
    entry['pause_event'].clear()
    entry['emit']({'type': 'paused'})
    return True


def resume_run(run_id: int) -> bool:
    entry = active_runs.get(run_id)
    if entry is None or not entry['is_paused']:
        return False
    entry['is_paused'] = False
    entry['pause_event'].set()
    entry['emit']({'type': 'resumed'})
    return True


# ── start_run / start_csv_run ───────────────────────────────────────────────

def _register_run(
    run_id: int,
    user_id: int,
    loop: asyncio.AbstractEventLoop,
    run_result: dict,
) -> tuple[asyncio.Queue, threading.Event]:
    """Build the active_runs entry + return the queue / pause event used by
    the caller's _run task."""
    queue: asyncio.Queue = asyncio.Queue()
    pause_event = threading.Event()
    pause_event.set()  # default not-paused

    def emit(event):
        event['run_id'] = run_id
        _store_event(run_id, event)
        if event.get('type') == 'done':
            run_result.update(event)
        loop.call_soon_threadsafe(queue.put_nowait, event)

    active_runs[run_id] = {
        'user_id':     user_id,
        'started_at':  datetime.now(timezone.utc),
        'is_paused':   False,
        'pause_event': pause_event,
        'queue':       queue,
        'emit':        emit,
    }
    return queue, pause_event


async def start_run(
    user_id: int,
    is_demo: bool = False,
    notion_api_key: str | None = None,
    notion_database_id: str | None = None,
) -> int:
    if len(active_runs) >= MAX_CONCURRENT:
        raise ConcurrencyLimitError(
            f'Concurrent-run cap reached ({MAX_CONCURRENT}). Try again once a run finishes.'
        )

    conn = get_connection()
    run_id = create_run(conn, user_id)
    conn.close()

    loop = asyncio.get_running_loop()
    run_result: dict = {}
    queue, _pause_event = _register_run(run_id, user_id, loop, run_result)
    emit = active_runs[run_id]['emit']

    async def _run():
        try:
            if is_demo:
                # Demo users get the mock pipeline — no external API calls,
                # no real cost. Inserts a small batch of fabricated leads
                # tagged with this user_id + run_id so they show in the CRM.
                await loop.run_in_executor(
                    executor,
                    lambda: demo_run_pipeline(
                        user_id=user_id,
                        emit=emit,
                        run_id=run_id,
                        wait_if_paused=_make_wait_if_paused(run_id),
                    ),
                )
            else:
                await loop.run_in_executor(
                    executor,
                    lambda: run_pipeline(
                        user_id=user_id,
                        emit=emit,
                        run_id=run_id,
                        wait_if_paused=_make_wait_if_paused(run_id),
                        notion_api_key=notion_api_key,
                        notion_database_id=notion_database_id,
                    ),
                )
            conn2 = get_connection()
            update_run(conn2, run_id,
                       status='completed',
                       finished_at=datetime.now(timezone.utc),
                       inserted=run_result.get('inserted', 0),
                       skipped_geo=run_result.get('skipped_geo', 0),
                       skipped_dupe=run_result.get('skipped_dupe', 0),
                       total_leads=run_result.get('total_leads'))
            conn2.close()
        except Exception as e:
            conn2 = get_connection()
            update_run(conn2, run_id,
                       status='failed',
                       finished_at=datetime.now(timezone.utc),
                       error_message=str(e))
            conn2.close()
            loop.call_soon_threadsafe(
                queue.put_nowait,
                {'type': 'error', 'run_id': run_id, 'message': str(e)},
            )
        finally:
            active_runs.pop(run_id, None)

    asyncio.create_task(_run())
    return run_id


async def start_csv_run(
    lead_ids: list[int],
    user_id: int,
    notion_api_key: str | None = None,
    notion_database_id: str | None = None,
) -> int:
    if len(active_runs) >= MAX_CONCURRENT:
        raise ConcurrencyLimitError(
            f'Concurrent-run cap reached ({MAX_CONCURRENT}). Try again once a run finishes.'
        )

    conn = get_connection()
    run_id = create_run(conn, user_id)
    set_leads_run_id(conn, lead_ids, run_id)
    conn.close()

    loop = asyncio.get_running_loop()
    run_result: dict = {}
    queue, _pause_event = _register_run(run_id, user_id, loop, run_result)
    emit = active_runs[run_id]['emit']

    async def _run():
        try:
            await loop.run_in_executor(
                executor,
                lambda: run_csv_pipeline(
                    lead_ids,
                    user_id=user_id,
                    emit=emit,
                    run_id=run_id,
                    wait_if_paused=_make_wait_if_paused(run_id),
                    notion_api_key=notion_api_key,
                    notion_database_id=notion_database_id,
                ),
            )
            conn2 = get_connection()
            update_run(conn2, run_id,
                       status='completed',
                       finished_at=datetime.now(timezone.utc),
                       inserted=run_result.get('inserted', 0),
                       skipped_geo=0,
                       skipped_dupe=0,
                       total_leads=run_result.get('total_leads'))
            conn2.close()
        except Exception as e:
            conn2 = get_connection()
            update_run(conn2, run_id,
                       status='failed',
                       finished_at=datetime.now(timezone.utc),
                       error_message=str(e))
            conn2.close()
            loop.call_soon_threadsafe(
                queue.put_nowait,
                {'type': 'error', 'run_id': run_id, 'message': str(e)},
            )
        finally:
            active_runs.pop(run_id, None)

    asyncio.create_task(_run())
    return run_id
