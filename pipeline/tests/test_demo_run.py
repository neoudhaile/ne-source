"""Tests for the demo pipeline runner.

Verifies the event-stream shape without actually touching the database.
DB calls are patched at the module boundary; the test only cares that the
emitted events match what LiveRunScreen consumes.
"""

from unittest.mock import MagicMock, patch

from pipeline import demo_run


def _captured_run(sleep_scale: float = 0.0001):
    """Run demo_run_pipeline with all DB I/O patched, returning the
    captured emit() call list."""
    events: list[dict] = []
    fake_lead_ids = iter(range(1001, 1100))

    def fake_emit(ev):
        events.append(ev)

    fake_conn = MagicMock()
    fake_cur = MagicMock()
    fake_conn.cursor.return_value = fake_cur

    with patch.object(demo_run, 'get_connection', return_value=fake_conn), \
         patch.object(demo_run, 'insert_lead', side_effect=lambda conn, row: next(fake_lead_ids)), \
         patch('pipeline.db.count_leads', return_value=42):
        demo_run.demo_run_pipeline(
            user_id=99,
            emit=fake_emit,
            run_id=500,
            wait_if_paused=None,
            sleep_scale=sleep_scale,
        )
    return events


def _types(events):
    return [e['type'] for e in events]


def test_demo_run_emits_full_event_sequence():
    events = _captured_run()
    types = _types(events)

    # Required stages, in order.
    assert types[0] == 'start'
    assert 'tier_start' in types
    assert 'tier_done' in types
    assert 'enrich_start' in types
    assert 'enrich_done' in types
    assert 'export_start' in types
    assert 'export_done' in types
    assert types[-1] == 'done'

    # Stages appear in pipeline order, never regress.
    order = ['start', 'tier_start', 'tier_done', 'enrich_start', 'enrich_done',
             'export_start', 'export_done', 'done']
    indices = [types.index(t) for t in order]
    assert indices == sorted(indices), f'Stage events out of order: {indices}'


def test_demo_run_inserts_3_to_5_leads():
    events = _captured_run()
    insert_count = sum(1 for e in events if e['type'] == 'insert')
    assert 3 <= insert_count <= 5


def test_demo_run_emits_tier_lead_for_every_inserted_lead():
    events = _captured_run()
    inserts = [e for e in events if e['type'] == 'insert']
    tier_leads = [e for e in events if e['type'] == 'tier_lead']
    assert len(tier_leads) == len(inserts)


def test_demo_run_emits_enrich_step_done_for_every_step_per_lead():
    events = _captured_run()
    insert_count = sum(1 for e in events if e['type'] == 'insert')
    step_events = [e for e in events
                   if e['type'] in ('enrich_step_done', 'enrich_step_skip')]
    # 9 enrichment steps per lead.
    assert len(step_events) == insert_count * 9


def test_demo_run_done_event_carries_inserted_total_and_cost():
    events = _captured_run()
    done = events[-1]
    assert done['type'] == 'done'
    insert_count = sum(1 for e in events if e['type'] == 'insert')
    assert done['inserted'] == insert_count
    assert done['skipped_geo'] == 0
    assert done['skipped_dupe'] == 0
    assert done['cost'] >= 0


def test_demo_run_attaches_run_id_via_runner_emit_wrapper():
    """demo_run_pipeline itself doesn't add run_id — the api/pipeline_runner
    emit wrapper does. This test just confirms demo_run doesn't accidentally
    overwrite it (events should NOT include run_id key from demo_run)."""
    events = _captured_run()
    for ev in events:
        assert 'run_id' not in ev, f'demo_run set run_id on {ev["type"]} — should be added by runner emit wrapper'
