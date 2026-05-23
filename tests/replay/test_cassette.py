"""Tests for the record/replay cassette harness (Phase 2 scaffold).

These exercise the cassette mechanics with fake seam functions only — no
network, no provider APIs.
"""
import json
from dataclasses import dataclass, field
from unittest.mock import MagicMock

import pytest

from tests.replay.cassette import (
    Cassette,
    ReplayedError,
    _call_key,
    _claude_wrapper,
    _json_wrapper,
    cassette,
)


def test_cassette_round_trips_dataclass_return_value(tmp_path):
    """A seam whose return value is a dataclass survives the JSON round-trip:
    asdict on record, factory(**dict) on replay."""

    @dataclass
    class Result:
        url: str | None = None
        confidence: str = 'none'
        extras: list = field(default_factory=list)

    path = tmp_path / 'lead.json'

    def real_fn(company):
        return Result(url='https://x.com', confidence='verified', extras=['a'])

    rec = Cassette('record', path)
    wrapped = _json_wrapper(rec, 'seam.fn', real_fn, Result(), result_factory=Result)
    out = wrapped('Acme')
    assert isinstance(out, Result) and out.url == 'https://x.com'
    rec.save()

    rep = Cassette('replay', path)
    wrapped_replay = _json_wrapper(rep, 'seam.fn', None, Result(), result_factory=Result)
    out2 = wrapped_replay('Acme')
    assert isinstance(out2, Result)
    assert out2.url == 'https://x.com'
    assert out2.confidence == 'verified'
    assert out2.extras == ['a']


def test_call_key_is_stable_and_ignores_timeout():
    a = _call_key('seam', ('hunter', '/x'), {'query': {'domain': 'a.com'}, 'timeout': 35})
    b = _call_key('seam', ('hunter', '/x'), {'query': {'domain': 'a.com'}, 'timeout': 9})
    c = _call_key('seam', ('hunter', '/x'), {'query': {'domain': 'b.com'}, 'timeout': 35})
    assert a == b  # timeout is excluded from the key
    assert a != c  # different args -> different key


def test_call_key_ignores_dict_order():
    a = _call_key('s', (), {'body': {'x': 1, 'y': 2}})
    b = _call_key('s', (), {'body': {'y': 2, 'x': 1}})
    assert a == b


def test_record_then_replay_round_trip(tmp_path):
    path = tmp_path / 'lead.json'
    calls = []

    def fake_real(api, path_arg, query=None, timeout=30):
        calls.append((api, path_arg))
        return {'emails': [{'value': 'a@b.com'}]}

    rec = Cassette('record', path)
    wrapped = _json_wrapper(rec, 'seam.fn', fake_real, {})
    out = wrapped('hunter', '/v2/domain-search', query={'domain': 'b.com'}, timeout=35)
    assert out == {'emails': [{'value': 'a@b.com'}]}
    assert len(calls) == 1
    rec.save()
    assert path.exists()

    # Replay must not call the real function.
    rep = Cassette('replay', path)

    def boom(*a, **k):
        raise AssertionError('real fn called during replay')

    wrapped_replay = _json_wrapper(rep, 'seam.fn', boom, {})
    out2 = wrapped_replay('hunter', '/v2/domain-search', query={'domain': 'b.com'}, timeout=35)
    assert out2 == {'emails': [{'value': 'a@b.com'}]}
    assert len(calls) == 1  # unchanged
    assert rep.misses == []


def test_replay_miss_returns_empty_and_is_flagged(tmp_path):
    path = tmp_path / 'lead.json'
    Cassette('record', path).save()  # empty cassette

    rep = Cassette('replay', path)
    wrapped = _json_wrapper(rep, 'seam.fn', None, {})
    out = wrapped('hunter', '/v2/domain-search', query={'domain': 'unseen.com'})
    assert out == {}
    assert len(rep.misses) == 1
    assert rep.misses[0]['seam'] == 'seam.fn'


def test_replay_miss_empty_is_a_fresh_copy(tmp_path):
    path = tmp_path / 'lead.json'
    Cassette('record', path).save()
    rep = Cassette('replay', path)
    wrapped = _json_wrapper(rep, 'seam.fn', None, [])
    first = wrapped('x')
    first.append('mutated')
    second = wrapped('y')
    assert second == []  # the shared empty default was not corrupted


def test_recorded_exception_replays_as_raise(tmp_path):
    path = tmp_path / 'lead.json'

    def fake_raises(place_id):
        raise RuntimeError('404 place not found')

    rec = Cassette('record', path)
    wrapped = _json_wrapper(rec, 'seam.places', fake_raises, {})
    with pytest.raises(RuntimeError):
        wrapped('BENCH_x')
    rec.save()

    rep = Cassette('replay', path)
    wrapped_replay = _json_wrapper(rep, 'seam.places', None, {})
    with pytest.raises(ReplayedError):
        wrapped_replay('BENCH_x')


def test_tuple_seam_round_trips_as_tuple(tmp_path):
    path = tmp_path / 'lead.json'

    def fake_recover(**kwargs):
        return ('https://x.com', 'openmart', [])

    rec = Cassette('record', path)
    wrapped = _json_wrapper(rec, 'seam.recover', fake_recover, (None, None, []), tuple)
    wrapped(company='X')
    rec.save()

    rep = Cassette('replay', path)
    wrapped_replay = _json_wrapper(rep, 'seam.recover', None, (None, None, []), tuple)
    out = wrapped_replay(company='X')
    assert isinstance(out, tuple)
    url, provider, rejected = out  # must unpack like the real return
    assert (url, provider, rejected) == ('https://x.com', 'openmart', [])


def test_claude_wrapper_round_trip(tmp_path):
    path = tmp_path / 'lead.json'

    real_resp = MagicMock()
    real_resp.content = [MagicMock(text='{"owner_name": "Jane"}')]
    real_resp.usage = MagicMock(input_tokens=120, output_tokens=40)

    rec = Cassette('record', path)
    rw = _claude_wrapper(rec, 'claude', lambda **k: real_resp)
    got = rw(model='m', max_tokens=800, messages=[{'role': 'user', 'content': 'hi'}])
    assert got.content[0].text == '{"owner_name": "Jane"}'
    rec.save()

    rep = Cassette('replay', path)
    rw2 = _claude_wrapper(rep, 'claude', None)
    got2 = rw2(model='m', max_tokens=800, messages=[{'role': 'user', 'content': 'hi'}])
    assert got2.content[0].text == '{"owner_name": "Jane"}'
    assert got2.usage.input_tokens == 120
    assert rep.misses == []


def test_claude_miss_returns_parseable_empty_json(tmp_path):
    path = tmp_path / 'lead.json'
    Cassette('record', path).save()
    rep = Cassette('replay', path)
    rw = _claude_wrapper(rep, 'claude', None)
    got = rw(model='m', max_tokens=10, messages=[{'role': 'user', 'content': 'x'}])
    assert json.loads(got.content[0].text) == {}  # parseable, empty
    assert len(rep.misses) == 1


def test_cassette_context_patches_and_restores_seams(tmp_path):
    import pipeline.enrichment as enrichment

    path = tmp_path / 'c.json'
    path.write_text('{}')
    original = enrichment._provider_get_json
    with cassette('replay', path) as cass:
        assert enrichment._provider_get_json is not original  # patched
        assert cass.mode == 'replay'
    assert enrichment._provider_get_json is original  # restored on exit


def test_invalid_mode_rejected(tmp_path):
    with pytest.raises(ValueError):
        Cassette('playback', tmp_path / 'x.json')
