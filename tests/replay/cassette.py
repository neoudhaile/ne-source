"""Record/replay harness for the enrichment waterfall — test scaffold only.

This module never ships and never runs in production. It exists so the
company-identity iteration loop can exercise the *real* ``enrich_lead``
waterfall without hitting paid provider APIs:

* **record mode** — every wrapped seam calls the real function and stores the
  result (or the exception it raised) in a JSON cassette, one file per lead.
* **replay mode** — every wrapped seam returns the recorded result for a
  matching call and never makes a live call. A call with no recorded match
  returns an empty result (the shape a provider returns when it has no data)
  and is appended to ``Cassette.misses`` so the caller knows the replay is not
  fully faithful and can re-record.

The seams are wrapped *below* the company-identity guard, so the guard logic
re-runs fresh on every replay — that is what makes free, deterministic
iteration on the guard possible.

Seams wrapped:

* guard-bearing — ``enrichment._provider_get_json`` (Hunter),
  ``enrichment._provider_post_json`` (Apollo, Sixtyfour),
  ``openmart.enrich_company`` (Openmart),
  ``fullenrich.enrich_person`` (FullEnrich)
* context — ``enrichment.find_place`` / ``get_place_details`` /
  ``scrape_site_pages`` / ``scrape_url``,
  ``google_search.find_company_website_with_provider``,
  ``enrichment.claude.messages.create``

These cover every outbound network call on the ``enrich_lead`` path.
"""
from __future__ import annotations

import copy
import hashlib
import json
import threading
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, is_dataclass
from pathlib import Path
from unittest.mock import MagicMock, patch


class ReplayedError(RuntimeError):
    """Raised in replay mode for a seam call that raised when it was recorded."""


def _canonical(obj) -> str:
    """Order-independent JSON text for hashing call arguments."""
    return json.dumps(obj, sort_keys=True, default=str)


def _call_key(seam: str, args: tuple, kwargs: dict) -> str:
    """Stable cache key for one seam call.

    ``timeout`` is excluded — it never affects the response payload and may
    drift between runs. Dict key order does not matter (``sort_keys``).
    """
    stable_kwargs = {k: v for k, v in kwargs.items() if k != 'timeout'}
    digest = hashlib.sha256(
        _canonical([seam, list(args), stable_kwargs]).encode()
    ).hexdigest()[:24]
    return f'{seam}:{digest}'


def _fake_claude_response(text: str, input_tokens: int, output_tokens: int):
    """Rebuild the shape ``enrichment.py`` reads off an Anthropic response."""
    response = MagicMock()
    response.content = [MagicMock(text=text)]
    response.usage = MagicMock(input_tokens=input_tokens, output_tokens=output_tokens)
    return response


class Cassette:
    """One lead's recorded provider responses, keyed by call signature."""

    def __init__(self, mode: str, path):
        if mode not in ('record', 'replay'):
            raise ValueError(f"mode must be 'record' or 'replay', got {mode!r}")
        self.mode = mode
        self.path = Path(path)
        self.misses: list[dict] = []
        self._lock = threading.Lock()
        if mode == 'replay':
            if self.path.exists():
                self.data = json.loads(self.path.read_text())
            else:
                self.data = {}
                print(f'[cassette] WARNING: replay cassette not found: {self.path}')
        else:
            self.data = {}

    def store(self, key: str, kind: str, value) -> None:
        """Record one seam outcome. Thread-safe (Stage 4 runs in parallel)."""
        with self._lock:
            self.data[key] = {'kind': kind, 'value': value}

    def lookup(self, key: str):
        with self._lock:
            return self.data.get(key)

    def note_miss(self, key: str, seam: str) -> None:
        with self._lock:
            self.misses.append({'seam': seam, 'key': key})

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(
            json.dumps(self.data, indent=2, sort_keys=True, default=str) + '\n'
        )


def _json_wrapper(
    cass: Cassette,
    seam: str,
    real_fn,
    empty,
    replay_transform=None,
    *,
    result_factory=None,
):
    """Wrap a seam that returns / accepts JSON-serializable data.

    ``result_factory`` (e.g. a dataclass constructor) makes dataclass returns
    survive the JSON round-trip: on record the value is serialized via
    ``asdict``; on replay the recorded dict is reconstructed via
    ``result_factory(**value)``.
    """

    def wrapper(*args, **kwargs):
        key = _call_key(seam, args, kwargs)
        if cass.mode == 'record':
            try:
                result = real_fn(*args, **kwargs)
            except Exception as exc:  # record the failure so replay matches it
                cass.store(key, 'exception', repr(exc))
                raise
            if result_factory is not None and is_dataclass(result):
                cass.store(key, 'result', asdict(result))
            else:
                cass.store(key, 'result', result)
            return result
        entry = cass.lookup(key)
        if entry is None:
            cass.note_miss(key, seam)
            return copy.deepcopy(empty)
        if entry['kind'] == 'exception':
            raise ReplayedError(entry['value'])
        value = copy.deepcopy(entry['value'])
        if result_factory is not None and isinstance(value, dict):
            return result_factory(**value)
        return replay_transform(value) if replay_transform else value

    return wrapper


def _claude_wrapper(cass: Cassette, seam: str, real_create):
    """Wrap ``claude.messages.create`` — the result is an SDK object, not JSON."""

    def wrapper(*args, **kwargs):
        key = _call_key(seam, args, kwargs)
        if cass.mode == 'record':
            response = real_create(*args, **kwargs)
            text = response.content[0].text if response.content else ''
            usage = getattr(response, 'usage', None)
            cass.store(key, 'claude', {
                'text': text,
                'input_tokens': getattr(usage, 'input_tokens', 0) or 0,
                'output_tokens': getattr(usage, 'output_tokens', 0) or 0,
            })
            return response
        entry = cass.lookup(key)
        if entry is None:
            cass.note_miss(key, seam)
            # '{}' parses as empty JSON — the enrichment steps json.loads() this.
            return _fake_claude_response('{}', 0, 0)
        value = entry['value']
        return _fake_claude_response(
            value.get('text', '{}'),
            value.get('input_tokens', 0),
            value.get('output_tokens', 0),
        )

    return wrapper


@contextmanager
def cassette(mode: str, path):
    """Patch every enrichment provider/context seam for record or replay.

    Usage::

        with cassette('replay', 'tests/replay/cassettes/lead.json') as cass:
            enrich_lead(lead_id, emit=emit)
        print(cass.misses)
    """
    cass = Cassette(mode, path)

    import pipeline.enrichment as enrichment
    import pipeline.fullenrich as fullenrich
    import pipeline.google_search as google_search
    import pipeline.openmart as openmart

    # (module, attr, empty-on-miss, replay-transform, result_factory)
    json_seams = [
        (enrichment, '_provider_get_json', {}, None, None),
        (enrichment, '_provider_post_json', {}, None, None),
        (enrichment, 'find_place', None, None, None),
        (enrichment, 'get_place_details', {}, None, None),
        (enrichment, 'scrape_site_pages', [], None, None),
        (enrichment, 'scrape_url', {}, None, None),
        (openmart, 'enrich_company', {}, None, None),
        (fullenrich, 'enrich_person', {}, None, None),
        (google_search, 'find_company_website_with_provider',
         google_search.DomainRecoveryResult(), None, google_search.DomainRecoveryResult),
    ]

    with ExitStack() as stack:
        for module, attr, empty, transform, factory in json_seams:
            seam = f'{module.__name__}.{attr}'
            real_fn = getattr(module, attr)
            wrapper = _json_wrapper(
                cass, seam, real_fn, empty, transform,
                result_factory=factory,
            )
            stack.enter_context(patch.object(module, attr, wrapper))

        claude_seam = 'pipeline.enrichment.claude.messages.create'
        real_create = enrichment.claude.messages.create
        stack.enter_context(patch.object(
            enrichment.claude.messages, 'create',
            _claude_wrapper(cass, claude_seam, real_create),
        ))

        try:
            yield cass
        finally:
            if mode == 'record':
                cass.save()
