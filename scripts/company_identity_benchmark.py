"""Company-identity benchmark — scores whether enrichment data provably
belongs to the input company.

This is a dev/test scaffold. It runs the *real* ``enrich_lead`` waterfall in
memory (no DB, no Notion) under the record/replay cassette harness, then scores
each lead against ``tests/fixtures/wrong_company_expected.json``:

* a ``wrong_company_case`` PASSes when no forbidden wrong-company marker
  survives in the enriched record;
* a ``correct_control`` PASSes when every ``must_not_lose`` field is retained.

It adds a company-identity dimension the owner-contact benchmark does not
measure: per-lead coherence (does the enriched evidence's vocabulary overlap
the lead's own company name?) and the Phase-3 ``company_match`` diagnostics.

Exit code is 0 only when every case PASSes, every control PASSes, and the
replay had no cassette misses — so the iteration loop can gate on it.

Usage::

    python scripts/company_identity_benchmark.py \\
      --csv tests/fixtures/wrong_company_regression.csv \\
      --manifest tests/fixtures/wrong_company_expected.json \\
      --mode replay --label company-identity-iter
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pipeline.enrichment as enrichment
from pipeline.enrichment import _company_tokens, _domain_from_website
from scripts.owner_contact_benchmark import (
    _lead_dicts,
    _load_subset,
    _merge_update,
    _slug,
    _write_metrics,
)
from tests.replay.cassette import cassette

CASSETTE_DIR = ROOT / 'tests' / 'replay' / 'cassettes'
DEFAULT_CSV = ROOT / 'tests' / 'fixtures' / 'wrong_company_regression.csv'
DEFAULT_MANIFEST = ROOT / 'tests' / 'fixtures' / 'wrong_company_expected.json'
DEFAULT_OUTPUT_DIR = ROOT / 'docs' / 'superpowers' / 'plans' / 'benchmarks'

# Enriched fields scanned for forbidden wrong-company substrings.
SCANNED_FIELDS = (
    'website', 'company_description', 'services_offered', 'company_email',
    'company_phone', 'owner_name', 'owner_email', 'owner_phone',
    'owner_linkedin', 'key_staff', 'certifications', 'revenue_estimate',
    'review_summary', 'facebook_url', 'yelp_url',
)
# Fields whose enriched text is pooled as company-identity evidence.
EVIDENCE_FIELDS = ('company_description', 'services_offered', 'website')
# Snapshot of enriched fields included per lead for the iteration loop.
SNAPSHOT_FIELDS = (
    'website', 'owner_name', 'owner_email', 'owner_phone', 'owner_linkedin',
    'company_description', 'services_offered', 'employee_count',
    'revenue_estimate', 'year_established', 'key_staff', 'company_phone',
)


def _as_text(value) -> str:
    if value is None:
        return ''
    if isinstance(value, (list, tuple)):
        return ' '.join(_as_text(item) for item in value)
    return str(value)


# ── In-memory enrichment under a per-lead cassette ──────────────────────────

def _run_lead(lead_copy: dict, mode: str, cassette_path: Path) -> tuple[dict, list, list]:
    """Enrich one lead in memory under a cassette. Returns (final_lead,
    events, cassette_misses)."""
    lead_id = lead_copy['id']
    store = {lead_id: dict(lead_copy)}
    events: list[dict] = []

    def fake_get_lead(target_id):
        record = store.get(target_id)
        return dict(record) if record else None

    def fake_update_lead(target_id, fields):
        if target_id in store:
            _merge_update(store[target_id], fields)

    original = (
        enrichment.get_lead,
        enrichment.update_lead,
        enrichment.get_lead_by_google_place_id,
    )
    enrichment.get_lead = fake_get_lead
    enrichment.update_lead = fake_update_lead
    enrichment.get_lead_by_google_place_id = lambda _place_id: None
    enrichment.reset_x402_flag()
    try:
        with cassette(mode, cassette_path) as cass:
            enrichment.enrich_lead(lead_id, emit=events.append)
        misses = list(cass.misses)
    finally:
        (
            enrichment.get_lead,
            enrichment.update_lead,
            enrichment.get_lead_by_google_place_id,
        ) = original
    return store[lead_id], events, misses


# ── Scoring ─────────────────────────────────────────────────────────────────

def _collect_company_match(events: list[dict]) -> list[dict]:
    """Flatten every Phase-3 company_match diagnostic out of the step events."""
    diagnostics = []
    for event in events:
        for diag in (event.get('company_match') or []):
            diagnostics.append({'step': event.get('step'), **diag})
    return diagnostics


def _forbidden_hits(lead: dict, forbidden: dict) -> list[dict]:
    """Every (field, substring) where a forbidden wrong-company marker appears."""
    substrings = [s.lower() for s in (forbidden.get('forbidden_substrings') or []) if s]
    hits = []
    for field in SCANNED_FIELDS:
        text = _as_text(lead.get(field))
        if not text:
            continue
        lowered = text.lower()
        for substring in substrings:
            if substring in lowered:
                hits.append({
                    'field': field,
                    'substring': substring,
                    'value': text[:200],
                })
    return hits


def _coherence(lead: dict, lead_tokens: set, company_match: list[dict]) -> dict:
    """Pool the enriched evidence's vocabulary and measure overlap with the
    lead's own company tokens. A lead with org evidence but zero overlap is
    enriched against a different company."""
    evidence_tokens: set[str] = set()
    for field in EVIDENCE_FIELDS:
        value = lead.get(field)
        if not value:
            continue
        if field == 'website':
            evidence_tokens |= _company_tokens(_domain_from_website(value))
        else:
            evidence_tokens |= _company_tokens(_as_text(value))
    for diag in company_match:
        evidence_tokens |= _company_tokens(diag.get('returned_company'))
    overlap = sorted(lead_tokens & evidence_tokens)
    has_evidence = bool(evidence_tokens)
    return {
        'lead_tokens': sorted(lead_tokens),
        'evidence_token_count': len(evidence_tokens),
        'overlap': overlap,
        'overlap_count': len(overlap),
        # Coherent = some overlap, or there was no org evidence to judge.
        'coherent': bool(overlap) or not has_evidence,
    }


def _description_field(lead: dict, lead_tokens: set) -> dict:
    """Per-field coherence for company_description — the one enriched field
    whose prose reliably names the company it describes."""
    value = lead.get('company_description')
    text = _as_text(value)
    if not text:
        return {
            'field': 'company_description',
            'value': None,
            'overlap': [],
            'coherent': True,
            'why': 'company_description is empty — nothing to judge.',
        }
    overlap = sorted(lead_tokens & _company_tokens(text))
    coherent = bool(overlap)
    if coherent:
        why = f"company_description shares {overlap} with the lead company."
    else:
        why = (
            f"company_description has zero token overlap with the lead company "
            f"{sorted(lead_tokens)} — it describes a different company."
        )
    return {
        'field': 'company_description',
        'value': text[:240],
        'overlap': overlap,
        'coherent': coherent,
        'why': why,
    }


def _score_lead(lead: dict, manifest_entry: dict, events: list[dict]) -> dict:
    """Score one enriched lead against its manifest entry."""
    expectation = manifest_entry['expectation']
    lead_tokens = set(manifest_entry.get('correct_company_tokens') or [])
    if not lead_tokens:
        lead_tokens = _company_tokens(lead.get('company'))

    company_match = _collect_company_match(events)
    forbidden = manifest_entry.get('forbidden_enrichment') or {}
    hits = _forbidden_hits(lead, forbidden)

    employee_count = lead.get('employee_count')
    ceiling = forbidden.get('employee_count_max')
    employee_violation = (
        ceiling is not None
        and isinstance(employee_count, (int, float))
        and employee_count > ceiling
    )

    coherence = _coherence(lead, lead_tokens, company_match)
    fields = [_description_field(lead, lead_tokens)]

    snapshot = {field: lead.get(field) for field in SNAPSHOT_FIELDS}

    result = {
        'company': lead.get('company'),
        'expectation': expectation,
        'forbidden_hits': hits,
        'employee_count': employee_count,
        'employee_count_violation': bool(employee_violation),
        'coherence': coherence,
        'fields': fields,
        'company_match': company_match,
        'enriched_snapshot': snapshot,
    }

    if expectation == 'wrong_company_case':
        verdict_pass = not hits and not employee_violation
        if verdict_pass:
            result['why'] = (
                'No forbidden wrong-company marker survived — the waterfall '
                'rejected the wrong company.'
            )
        else:
            reasons = []
            for hit in hits:
                reasons.append(f"{hit['field']} contains {hit['substring']!r}")
            if employee_violation:
                reasons.append(
                    f"employee_count {employee_count} exceeds ceiling {ceiling}"
                )
            injectors = sorted({
                f"{d['step']}→{d.get('returned_domain') or d.get('returned_company')}"
                for d in company_match
                if d.get('token_overlap') == 0 and not d.get('domain_match')
            })
            if injectors:
                reasons.append('wrong-company seam(s): ' + ', '.join(injectors))
            result['why'] = '; '.join(reasons)
    else:  # correct_control
        must_not_lose = manifest_entry.get('must_not_lose') or []
        missing = [
            field for field in must_not_lose
            if lead.get(field) in (None, '', [], {})
        ]
        result['must_not_lose'] = must_not_lose
        result['must_not_lose_missing'] = missing
        verdict_pass = not missing
        if verdict_pass:
            result['why'] = (
                f'All must_not_lose fields retained: {must_not_lose}.'
            )
        else:
            result['why'] = (
                f'Lost must_not_lose field(s): {missing} — the guard is '
                f'over-rejecting correct enrichment.'
            )

    result['verdict'] = 'PASS' if verdict_pass else 'FAIL'
    return result


# ── Driver ──────────────────────────────────────────────────────────────────

def run_benchmark(args: argparse.Namespace) -> dict:
    headers, rows = _load_subset(args.csv, args.limit)
    leads, mapping = _lead_dicts(headers, rows, args.label)
    if not leads:
        raise ValueError('No importable leads in the fixture CSV')

    manifest = json.loads(Path(args.manifest).read_text())
    manifest_by_company = {entry['company']: entry for entry in manifest['leads']}

    timestamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    run_id = f'company-identity-{args.mode}-{timestamp}'

    lead_results = []
    all_misses: list[dict] = []
    for index, lead in enumerate(leads, start=1):
        company = lead.get('company')
        manifest_entry = manifest_by_company.get(company)
        if manifest_entry is None:
            raise ValueError(f'Lead {company!r} has no manifest entry')

        lead_copy = dict(lead)
        lead_copy['id'] = index
        lead_copy['run_id'] = None
        # Stable, label-independent place id: the cassette key embeds
        # google_place_id, so a cassette recorded under one --label must
        # replay under any other (the SOP loop uses a different label).
        lead_copy['google_place_id'] = f'BENCH_CI_{_slug(company)}'
        cassette_path = CASSETTE_DIR / f'{_slug(company)}.json'

        final_lead, events, misses = _run_lead(lead_copy, args.mode, cassette_path)
        for miss in misses:
            all_misses.append({'company': company, **miss})

        scored = _score_lead(final_lead, manifest_entry, events)
        scored['cassette'] = str(cassette_path.relative_to(ROOT))
        scored['cassette_miss_count'] = len(misses)
        lead_results.append(scored)

        if args.verbose:
            print(f"[{scored['verdict']}] {company}: {scored['why']}")

    cases = [r for r in lead_results if r['expectation'] == 'wrong_company_case']
    controls = [r for r in lead_results if r['expectation'] == 'correct_control']
    cases_fail = [r for r in cases if r['verdict'] == 'FAIL']
    controls_fail = [r for r in controls if r['verdict'] == 'FAIL']

    summary = {
        'cases_total': len(cases),
        'cases_pass': len(cases) - len(cases_fail),
        'cases_fail': len(cases_fail),
        'controls_total': len(controls),
        'controls_pass': len(controls) - len(controls_fail),
        'controls_fail': len(controls_fail),
        'cassette_miss_count': len(all_misses),
        'all_pass': (
            not cases_fail and not controls_fail and not all_misses
        ),
    }

    metrics = {
        'run_id': run_id,
        'captured_at': datetime.now(timezone.utc).isoformat(),
        'label': args.label,
        'mode': args.mode,
        'csv': str(args.csv),
        'manifest': str(args.manifest),
        'mapping': mapping,
        'summary': summary,
        'cassette_misses': all_misses,
        'leads': lead_results,
    }
    path = _write_metrics(metrics, args.output_dir, args.label)
    metrics['output_path'] = str(path)
    return metrics


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--csv', type=Path, default=DEFAULT_CSV)
    parser.add_argument('--manifest', type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument('--mode', choices=('record', 'replay'), default='replay',
                        help='record calls real provider APIs (paid); '
                             'replay serves recorded cassettes (free).')
    parser.add_argument('--label', default='company-identity')
    parser.add_argument('--output-dir', type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument('--limit', type=int, default=0,
                        help='0 = all rows.')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args()

    metrics = run_benchmark(args)
    summary = metrics['summary']
    print(json.dumps({
        'run_id': metrics['run_id'],
        'mode': metrics['mode'],
        'output_path': metrics['output_path'],
        'summary': summary,
        'verdicts': [
            {'company': r['company'], 'expectation': r['expectation'],
             'verdict': r['verdict'], 'why': r['why']}
            for r in metrics['leads']
        ],
        'cassette_misses': metrics['cassette_misses'],
    }, indent=2))

    if not summary['all_pass']:
        print('\nFAIL — see verdicts above '
              '(cases must reject wrong data, controls must keep correct data, '
              'no cassette misses).')
        return 1
    print('\nPASS — all cases reject the wrong company, all controls retained.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
