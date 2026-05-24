"""Export enriched leads to a Notion database via the REST API.

Phase 9: Notion API key + database ID are NOT stored on the server. They
are passed explicitly into ``export_leads_to_notion`` from the API layer,
which sources them from the run-trigger request body (which in turn comes
from the end user's browser localStorage or their local agent's env).
Pipeline holds them in memory for one run only; they are never logged or
persisted.
"""

import json
import re

import requests

from pipeline.db import get_leads_by_ids


NOTION_API_URL = 'https://api.notion.com/v1/pages'
NOTION_BLOCKS_URL = 'https://api.notion.com/v1/blocks'
NOTION_VERSION = '2022-06-28'
NOTION_TIMEOUT_SECONDS = 15
VALID_TIERS = {'tier_1', 'tier_2', 'tier_3'}
CALL_LOG_FORMAT_HINT = 'Format: YYYY-MM-DD — Disposition — One-line summary'

OWNER_TITLE_SEPARATOR = ' — '  # em-dash with surrounding spaces; matches enrichment output
OWNER_SOURCE_FIELDS = ('owner_name', 'owner_email', 'owner_phone', 'owner_linkedin')
NON_TRUTHFUL_OWNER_EMAIL_SOURCES = {'company_fallback', 'claude_inferred', 'csv_import'}
BACKGROUND_EMPTY = '_No background available._'


def _truncate(value, limit: int = 2000) -> str:
    text = str(value or '').strip()
    return text[:limit]


def _notion_headers(api_key: str) -> dict:
    """Return auth headers for the Notion API for one specific API key."""
    return {
        'Authorization': f'Bearer {api_key.strip()}',
        'Content-Type': 'application/json',
        'Notion-Version': NOTION_VERSION,
    }


def is_viable_lead(lead: dict) -> bool:
    """
    Determine if a lead should be exported to Notion.
    Currently: any lead with non-empty enrichment data.
    """
    meta = lead.get('enrichment_meta')
    if meta is None:
        return False
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except (json.JSONDecodeError, TypeError):
            return False
    return bool(meta)


def _rich_text(value) -> dict:
    """Build a Notion rich_text property value."""
    return {'rich_text': [{'text': {'content': _truncate(value)}}]}


def _format_phone(value) -> str:
    """
    Normalize a phone string for display. US 10/11-digit numbers become
    (XXX) XXX-XXXX; other international numbers are kept as +<digits>;
    a cell holding multiple numbers (split on '/', ',' or ' or ') is
    formatted per-number and rejoined with ' / '. Unrecognized shapes
    pass through unchanged.
    """
    raw = str(value or '').strip()
    if not raw:
        return ''
    out = []
    for part in re.split(r'\s*(?:/|,| or )\s*', raw):
        part = part.strip()
        if not part:
            continue
        digits = re.sub(r'\D', '', part)
        is_intl = part.startswith('+')
        if len(digits) == 11 and digits.startswith('1'):
            d = digits[1:]
            out.append(f'({d[0:3]}) {d[3:6]}-{d[6:10]}')
        elif len(digits) == 10 and not is_intl:
            out.append(f'({digits[0:3]}) {digits[3:6]}-{digits[6:10]}')
        elif is_intl:
            out.append(f'+{digits}')
        else:
            out.append(part)
    return ' / '.join(out)


def _clean_maps_url(value) -> str:
    """
    Trim a Google Maps URL to its meaningful part: keep only the `cid`
    parameter when present, dropping tracking blobs like `g_mp=`.
    """
    url = str(value or '').strip()
    if not url:
        return ''
    match = re.search(r'[?&]cid=(\d+)', url)
    if match:
        return f'https://maps.google.com/?cid={match.group(1)}'
    return re.sub(r'([?&])g_mp=[^&]*&?', r'\1', url).rstrip('?&')


def _parse_meta(meta) -> dict:
    if isinstance(meta, dict):
        return meta
    if isinstance(meta, str):
        try:
            parsed = json.loads(meta)
            return parsed if isinstance(parsed, dict) else {}
        except (json.JSONDecodeError, TypeError):
            return {}
    return {}


def _owner_with_title(lead: dict) -> str | None:
    """
    Return an Owner display string: '<owner_name> — <title>' when key_staff[0]
    follows the '<name> — <title>' shape and its name matches owner_name.
    Falls back to bare owner_name. Returns None when owner_name is missing.
    """
    owner_name = str(lead.get('owner_name') or '').strip()
    if not owner_name:
        return None
    key_staff = lead.get('key_staff')
    if not isinstance(key_staff, list) or not key_staff:
        return owner_name
    first = key_staff[0]
    if not isinstance(first, str) or OWNER_TITLE_SEPARATOR not in first:
        return owner_name
    name_part, _, title_part = first.partition(OWNER_TITLE_SEPARATOR)
    if name_part.strip().lower() != owner_name.lower():
        return owner_name
    title = title_part.strip()
    if not title:
        return owner_name
    return f'{owner_name}{OWNER_TITLE_SEPARATOR}{title}'


def _owner_sources_text(meta: dict) -> str:
    parts = []
    for field in OWNER_SOURCE_FIELDS:
        entry = meta.get(field) or {}
        if not isinstance(entry, dict):
            continue
        source = entry.get('provider') or entry.get('source')
        if not source:
            continue
        label = field.replace('owner_', '')
        parts.append(f'{label}: {source}')
    return ' · '.join(parts)


def _notes_text(lead: dict, meta: dict) -> str:
    notes = []
    email_meta = meta.get('owner_email') or {}
    email_source = (email_meta.get('source') if isinstance(email_meta, dict) else None) or ''
    if lead.get('owner_email') and email_source in NON_TRUTHFUL_OWNER_EMAIL_SOURCES:
        notes.append(f'owner_email is {email_source} (company-level, not verified owner email)')
    if not lead.get('owner_name'):
        notes.append('owner_name missing')
    if not lead.get('owner_email'):
        notes.append('owner_email missing')
    if not lead.get('owner_phone'):
        notes.append('owner_phone missing')
    return '; '.join(notes)


def _background_text(lead: dict) -> str:
    """
    Build the page-body Background paragraph deterministically from lead fields.
    No Claude. Drops empty clauses. Returns BACKGROUND_EMPTY when nothing useful.
    """
    company = str(lead.get('company') or '').strip()
    description = str(lead.get('company_description') or '').strip()
    revenue = str(lead.get('revenue_estimate') or '').strip()
    city = str(lead.get('city') or '').strip()
    state = str(lead.get('state') or '').strip()
    employees = lead.get('employee_count')
    services = lead.get('services_offered') or []
    source = str(lead.get('source') or '').strip()

    has_meaningful_background = (
        description or revenue or city or state or source or
        (isinstance(employees, (int, float)) and employees) or
        (isinstance(services, list) and any(services))
    )

    sentences: list[str] = []
    location = ', '.join(part for part in (city, state) if part)

    if has_meaningful_background:
        if description:
            sentences.append(description.rstrip('.') + '.')
        else:
            opener_clauses = [company] if company else []
            if location:
                opener_clauses.append(f'in {location}')
            if opener_clauses:
                sentences.append(' '.join(opener_clauses).rstrip('.') + '.')

    facts: list[str] = []
    if isinstance(employees, (int, float)) and employees:
        facts.append(f'~{int(employees)} employees')
    if revenue:
        facts.append(f'{revenue} revenue')
    if facts:
        sentences.append('Estimated ' + ', '.join(facts) + '.')

    if isinstance(services, list) and services:
        joined = ', '.join(str(item) for item in services if item)
        if joined:
            sentences.append(f'Services: {joined}.')

    if source:
        sentences.append(f'Identified via {source}.')

    meta = _parse_meta(lead.get('enrichment_meta'))
    owner_sources_line = _owner_sources_text(meta)
    system_notes_line = _notes_text(lead, meta)

    parts: list[str] = []
    if sentences:
        parts.append(' '.join(sentences))
    if owner_sources_line:
        parts.append(f'Owner sources: {owner_sources_line}')
    if system_notes_line and sentences:
        parts.append(f'System notes: {system_notes_line}')

    if not parts:
        return BACKGROUND_EMPTY
    return '\n\n'.join(parts)


def _lead_to_notion_properties(lead: dict) -> dict:
    """Map a lead dict to Notion page properties for the CRM schema.

    Writes ONLY system-owned columns (Groups A + B from the design spec).
    Never writes workflow columns (Status, Disposition, Last Contacted,
    Next Action, Next Action Date, Assigned To) — those are rep-owned.
    """
    meta = _parse_meta(lead.get('enrichment_meta'))
    company = _truncate(lead.get('company') or 'Unknown')
    props: dict = {
        'Company': {'title': [{'text': {'content': company}}]},
    }

    summary = str(lead.get('company_description') or '').strip()
    if summary:
        props['Summary'] = _rich_text(summary)

    industry = str(lead.get('industry') or '').strip()
    if industry:
        props['Industry'] = {'select': {'name': industry}}

    tier = lead.get('tier')
    if tier in VALID_TIERS:
        props['Tier'] = {'select': {'name': tier}}

    employees = lead.get('employee_count')
    if employees is not None:
        try:
            props['Employees'] = {'number': float(employees)}
        except (ValueError, TypeError):
            pass

    revenue = str(lead.get('revenue_estimate') or '').strip()
    if revenue:
        props['Revenue Estimate'] = _rich_text(revenue)

    city = str(lead.get('city') or '').strip()
    state = str(lead.get('state') or '').strip()
    location = ', '.join(part for part in (city, state) if part)
    if location:
        props['Location'] = _rich_text(location)

    owner_display = _owner_with_title(lead)
    if owner_display:
        props['Owner'] = _rich_text(owner_display)

    owner_email = lead.get('owner_email')
    if owner_email:
        props['Owner Email'] = {'email': str(owner_email)}

    owner_phone = _format_phone(lead.get('owner_phone'))
    if owner_phone:
        props['Owner Phone'] = {'phone_number': owner_phone}

    company_email = lead.get('company_email')
    if company_email:
        props['Company Email'] = {'email': str(company_email)}

    company_phone = _format_phone(lead.get('company_phone'))
    if company_phone:
        props['Company Phone'] = {'phone_number': company_phone}

    for db_field, notion_field in (('website', 'Website'), ('owner_linkedin', 'Owner LinkedIn')):
        value = lead.get(db_field)
        if value:
            props[notion_field] = {'url': str(value)}

    maps_url = _clean_maps_url(lead.get('google_maps_url'))
    if maps_url:
        props['Google Maps'] = {'url': maps_url}

    year_established = lead.get('year_established')
    if year_established is not None:
        try:
            props['Year Established'] = {'number': float(year_established)}
        except (ValueError, TypeError):
            pass

    services = lead.get('services_offered')
    if isinstance(services, list) and services:
        joined = ', '.join(str(item) for item in services if item not in (None, ''))
        if joined:
            props['Services'] = _rich_text(joined)
    elif isinstance(services, str) and services.strip():
        props['Services'] = _rich_text(services.strip())

    source_value = str(lead.get('source') or '').strip()
    if source_value:
        props['Source'] = _rich_text(source_value)

    owner_sources = _owner_sources_text(meta)
    if owner_sources:
        props['Owner Sources'] = _rich_text(owner_sources)

    notes = _notes_text(lead, meta)
    if notes:
        props['Notes'] = _rich_text(notes)

    return props


def _heading(text: str) -> dict:
    return {
        'object': 'block',
        'type': 'heading_2',
        'heading_2': {'rich_text': [{'type': 'text', 'text': {'content': _truncate(text)}}]},
    }


def _paragraph(text: str) -> dict:
    return {
        'object': 'block',
        'type': 'paragraph',
        'paragraph': {'rich_text': [{'type': 'text', 'text': {'content': _truncate(text)}}]},
    }


def _divider() -> dict:
    return {'object': 'block', 'type': 'divider', 'divider': {}}


def _build_seed_blocks(lead: dict) -> list[dict]:
    background = _background_text(lead)
    return [
        _heading('Background'),
        _paragraph(background),
        _divider(),
        _heading('Call log'),
        _paragraph(CALL_LOG_FORMAT_HINT),
        _divider(),
        _heading('Next steps'),
    ]


def _post_to_notion(properties: dict, *, api_key: str, database_id: str) -> dict:
    """POST a single page to the Notion database. Returns response JSON."""
    payload = {
        'parent': {'database_id': database_id},
        'properties': properties,
    }
    response = requests.post(
        NOTION_API_URL,
        headers=_notion_headers(api_key),
        json=payload,
        timeout=NOTION_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return response.json()


def _seed_page_body(page_id: str, lead: dict, *, api_key: str) -> dict:
    """PATCH the page body with Background / Call log / Next steps blocks."""
    payload = {'children': _build_seed_blocks(lead)}
    response = requests.patch(
        f'{NOTION_BLOCKS_URL}/{page_id}/children',
        headers=_notion_headers(api_key),
        json=payload,
        timeout=NOTION_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return response.json()


def export_leads_to_notion(
    lead_ids: list[int],
    *,
    notion_api_key: str | None = None,
    notion_database_id: str | None = None,
    emit=None,
) -> dict:
    """Export viable leads to Notion using the credentials provided.

    If either credential is missing/empty, emits an export_skip and returns
    counts with everything in 'skipped'. Credentials are NEVER logged.
    """
    if emit is None:
        emit = lambda e: None

    api_key = (notion_api_key or '').strip()
    db_id = (notion_database_id or '').strip()
    if not api_key or not db_id:
        emit({'type': 'export_skip', 'reason': 'Notion not configured for this run'})
        return {'exported': 0, 'skipped': len(lead_ids), 'errors': 0}

    leads = get_leads_by_ids(lead_ids)
    lead_map = {lead['id']: lead for lead in leads}

    exported = 0
    skipped = 0
    errors = 0

    emit({'type': 'export_start', 'count': len(leads)})

    for lead_id in lead_ids:
        lead = lead_map.get(lead_id)
        if not lead:
            skipped += 1
            continue

        if not is_viable_lead(lead):
            skipped += 1
            continue

        try:
            properties = _lead_to_notion_properties(lead)
            created = _post_to_notion(properties, api_key=api_key, database_id=db_id)
            exported += 1
            emit({
                'type': 'export_lead',
                'index': exported,
                'total': len(leads),
                'lead_id': lead_id,
                'company': lead.get('company', ''),
            })
        except Exception as exc:
            errors += 1
            emit({
                'type': 'export_error',
                'lead_id': lead_id,
                'company': lead.get('company', ''),
                'error': str(exc),
                'message': str(exc),
            })
            continue

        page_id = (created or {}).get('id')
        if not page_id:
            continue
        try:
            _seed_page_body(page_id, lead, api_key=api_key)
        except Exception as exc:
            errors += 1
            emit({
                'type': 'export_error',
                'lead_id': lead_id,
                'company': lead.get('company', ''),
                'error': str(exc),
                'message': str(exc),
            })

    emit({
        'type': 'export_done',
        'exported': exported,
        'skipped': skipped,
        'errors': errors,
    })

    return {'exported': exported, 'skipped': skipped, 'errors': errors}
