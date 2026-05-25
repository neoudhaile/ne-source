"""Tavily-driven research stage for the enrichment waterfall.

When the cheap structured sources (Google Places, domain recovery, scrape) have
all run and a lead is still missing a website or owner-contact, this module
hits Tavily's general-purpose web search and asks Claude Haiku to extract
candidate fields from the result snippets. Aggregator pages (RocketReach,
LinkedIn, Datanyze, ZoomInfo previews, prospeo.io, etc.) routinely name the
owner and surface contact info for long-tail SMBs that Apollo/Hunter do not
cover.

Design contract:

  - Returns a ``TavilyResearchResult`` dataclass. Caller (``_step_tavily_research``
    in ``pipeline/enrichment.py``) decides which fields to merge.
  - Each candidate field carries the name-centric verifier signals
    ``pipeline/google_search.py`` computes — name in the snippet, location
    match, etc. The caller applies the same verified/tentative/rejected
    classification before promoting fields.
  - Cost per lead: 1 Tavily call (~$0.01) + 1 Haiku call (~$0.001).
  - Never invents contact data: if extraction returns nothing usable,
    ``found_anything`` is False and the step is a no-op.
"""
from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

# Tavily routed via Orthogonal; same auth path as other Orth APIs.
TAVILY_API = 'tavily'
TAVILY_PATH = '/search'
TAVILY_TIMEOUT = 30

HAIKU_MODEL = 'claude-haiku-4-5-20251001'
EXTRACT_MAX_TOKENS = 600
EXCERPT_MAX_CHARS = 800  # per result; keeps the Haiku prompt cheap


@dataclass
class TavilyResearchResult:
    """Outcome of one Tavily + Haiku research pass for a lead.

    Empty fields stay ``None``. ``signals`` captures cross-field heuristics
    the verifier uses — e.g., did the extracted website actually contain the
    company's distinctive token, did the address match.
    """
    owner_name: str | None = None
    owner_title: str | None = None
    owner_email: str | None = None
    owner_phone: str | None = None
    website: str | None = None
    address: str | None = None
    company_description: str | None = None
    sources: list[dict] = field(default_factory=list)     # the Tavily URLs we read
    signals: dict = field(default_factory=dict)
    raw_extract: dict = field(default_factory=dict)        # what Haiku produced, pre-verification

    @property
    def found_anything(self) -> bool:
        return any((
            self.owner_name, self.owner_email, self.owner_phone,
            self.website, self.address,
        ))


class TavilyAPIError(RuntimeError):
    """Tavily call failed (network, auth, credits, etc.) — distinct from
    a successful call that returned an empty results array."""


def _tavily_search(query: str) -> dict:
    """Call Tavily via Orthogonal. Raises ``TavilyAPIError`` on any failure so
    the caller can distinguish 'API broken' from 'API returned nothing'.
    """
    from pipeline.orthogonal import run_api
    try:
        return run_api(
            TAVILY_API,
            TAVILY_PATH,
            body={
                'query': query,
                'search_depth': 'advanced',
                'max_results': 5,
                'include_answer': True,
            },
            timeout=TAVILY_TIMEOUT,
        ) or {}
    except Exception as exc:
        logger.warning('Tavily search failed for %r: %s', query, exc)
        raise TavilyAPIError(str(exc)) from exc


def _build_research_query(
    company: str,
    city: str | None = None,
    state: str | None = None,
) -> str:
    """Phrase the search to surface owner / contact aggregator pages.

    The word "owner" up front biases Tavily toward leadership-bearing pages
    (LinkedIn profiles, RocketReach/Datanyze previews, news of acquisitions)
    instead of generic landing pages.
    """
    parts = [f'owner of {company}']
    location = ', '.join(p for p in (city, state) if p)
    if location:
        parts.append(f'in {location}')
    return ' '.join(parts)


def _extract_with_haiku(
    company: str,
    snippets: list[dict],
    city: str | None,
    state: str | None,
) -> dict:
    """Ask Claude Haiku to pull structured fields from the Tavily snippets.

    Prompt rules:
      - Strict JSON output, every field present (null when not found).
      - The model must NOT invent values not supported by the snippets.
      - Owner title is captured separately so the verifier can require
        seniority (owner / founder / CEO / president) before promoting
        a name to ``owner_name``.
    """
    from pipeline.enrichment import claude, _claude_call_with_retry

    if not snippets:
        return {}

    chunks = []
    for i, s in enumerate(snippets, 1):
        title = (s.get('title') or '').strip()
        url = (s.get('url') or '').strip()
        content = (s.get('content') or '').strip()
        if len(content) > EXCERPT_MAX_CHARS:
            content = content[:EXCERPT_MAX_CHARS] + '…'
        chunks.append(f'[{i}] {title}\n    URL: {url}\n    {content}')
    snippets_block = '\n\n'.join(chunks)

    location = ', '.join(p for p in (city, state) if p) or 'unknown'
    prompt = (
        f'You are extracting structured data for one specific company from web '
        f'search results.\n\n'
        f'Target company: {company}\n'
        f'Target location: {location}\n\n'
        f'Web search results:\n{snippets_block}\n\n'
        f'Extract these fields from the search results ABOVE. Use null for '
        f'anything you cannot find in the text. Do NOT invent or guess.\n\n'
        f'  owner_name          full name of the owner / founder / CEO / president / principal\n'
        f'  owner_title         their title (e.g. "Owner", "CEO", "President")\n'
        f'  owner_email         their direct email (NOT info@/sales@/support@)\n'
        f'  owner_phone         a direct or company phone number\n'
        f'  website             the company\'s primary website URL (homepage, not LinkedIn/Yelp/RocketReach)\n'
        f'  address             the company\'s headquarters street address\n'
        f'  company_description one-sentence summary of what they do\n\n'
        f'CRITICAL: only return fields for the TARGET company. If the results '
        f'are about a different company with a similar name, return all nulls.\n\n'
        f'Return ONLY a JSON object with these exact keys. No commentary.'
    )

    try:
        response = _claude_call_with_retry(
            lambda: claude.messages.create(
                model=HAIKU_MODEL,
                max_tokens=EXTRACT_MAX_TOKENS,
                messages=[{'role': 'user', 'content': prompt}],
            )
        )
    except Exception as exc:
        logger.warning('Tavily/Haiku extract failed: %s', exc)
        return {}

    text = response.content[0].text if response.content else ''
    if '```' in text:
        text = text.split('```')[1]
        if text.startswith('json'):
            text = text[4:]
        text = text.strip()
    try:
        return json.loads(text) or {}
    except Exception as exc:
        logger.warning('Tavily/Haiku JSON parse failed: %s — text=%r', exc, text[:200])
        return {}


def _looks_generic_email(email: str | None) -> bool:
    if not email or '@' not in str(email):
        return True
    local = str(email).split('@', 1)[0].lower()
    return local in {
        'info', 'sales', 'support', 'contact', 'hello', 'admin',
        'office', 'team', 'service', 'help', 'inquiries', 'inquiry',
    }


def _seniority_score(title: str | None) -> int:
    """Higher = more decision-making seniority. ``0`` if missing/junior."""
    if not title:
        return 0
    t = str(title).lower()
    if any(k in t for k in ('owner', 'founder', 'co-founder', 'co founder')):
        return 3
    if any(k in t for k in ('ceo', 'chief executive', 'president', 'managing partner', 'principal')):
        return 3
    if any(k in t for k in ('partner', 'general manager', 'executive director')):
        return 2
    if any(k in t for k in ('vp ', 'vice president', 'director')):
        return 1
    return 0


def _verifier_signals(
    extract: dict,
    *,
    company: str,
    address: str | None,
    city: str | None,
    state: str | None,
    snippets: list[dict],
) -> dict:
    """Compute name-centric verifier signals on the Haiku extract.

    Reuses ``_distinctive_tokens_for`` / ``_signals_for`` from the existing
    domain-recovery verifier so Tavily results pass the same gate as SERP
    candidates.
    """
    from pipeline.google_search import (
        _distinctive_tokens_for,
        _signals_for,
        _canonical,
    )

    blob = ' '.join(
        f"{s.get('title') or ''} {s.get('content') or ''}"
        for s in snippets
    ).lower()
    distinctive = _distinctive_tokens_for(company)
    text_tokens = set()
    if blob:
        import re
        text_tokens = set(re.findall(r'[a-z0-9]+', blob))

    signals: dict[str, Any] = {
        'name_in_results': bool(distinctive & text_tokens) if distinctive else None,
        'distinctive_tokens': sorted(distinctive),
    }

    website = extract.get('website')
    if website:
        page_signals = _signals_for(
            blob,
            company=company,
            candidate_url=_canonical(str(website)),
            address=address, city=city, state=state, zipcode=None,
            company_phone=None, company_linkedin=None,
        )
        signals['website_signals'] = page_signals
        signals['website_domain_carries_name'] = page_signals.get('domain_carries_name')

    title = extract.get('owner_title')
    signals['owner_title_seniority'] = _seniority_score(title)
    signals['owner_email_generic'] = _looks_generic_email(extract.get('owner_email'))
    return signals


def research(
    company: str,
    *,
    city: str | None = None,
    state: str | None = None,
    address: str | None = None,
) -> TavilyResearchResult:
    """Run one Tavily + Haiku research pass for a lead.

    Returns ``TavilyResearchResult`` — empty (``found_anything=False``) if
    Tavily errored, returned no results, or Haiku couldn't extract anything.
    """
    if not company:
        return TavilyResearchResult()
    if not os.getenv('ORTHOGONAL_API_KEY'):
        logger.info('Tavily research skipped — ORTHOGONAL_API_KEY not set')
        return TavilyResearchResult()

    query = _build_research_query(company, city=city, state=state)
    data = _tavily_search(query)  # may raise TavilyAPIError
    raw_results = (data or {}).get('results') or []
    if not raw_results:
        return TavilyResearchResult()

    extract = _extract_with_haiku(
        company,
        raw_results,
        city=city,
        state=state,
    )
    if not extract:
        return TavilyResearchResult(
            sources=[{'url': r.get('url'), 'title': r.get('title')} for r in raw_results[:5]],
        )

    signals = _verifier_signals(
        extract,
        company=company,
        address=address,
        city=city,
        state=state,
        snippets=raw_results,
    )

    return TavilyResearchResult(
        owner_name=extract.get('owner_name') or None,
        owner_title=extract.get('owner_title') or None,
        owner_email=extract.get('owner_email') or None,
        owner_phone=extract.get('owner_phone') or None,
        website=extract.get('website') or None,
        address=extract.get('address') or None,
        company_description=extract.get('company_description') or None,
        sources=[{'url': r.get('url'), 'title': r.get('title')} for r in raw_results[:5]],
        signals=signals,
        raw_extract=extract,
    )
