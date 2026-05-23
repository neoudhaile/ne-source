"""Domain recovery: Openmart first, optional Orth skill/Google CSE fallback.

Openmart can recover websites from company/location queries without needing a
separate ORTH_FIND_WEBSITE_PATH. A legacy Orth path and Google CSE remain as
fallbacks when configured.
"""

from __future__ import annotations

import itertools
import logging
import os
import re
from urllib.parse import unquote, urlparse

import requests
from dataclasses import dataclass, field
from typing import Literal
from dotenv import load_dotenv

from pipeline.config import (
    DOMAIN_RECOVERY_LLM_TIEBREAK,
    DOMAIN_RECOVERY_TIMEOUT,
    DOMAIN_RECOVERY_TOP_K,
    DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP,
    ENABLE_OPENMART_DOMAIN_RECOVERY,
)
from pipeline.firecrawl_client import _direct_fetch, _zyte_fetch, has_api_key

load_dotenv()

logger = logging.getLogger(__name__)

ORTH_BASE = 'https://x402.orth.sh'
GOOGLE_CSE_URL = 'https://www.googleapis.com/customsearch/v1'

REJECT_DOMAINS = {
    'facebook.com', 'x.com', 'twitter.com', 'linkedin.com', 'instagram.com',
    'youtube.com', 'tiktok.com', 'pinterest.com',
    'google.com', 'maps.google.com', 'mapquest.com', 'yelp.com',
    'yellowpages.com', 'manta.com', 'bbb.org', 'dnb.com',
    'glassdoor.com', 'indeed.com', 'angi.com', 'thumbtack.com',
    'amazon.com', 'ebay.com', 'etsy.com', 'shopify.com',
}

STREET_WORDS = {
    'street', 'st', 'avenue', 'ave', 'road', 'rd', 'boulevard', 'blvd',
    'drive', 'dr', 'lane', 'ln', 'way', 'place', 'pl', 'court', 'ct',
    'parkway', 'pkwy', 'circle', 'cir',
}

LINKEDIN_SLUG_STOPWORDS = {
    'inc', 'llc', 'co', 'company', 'corp', 'corporation', 'the', 'and',
    'of', 'ltd', 'limited',
}


_SOURCE_PRIORITY = ['google_cse', 'orth_skill', 'openmart', 'domain_guess']


@dataclass
class DomainRecoveryResult:
    """Outcome of a domain-recovery attempt.

    - ``confidence='verified'`` → ``url`` is the lead's website (use it).
    - ``confidence='tentative'`` → ``tentative_url`` is a moderate candidate
        worth a human's review; ``url`` stays ``None`` so downstream treats
        the lead as no-website.
    - ``confidence='none'`` → no usable candidate.
    """
    url: str | None = None
    provider: str | None = None
    confidence: Literal['verified', 'tentative', 'none'] = 'none'
    tentative_url: str | None = None
    signals: dict = field(default_factory=dict)
    rejected: list[dict] = field(default_factory=list)


@dataclass
class Candidate:
    """A single URL candidate harvested from a search source.

    ``search_rank`` is the position within its source's result list; lower is
    better. Source priority (CSE → Orth → Openmart → guesser) is applied
    separately during pre-ranking. ``signals`` is populated by
    ``_verify_candidates`` once the candidate's page has been fetched.
    """
    url: str
    canonical_url: str
    provider: str
    search_rank: int
    signals: dict = field(default_factory=dict)


def _root_domain(url: str) -> str:
    domain = urlparse(url).netloc.lower()
    if domain.startswith('www.'):
        domain = domain[4:]
    return domain


def _is_short_acronym_domain(url: str) -> bool:
    """True when the domain's registrable label is a short acronym-like string
    (<= 4 chars). A single weak token overlap must not verify such a domain —
    it needs address/location corroboration or a stronger overlap."""
    label = _root_domain(url).split('.')[0]
    return 0 < len(label) <= 4


def _is_rejected(url: str) -> bool:
    domain = _root_domain(url)
    if not domain:
        return True
    return domain in REJECT_DOMAINS or any(domain.endswith('.' + bad) for bad in REJECT_DOMAINS)


def _ensure_url(value: str) -> str:
    value = str(value or '').strip()
    if value and not value.lower().startswith(('http://', 'https://')):
        value = f'https://{value}'
    return value


def _filter_business_candidates(urls: list[str]) -> list[str]:
    filtered = []
    seen = set()
    for url in urls:
        url = _ensure_url(url)
        if not url or _is_rejected(url):
            continue
        canonical = _canonical(url)
        if canonical in seen:
            continue
        seen.add(canonical)
        filtered.append(url)
    return filtered


def _guess_domain_candidates(company: str | None, company_linkedin: str | None = None) -> list[str]:
    token_sets = []
    for tokens in (list(_company_tokens(company)), _linkedin_company_terms(company_linkedin)):
        useful = [token for token in tokens if len(token) > 2]
        if useful:
            token_sets.append(useful)

    guesses = []
    for tokens in token_sets:
        prefixes = [''.join(tokens), '-'.join(tokens)]
        if len(tokens) > 2:
            prefixes.extend([''.join(tokens[:2]), ''.join(tokens[:3])])
        for prefix, tld in itertools.product(prefixes, ('com', 'net', 'org')):
            if 4 <= len(prefix) <= 48:
                guesses.append(f'https://www.{prefix}.{tld}')
    return _filter_business_candidates(guesses)


def _canonical(url: str) -> str:
    url = _ensure_url(url)
    parsed = urlparse(url)
    if not parsed.scheme or not parsed.netloc:
        return url
    return f'{parsed.scheme}://{parsed.netloc}'


def _linkedin_company_terms(company_linkedin: str | None) -> list[str]:
    parsed = urlparse(str(company_linkedin or '').strip())
    path = parsed.path if parsed.netloc else str(company_linkedin or '')
    marker = '/company/'
    if marker in path:
        slug = path.split(marker, 1)[1].split('/', 1)[0]
    else:
        slug = path.strip('/').split('/', 1)[0]
    slug = unquote(slug).replace('&', ' and ')
    slug = re.sub(r'[^a-zA-Z0-9]+', ' ', slug)
    terms = [
        term.lower()
        for term in slug.split()
        if len(term) >= 2 and not term.isdigit() and term.lower() not in LINKEDIN_SLUG_STOPWORDS
    ]
    return terms


def _location_context(address=None, city=None, state=None, zipcode=None) -> str:
    parts = []
    if address:
        parts.append(str(address))
    for part in (city, state, zipcode):
        if part:
            parts.append(str(part))
    return ', '.join(parts)


def _query(company: str, address=None, city=None, state=None, company_linkedin=None, zipcode=None) -> str:
    parts = [company]
    linkedin_terms = _linkedin_company_terms(company_linkedin)
    if linkedin_terms:
        parts.append(' '.join(linkedin_terms))
    location = _location_context(address=address, city=city, state=state, zipcode=zipcode)
    if location:
        parts.append(location)
    return ' '.join(part for part in parts if part)


def _query_variants(company: str, address=None, city=None, state=None, company_linkedin=None, zipcode=None) -> list[str]:
    variants = []
    location = _location_context(address=address, city=city, state=state, zipcode=zipcode)
    linkedin_terms = _linkedin_company_terms(company_linkedin)
    linkedin_text = ' '.join(linkedin_terms)
    for parts in (
        (company, linkedin_text, location),
        (company, location),
        (linkedin_text, location),
        (company, linkedin_text, city, state, zipcode),
    ):
        query = ' '.join(str(part) for part in parts if part)
        if query and query not in variants:
            variants.append(query)
    return variants


def _orth_search(query: str) -> list[str]:
    path = os.getenv('ORTH_FIND_WEBSITE_PATH', '').strip()
    if not path:
        return []

    try:
        api = os.getenv('ORTH_FIND_WEBSITE_API', '').strip()
        if api:
            from pipeline.orthogonal import run_api
            data = run_api(
                api,
                path,
                query={'q': query, 'limit': 5},
                timeout=DOMAIN_RECOVERY_TIMEOUT,
            ) or {}
        else:
            from pipeline.enrichment import _x402_session
            resp = _x402_session().get(
                f'{ORTH_BASE}{path}',
                params={'q': query, 'limit': 5},
                timeout=DOMAIN_RECOVERY_TIMEOUT,
            )
            resp.raise_for_status()
            data = resp.json() or {}
    except Exception as exc:
        logger.warning('Orth website search failed: %s', exc)
        return []

    candidates = []
    for key in ('results', 'items', 'links', 'urls'):
        items = data.get(key)
        if not isinstance(items, list):
            continue
        for item in items:
            if isinstance(item, str):
                candidates.append(item)
            elif isinstance(item, dict):
                for url_key in ('url', 'link', 'href', 'website'):
                    if item.get(url_key):
                        candidates.append(str(item[url_key]))
                        break
    return candidates


def _record_urls(record: dict) -> list[str]:
    urls = []
    for key in (
        'website', 'website_url', 'company_website', 'url', 'domain',
        'homepage', 'site', 'raw_associated_website',
    ):
        value = record.get(key)
        if isinstance(value, str) and value.strip():
            urls.append(value.strip())
    for key in ('business', 'company', 'profile'):
        nested = record.get(key)
        if isinstance(nested, dict):
            urls.extend(_record_urls(nested))
    content = record.get('content')
    if isinstance(content, dict):
        urls.extend(_record_urls(content))
    for source in (record.get('from_sources') or {}).values() if isinstance(record.get('from_sources'), dict) else []:
        if isinstance(source, dict):
            urls.extend(_record_urls(source))
    return urls


def _openmart_search(query: str) -> list[str]:
    if not ENABLE_OPENMART_DOMAIN_RECOVERY:
        return []
    from pipeline.openmart import search_business_records

    candidates = []
    for record in search_business_records(query, page_size=5):
        candidates.extend(_record_urls(record))
    return candidates


def _cse_search(query: str) -> list[str]:
    api_key = os.getenv('GOOGLE_CSE_API_KEY', '').strip()
    cse_id = os.getenv('GOOGLE_CSE_ID', '').strip()
    if not api_key or not cse_id:
        return []
    try:
        resp = requests.get(
            GOOGLE_CSE_URL,
            params={'key': api_key, 'cx': cse_id, 'q': query, 'num': 5},
            timeout=DOMAIN_RECOVERY_TIMEOUT,
        )
        resp.raise_for_status()
        data = resp.json() or {}
    except Exception as exc:
        logger.warning('Google CSE website search failed: %s', exc)
        return []
    return [str(item['link']) for item in data.get('items') or [] if item.get('link')]


def _fetch_page_text(url: str) -> str:
    page, reason = _direct_fetch(url)
    if page is None and has_api_key():
        try:
            page = _zyte_fetch(url, fallback_reason=reason)
        except Exception:
            page = None
    if not page:
        return ''
    return str(page.get('markdown') or page.get('content') or page.get('text') or '')


def _company_tokens(company: str | None) -> set[str]:
    text = re.sub(r'[^a-z0-9\s]', ' ', str(company or '').lower())
    stopwords = {'inc', 'llc', 'co', 'company', 'corp', 'corporation', 'the', 'and'}
    return {token for token in text.split() if len(token) > 2 and token not in stopwords}


def _address_parts(address: str | None) -> tuple[str | None, set[str]]:
    text = re.sub(r'[^a-z0-9\s]', ' ', str(address or '').lower())
    tokens = text.split()
    number = next((token for token in tokens if token.isdigit()), None)
    streets = {token for token in tokens if len(token) > 2 and token not in STREET_WORDS and not token.isdigit()}
    return number, streets


def _verify_candidate(
    url: str,
    company: str,
    address=None,
    company_linkedin=None,
    city=None,
    state=None,
    zipcode=None,
) -> bool:
    text = _fetch_page_text(url).lower()
    if not text:
        return False
    text_tokens = set(re.findall(r'[a-z0-9]+', text))

    number, streets = _address_parts(address)
    if number and number in text_tokens and any(street in text_tokens for street in streets):
        return True

    tokens = _company_tokens(company)
    tokens.update(_linkedin_company_terms(company_linkedin))
    overlap = sum(1 for token in tokens if token in text_tokens)
    location_hits = 0
    if city:
        city_tokens = [token for token in re.findall(r'[a-z0-9]+', str(city).lower()) if len(token) > 2]
        if city_tokens and all(token in text_tokens for token in city_tokens):
            location_hits += 1
    if state and str(state).lower() in text:
        location_hits += 1
    if zipcode and str(zipcode) in text_tokens:
        location_hits += 1
    if overlap >= 1 and location_hits:
        return True

    required_overlap = 2 if len(tokens) > 1 else DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP
    if overlap >= DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP:
        if overlap >= required_overlap:
            return True
        if all(len(token) > 3 for token in tokens):
            return True

    company_text = str(company or '').strip()
    if len(company_text) <= 3 and overlap < 2:
        return False

    # A single weak token overlap must not verify a short acronym-like domain.
    # Such candidates need the stronger overlap or the address/location
    # corroboration already handled above.
    if overlap >= DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP and not (
        _is_short_acronym_domain(url) and overlap < required_overlap
    ):
        return True

    linkedin = str(company_linkedin or '').strip().lower()
    return bool(linkedin and linkedin in text)


def _collect_candidates(
    company: str,
    address: str | None = None,
    city: str | None = None,
    state: str | None = None,
    company_linkedin: str | None = None,
    zipcode: str | None = None,
) -> list[Candidate]:
    """Pool candidate URLs across configured sources, deduped by canonical URL.

    Order is primary by source priority (CSE → Orth → Openmart → guesser),
    then by each source's own search rank. A source's failure does not block
    the others.
    """
    sources: list[tuple[str, object]] = []
    if os.getenv('GOOGLE_CSE_API_KEY', '').strip() and os.getenv('GOOGLE_CSE_ID', '').strip():
        sources.append(('google_cse', _cse_search))
    if os.getenv('ORTH_FIND_WEBSITE_PATH', '').strip():
        sources.append(('orth_skill', _orth_search))
    sources.append(('openmart', _openmart_search))

    variants = _query_variants(
        company,
        address=address,
        city=city,
        state=state,
        company_linkedin=company_linkedin,
        zipcode=zipcode,
    )

    pooled: list[Candidate] = []
    seen: set[str] = set()

    def add(provider: str, url: str, rank: int) -> None:
        url = _ensure_url(url)
        if not url or _is_rejected(url):
            return
        canonical = _canonical(url)
        if canonical in seen:
            return
        seen.add(canonical)
        pooled.append(Candidate(
            url=url,
            canonical_url=canonical,
            provider=provider,
            search_rank=rank,
        ))

    for provider, search_fn in sources:
        try:
            for variant in variants:
                for rank, url in enumerate(search_fn(variant)):
                    add(provider, url, rank)
        except Exception as exc:
            logger.warning('Domain recovery source %s failed: %s', provider, exc)

    for rank, url in enumerate(_guess_domain_candidates(
        company, company_linkedin=company_linkedin,
    )):
        add('domain_guess', url, rank)

    return pooled


def _domain_carries_token(canonical_url: str, distinctive: set[str]) -> bool:
    """True if the URL's registrable label contains any distinctive token of
    length >= 4. Short tokens are skipped — they coincidentally match too
    often (e.g. "ab" appearing inside unrelated domains)."""
    domain = _root_domain(canonical_url)
    label = domain.split('.')[0] if '.' in domain else domain
    label = ''.join(ch for ch in label.lower() if ch.isalnum())
    return any(len(tok) >= 4 and tok in label for tok in distinctive)


def _pre_rank_candidates(candidates: list[Candidate], distinctive: set[str]) -> list[Candidate]:
    """Cheap pre-sort before fetching pages. Lower sort key is better.

    Order:
      1. Candidates whose registrable label carries a distinctive name token.
      2. Source priority (CSE → Orth → Openmart → guesser).
      3. Each source's own search rank.
    """
    priority = {name: i for i, name in enumerate(_SOURCE_PRIORITY)}

    def key(c: Candidate):
        return (
            0 if _domain_carries_token(c.canonical_url, distinctive) else 1,
            priority.get(c.provider, len(_SOURCE_PRIORITY)),
            c.search_rank,
        )

    return sorted(candidates, key=key)


def _distinctive_tokens_for(company: str | None) -> set[str]:
    """Lazy import — reuses ``_distinctive_tokens`` from
    ``pipeline/enrichment.py`` so the name-match definition is identical
    across the system."""
    from pipeline.enrichment import _distinctive_tokens
    return _distinctive_tokens(company)


def _company_tokens_for(company: str | None) -> set[str]:
    from pipeline.enrichment import _company_tokens as _e_company_tokens
    return _e_company_tokens(company)


def _signals_for(
    page_text: str,
    *,
    company: str,
    candidate_url: str,
    address: str | None,
    city: str | None,
    state: str | None,
    zipcode: str | None,
    company_phone: str | None,
    company_linkedin: str | None,
) -> dict:
    """Compute per-candidate verification signals from one fetched page.

    Returns a flat dict the classifier in ``_verify_candidates`` reads. Only
    the booleans drive branching; the other fields are kept for diagnostics
    and downstream ranking.
    """
    distinctive = _distinctive_tokens_for(company)
    text = (page_text or '').lower()
    text_tokens = set(re.findall(r'[a-z0-9]+', text))

    name_tokens_present = distinctive & text_tokens
    name_in_content = bool(name_tokens_present)
    name_score = len(name_tokens_present)

    number, streets = _address_parts(address)
    address_match = bool(
        number and number in text_tokens
        and any(s in text_tokens for s in streets)
    )

    city_match = bool(city) and str(city).lower() in text
    state_match = bool(state) and str(state).lower() in text
    zipcode_match = bool(zipcode) and str(zipcode) in text_tokens

    phone_digits = re.sub(r'\D', '', str(company_phone or ''))
    phone_match = bool(phone_digits) and phone_digits in re.sub(r'\D', '', text)

    linkedin_terms = _linkedin_company_terms(company_linkedin)
    linkedin_match = bool(linkedin_terms) and all(t in text for t in linkedin_terms)

    domain_carries_name = _domain_carries_token(_canonical(candidate_url), distinctive)

    return {
        'name_in_content': name_in_content,
        'name_score': name_score,
        'domain_carries_name': domain_carries_name,
        'address_match': address_match,
        'city_match': city_match,
        'state_match': state_match,
        'zipcode_match': zipcode_match,
        'phone_match': phone_match,
        'linkedin_match': linkedin_match,
    }


def _verify_candidates(
    candidates: list[Candidate],
    *,
    company: str,
    address: str | None = None,
    city: str | None = None,
    state: str | None = None,
    zipcode: str | None = None,
    company_phone: str | None = None,
    company_linkedin: str | None = None,
) -> tuple[list[Candidate], list[Candidate], list[dict]]:
    """Fetch up to ``DOMAIN_RECOVERY_TOP_K`` candidates and classify each.

    Returns ``(verified, tentative, rejected)``. ``verified`` and ``tentative``
    each carry per-candidate ``.signals``. ``rejected`` is a list of dicts
    matching the existing diagnostic shape on ``DomainRecoveryResult``.

    Classification:
      - No distinctive company token in page → rejected (``no_name_match``).
      - Name present + any of {address_match, phone_match, domain_carries_name}
        → verified.
      - Name present, no strong confirmer → tentative.
    """
    verified: list[Candidate] = []
    tentative: list[Candidate] = []
    rejected: list[dict] = []
    strong_confirmers = ('address_match', 'phone_match', 'domain_carries_name')

    for cand in candidates[:DOMAIN_RECOVERY_TOP_K]:
        page = _fetch_page_text(cand.url)
        if not page:
            rejected.append({
                'provider': cand.provider,
                'url': cand.canonical_url,
                'reason': 'fetch_failed',
            })
            continue
        signals = _signals_for(
            page,
            company=company,
            candidate_url=cand.canonical_url,
            address=address,
            city=city,
            state=state,
            zipcode=zipcode,
            company_phone=company_phone,
            company_linkedin=company_linkedin,
        )
        cand.signals = signals
        if not signals['name_in_content']:
            rejected.append({
                'provider': cand.provider,
                'url': cand.canonical_url,
                'reason': 'no_name_match',
                'signals': signals,
            })
            continue
        if any(signals[s] for s in strong_confirmers):
            verified.append(cand)
        else:
            tentative.append(cand)

    return verified, tentative, rejected


_claude_client = None


def _claude_for_tiebreak():
    """Lazy-init Anthropic client. Tests patch this to inject a stub."""
    global _claude_client
    if _claude_client is None:
        import anthropic
        _claude_client = anthropic.Anthropic(api_key=os.getenv('ANTHROPIC_API_KEY'))
    return _claude_client.messages.create


def _llm_tiebreak(
    candidate: Candidate,
    *,
    company: str,
    city: str | None,
    state: str | None,
    company_linkedin: str | None,
) -> Literal['verified', 'rejected', 'tentative']:
    """Adjudicate one tentative candidate via Claude Haiku.

    Returns ``'verified'``, ``'rejected'``, or ``'tentative'``. Falls back to
    ``'tentative'`` on any error — the candidate keeps its status rather than
    being silently promoted. Cannot bypass the name gate: a candidate whose
    ``signals['name_in_content']`` is False is treated as rejected without an
    API call.
    """
    if not candidate.signals.get('name_in_content'):
        return 'rejected'
    if not DOMAIN_RECOVERY_LLM_TIEBREAK:
        return 'tentative'

    try:
        page = _fetch_page_text(candidate.url) or ''
        excerpt = page[:3000]
        linkedin_terms = _linkedin_company_terms(company_linkedin)
        prompt = (
            "You are judging whether a website belongs to a specific company.\n\n"
            f"Lead company: {company}\n"
            f"Lead city / state: {city or '-'} / {state or '-'}\n"
            f"Lead LinkedIn slug terms: {' '.join(linkedin_terms) or '-'}\n\n"
            f"Candidate website: {candidate.url}\n"
            f"Page excerpt:\n{excerpt}\n\n"
            "Answer only from the page. If the page is clearly about the "
            "lead's company, answer `yes`. If it's clearly a different "
            "company, answer `no`. If you cannot tell, answer `unsure`. "
            "Return ONLY one of those three words."
        )
        response = _claude_for_tiebreak()(
            model='claude-haiku-4-5-20251001',
            max_tokens=8,
            messages=[{'role': 'user', 'content': prompt}],
        )
        text = (response.content[0].text or '').strip().lower()
    except Exception as exc:
        logger.warning('LLM tiebreak failed for %s: %s', candidate.url, exc)
        return 'tentative'

    if text.startswith('yes'):
        return 'verified'
    if text.startswith('no'):
        return 'rejected'
    return 'tentative'


def find_company_website_with_provider(
    company: str,
    address: str | None = None,
    city: str | None = None,
    state: str | None = None,
    company_linkedin: str | None = None,
    zipcode: str | None = None,
) -> tuple[str | None, str | None, list[dict]]:
    """Return a DomainRecoveryResult — verified URL, provider, confidence, signals, rejected candidates."""
    if not company:
        return DomainRecoveryResult()

    sources = [('openmart', _openmart_search)]
    if os.getenv('ORTH_FIND_WEBSITE_PATH', '').strip():
        sources.append(('orth_skill', _orth_search))
    sources.append(('google_cse', _cse_search))

    rejected = []
    seen = set()
    for provider, search_fn in sources:
        candidate_urls = []
        for query in _query_variants(
            company,
            address=address,
            city=city,
            state=state,
            company_linkedin=company_linkedin,
            zipcode=zipcode,
        ):
            candidate_urls.extend(search_fn(query))
        for candidate in _filter_business_candidates(candidate_urls):
            canonical = _canonical(candidate)
            if canonical in seen:
                continue
            seen.add(canonical)
            if _verify_candidate(
                candidate,
                company,
                address=address,
                company_linkedin=company_linkedin,
                city=city,
                state=state,
                zipcode=zipcode,
            ):
                return DomainRecoveryResult(
                    url=canonical,
                    provider=provider,
                    confidence='verified',
                    rejected=rejected[:20],
                )
            rejected.append({'provider': provider, 'url': canonical, 'reason': 'verification_failed'})

    for candidate in _guess_domain_candidates(company, company_linkedin=company_linkedin):
        canonical = _canonical(candidate)
        if canonical in seen:
            continue
        seen.add(canonical)
        if _verify_candidate(
            candidate,
            company,
            address=address,
            company_linkedin=company_linkedin,
            city=city,
            state=state,
            zipcode=zipcode,
        ):
            return DomainRecoveryResult(
                url=canonical,
                provider='domain_guess',
                confidence='verified',
                rejected=rejected[:20],
            )
        rejected.append({'provider': 'domain_guess', 'url': canonical, 'reason': 'verification_failed'})

    return DomainRecoveryResult(rejected=rejected[:20])


def find_company_website(
    company: str,
    address: str | None = None,
    city: str | None = None,
    state: str | None = None,
    company_linkedin: str | None = None,
    zipcode: str | None = None,
) -> str | None:
    return find_company_website_with_provider(
        company,
        address=address,
        city=city,
        state=state,
        company_linkedin=company_linkedin,
        zipcode=zipcode,
    ).url
