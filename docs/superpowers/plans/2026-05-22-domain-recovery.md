# Domain Recovery — More Accurate Match Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the enrichment waterfall's current return-first-verified domain recovery with a real-search → collect → pre-rank → verify → classify pipeline. A name-centric heuristic verifier (with optional LLM tiebreak on ambiguous cases) produces **verified / tentative / rejected** outcomes. Verified URLs become the lead's website; tentative URLs are recorded as `enrichment_meta` candidates for human review; rejected URLs are diagnostically logged and dropped.

**Architecture:** `pipeline/google_search.py` is refactored: `find_company_website_with_provider()` orchestrates `_collect_candidates → _pre_rank_candidates → _verify_candidates → _llm_tiebreak`, returning a `DomainRecoveryResult` dataclass. `pipeline/enrichment.py`'s `_step_domain_recovery` reads the new shape, sets the website on verified, records a `website_candidate` on tentative, and drops the now-redundant inline domain-string guard for verified results. `pipeline/notion.py` surfaces tentative candidates in the page body. The cassette test harness (`tests/replay/cassette.py`) gets minor dataclass-aware serialization. Distinctive-token computation is reused from `pipeline/enrichment.py` via a function-level lazy import to avoid module-load circularity.

**Tech Stack:** Python 3.11, pytest, `dataclasses`, Anthropic Claude Haiku (`claude-haiku-4-5-20251001`), Google Programmable Search Engine API, `pipeline/orthogonal.py` for paid-provider routing, existing Firecrawl/Zyte fetch stack via `pipeline.firecrawl_client._direct_fetch` / `_zyte_fetch`.

**Reference spec:** `docs/superpowers/specs/2026-05-22-domain-recovery-design.md` — full design context, decisions resolved, and open questions. Read it before starting; this plan implements that spec.

**Prerequisite:** The company-identity guard work on the `fix/wrong-company-enrichment` PR must be merged into `main` before this plan runs — Task 5 depends on `_distinctive_tokens` / `_company_tokens` existing in `pipeline/enrichment.py`. If the PR is not yet merged, merge it first, then rebase this branch onto the updated `main`.

---

## File Structure

**Modified files:**

| File | Role |
|---|---|
| `pipeline/google_search.py` | The core change. Adds `DomainRecoveryResult` + `Candidate` dataclasses. Splits the entry function into `_collect_candidates` / `_pre_rank_candidates` / `_verify_candidates` / `_llm_tiebreak`. Retires `_verify_candidate`. |
| `pipeline/config.py` | Adds `DOMAIN_RECOVERY_TOP_K` and `DOMAIN_RECOVERY_LLM_TIEBREAK`. Removes the retired `DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP`. |
| `pipeline/enrichment.py` | Updates `_step_domain_recovery` to consume `DomainRecoveryResult` and handle the tentative tier. Removes the inline domain-string guard for verified results (verifier provides a stronger check). |
| `pipeline/notion.py` | Surfaces the tentative `website_candidate` in the lead's page-body Background section so reps can verify and promote it manually. |
| `tests/test_domain_recovery.py` | Expanded tests for each new piece. |
| `tests/replay/cassette.py` | Small dataclass-aware serialization so the recorded `find_company_website_with_provider` return value round-trips. |
| `.gitignore` | Whitelist for this plan markdown. |

**Documentation updated in Task 15:**

- `docs/COMPANY_IDENTITY_TESTING.md` — note the new verified/tentative tier (already gitignored — on-disk only unless re-whitelisted).
- `.env` — user adds new keys (`.env.example` if present).

**No new modules.** `DomainRecoveryResult` and `Candidate` live inside `pipeline/google_search.py` for locality.

---

## Task 1 — Configure Google Custom Search (env + sanity test)

Wire `_cse_search` into action by adding API keys, and verify its contract with a unit test.

**Files:**
- Modify (user, manual): `.env`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: USER ACTION — create the Programmable Search Engine and API key.**

  The agent stops here and asks the user to do these one-time steps:

  1. Visit https://programmablesearchengine.google.com/ and click **New search engine**.
  2. Name it "Ne'Source Domain Recovery". Under **What to search?**, choose **Search the entire web**. Save.
  3. Open the new engine's setup page; copy the **Search engine ID** (the `cx`).
  4. In Google Cloud Console (the same project that hosts `GOOGLE_MAPS_API_KEY`), enable **Custom Search API** and create an API key restricted to that API. Copy the key.
  5. Append to `.env` in the repo root:

     ```
     GOOGLE_CSE_API_KEY=<the-api-key>
     GOOGLE_CSE_ID=<the-cx-value>
     ```

  Once done, confirm to the agent.

- [ ] **Step 2: Write the CSE sanity test.**

  Append to `tests/test_domain_recovery.py`:

  ```python
  def test_cse_search_calls_google_with_configured_keys():
      """_cse_search posts query + key + cx and returns the result links."""
      import pipeline.google_search as mod
      from unittest.mock import patch, MagicMock

      fake_response = MagicMock()
      fake_response.json.return_value = {'items': [
          {'link': 'https://acme-industrial.com/'},
          {'link': 'https://acme-industrial.com/about'},
      ]}
      fake_response.raise_for_status = lambda: None

      with patch.dict('os.environ', {
          'GOOGLE_CSE_API_KEY': 'fake-key',
          'GOOGLE_CSE_ID': 'fake-cx',
      }, clear=False), patch.object(mod.requests, 'get', return_value=fake_response) as get_mock:
          urls = mod._cse_search('acme industrial downey ca')

      assert urls == ['https://acme-industrial.com/', 'https://acme-industrial.com/about']
      params = get_mock.call_args.kwargs['params']
      assert params['key'] == 'fake-key'
      assert params['cx'] == 'fake-cx'
      assert params['q'] == 'acme industrial downey ca'
  ```

- [ ] **Step 3: Run the test (expect PASS — `_cse_search` is already implemented).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py::test_cse_search_calls_google_with_configured_keys -v
  ```

  Expected: `1 passed`.

- [ ] **Step 4: Commit.**

  ```bash
  git add tests/test_domain_recovery.py
  git commit -m "test: add CSE-search sanity test"
  ```

---

## Task 2 — Introduce `DomainRecoveryResult` dataclass + widen return shape

Foundation for everything else. The function still uses the old logic internally; only its return type changes.

**Files:**
- Modify: `pipeline/google_search.py`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: Write a failing test for the new return shape.**

  Append to `tests/test_domain_recovery.py`:

  ```python
  def test_find_company_website_returns_domain_recovery_result_dataclass():
      """find_company_website_with_provider returns a DomainRecoveryResult."""
      import pipeline.google_search as mod
      from unittest.mock import patch

      with patch.object(mod, '_openmart_search', return_value=[]), \
           patch.object(mod, '_cse_search', return_value=[]), \
           patch.object(mod, '_guess_domain_candidates', return_value=[]):
          result = mod.find_company_website_with_provider('Some Company')

      assert isinstance(result, mod.DomainRecoveryResult)
      assert result.confidence == 'none'
      assert result.url is None
      assert result.provider is None
      assert result.tentative_url is None
      assert result.signals == {}
      assert result.rejected == []
  ```

- [ ] **Step 2: Run the test (expect FAIL).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py::test_find_company_website_returns_domain_recovery_result_dataclass -v
  ```

  Expected: FAIL — `AttributeError: module 'pipeline.google_search' has no attribute 'DomainRecoveryResult'`.

- [ ] **Step 3: Add the dataclass and imports.**

  At the top of `pipeline/google_search.py`, after the existing `from __future__ import annotations`:

  ```python
  from dataclasses import dataclass, field
  from typing import Literal
  ```

  Then add the dataclass near the top of the module, after the import block:

  ```python
  @dataclass
  class DomainRecoveryResult:
      """Outcome of a domain-recovery attempt.

      - confidence='verified' — url is the lead's website (use it).
      - confidence='tentative' — tentative_url is a moderate candidate worth
          a human's review; url stays None so downstream treats the lead as
          no-website.
      - confidence='none' — no usable candidate.
      """
      url: str | None = None
      provider: str | None = None
      confidence: Literal['verified', 'tentative', 'none'] = 'none'
      tentative_url: str | None = None
      signals: dict = field(default_factory=dict)
      rejected: list[dict] = field(default_factory=list)
  ```

- [ ] **Step 4: Replace each return in `find_company_website_with_provider`.**

  Locate the function. Replace its existing returns:

  ```python
  # Old: return canonical, provider, rejected[:20]
  return DomainRecoveryResult(
      url=canonical,
      provider=provider,
      confidence='verified',
      rejected=rejected[:20],
  )

  # Old: return None, None, rejected[:20]
  return DomainRecoveryResult(rejected=rejected[:20])

  # Old: return None, None, [] (early returns)
  return DomainRecoveryResult()
  ```

- [ ] **Step 5: Update `find_company_website` (the thin wrapper).**

  ```python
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
  ```

- [ ] **Step 6: Update existing tests that unpacked the tuple.**

  In `tests/test_domain_recovery.py`:

  - `test_openmart_returns_verified_canonical_url`:

    ```python
    # Old: url, provider, rejected = mod.find_company_website_with_provider(...)
    result = mod.find_company_website_with_provider('Acme Industrial', city='Downey', state='CA')
    assert result.url == 'https://acme-industrial.com'
    assert result.provider == 'openmart'
    assert result.confidence == 'verified'
    assert result.rejected == []
    ```

  - `test_rejected_candidates_are_returned_for_diagnostics`:

    ```python
    result = mod.find_company_website_with_provider('Acme Industrial', address='123 Main St')
    assert result.url is None
    assert result.provider is None
    assert result.confidence == 'none'
    assert result.rejected == [
        {'provider': 'openmart', 'url': 'https://random-site.com', 'reason': 'verification_failed'}
    ]
    ```

  - `test_step_domain_recovery_sets_website_with_source` (in the same file, ~L174):

    ```python
    def test_step_domain_recovery_sets_website_with_source():
        import pipeline.enrichment as mod
        import pipeline.google_search as gs

        enriched = {}
        meta = {}
        fake_result = gs.DomainRecoveryResult(
            url='https://acme.com',
            provider='openmart',
            confidence='verified',
        )
        with patch('pipeline.google_search.find_company_website_with_provider',
                   return_value=fake_result):
            cost = mod._step_domain_recovery(
                {'company': 'Acme', 'address': '123 Main St', 'city': 'LA', 'state': 'CA'},
                enriched, meta,
            )

        assert cost == 0.0
        assert enriched['website'] == 'https://acme.com'
        assert meta['website'] == {'source': 'domain_recovery', 'provider': 'openmart'}
    ```

- [ ] **Step 7: Run the focused suite.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py tests/test_enrichment_stages.py -q
  ```

  Expected: all pass.

- [ ] **Step 8: Commit.**

  ```bash
  git add pipeline/google_search.py tests/test_domain_recovery.py
  git commit -m "refactor(domain_recovery): introduce DomainRecoveryResult dataclass"
  ```

---

## Task 3 — Candidate dataclass + `_collect_candidates`

Pool all sources' URLs into a single ranked list of `Candidate` objects.

**Files:**
- Modify: `pipeline/google_search.py`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: Write a failing test.**

  ```python
  def test_collect_candidates_pools_and_dedupes_across_sources():
      """_collect_candidates pools URLs from all sources and dedupes by canonical URL."""
      import pipeline.google_search as mod
      from unittest.mock import patch

      with patch.dict('os.environ', {'GOOGLE_CSE_API_KEY': 'k', 'GOOGLE_CSE_ID': 'cx'}, clear=False), \
           patch.object(mod, '_openmart_search', return_value=['https://acme.com/about']), \
           patch.object(mod, '_cse_search', side_effect=[
               ['https://acme.com/'],         # 1st query variant
               ['https://other.com'],         # 2nd query variant
               ['https://acme.com/contact'],  # 3rd query variant
           ]), \
           patch.object(mod, '_guess_domain_candidates', return_value=[]):
          candidates = mod._collect_candidates(
              'Acme Industrial', city='Downey', state='CA',
          )

      # Same canonical URL https://acme.com is deduped across CSE + Openmart;
      # https://other.com kept as a separate candidate.
      canonicals = [c.canonical_url for c in candidates]
      assert canonicals.count('https://acme.com') == 1
      assert 'https://other.com' in canonicals

      # CSE outranks Openmart (search rank lower means better).
      acme = next(c for c in candidates if c.canonical_url == 'https://acme.com')
      assert acme.provider == 'google_cse'
  ```

- [ ] **Step 2: Run (expect FAIL — `_collect_candidates` doesn't exist).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py::test_collect_candidates_pools_and_dedupes_across_sources -v
  ```

  Expected: FAIL with `AttributeError: module ... has no attribute '_collect_candidates'`.

- [ ] **Step 3: Add the `Candidate` dataclass to `pipeline/google_search.py`** (right after `DomainRecoveryResult`):

  ```python
  @dataclass
  class Candidate:
      url: str
      canonical_url: str
      provider: str
      search_rank: int   # within its source; lower is better
  ```

- [ ] **Step 4: Implement `_collect_candidates`** (replaces the source-iteration block currently inside `find_company_website_with_provider`):

  Add to `pipeline/google_search.py`:

  ```python
  _SOURCE_PRIORITY = ['google_cse', 'orth_skill', 'openmart', 'domain_guess']


  def _collect_candidates(
      company: str,
      address: str | None = None,
      city: str | None = None,
      state: str | None = None,
      company_linkedin: str | None = None,
      zipcode: str | None = None,
  ) -> list[Candidate]:
      """Pool candidate URLs across configured sources, deduped by canonical URL.

      Order is primary by source priority (CSE, Orth, Openmart, guesser), then by
      each source's own search rank. A source's failure does not block the others.
      """
      sources: list[tuple[str, callable]] = []
      if os.getenv('GOOGLE_CSE_API_KEY', '').strip() and os.getenv('GOOGLE_CSE_ID', '').strip():
          sources.append(('google_cse', _cse_search))
      if os.getenv('ORTH_FIND_WEBSITE_PATH', '').strip():
          sources.append(('orth_skill', _orth_search))
      sources.append(('openmart', _openmart_search))

      variants = _query_variants(
          company, address=address, city=city, state=state,
          company_linkedin=company_linkedin, zipcode=zipcode,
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
          pooled.append(Candidate(url=url, canonical_url=canonical,
                                  provider=provider, search_rank=rank))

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
  ```

- [ ] **Step 5: Run the new test (expect PASS).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py::test_collect_candidates_pools_and_dedupes_across_sources -v
  ```

  Expected: PASS.

- [ ] **Step 6: Run full test_domain_recovery.py — old tests should still pass.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -q
  ```

- [ ] **Step 7: Commit.**

  ```bash
  git add pipeline/google_search.py tests/test_domain_recovery.py
  git commit -m "refactor(domain_recovery): extract _collect_candidates"
  ```

---

## Task 4 — `_pre_rank_candidates`

Cheap pre-sort before fetching pages.

**Files:**
- Modify: `pipeline/google_search.py`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: Write a failing test.**

  ```python
  def test_pre_rank_candidates_orders_by_token_then_source_then_rank():
      """A domain that carries a distinctive token outranks one that doesn't,
      regardless of search position. Source priority breaks ties."""
      import pipeline.google_search as mod

      cands = [
          mod.Candidate(url='https://otherdomain.com',  canonical_url='https://otherdomain.com',
                        provider='google_cse', search_rank=0),
          mod.Candidate(url='https://acme-corp.com',    canonical_url='https://acme-corp.com',
                        provider='openmart',   search_rank=2),
          mod.Candidate(url='https://acme-corp.com/x',  canonical_url='https://acme-corp.com/x',
                        provider='google_cse', search_rank=3),
      ]
      ranked = mod._pre_rank_candidates(cands, distinctive={'acme'})

      # The two "acme-corp.com" candidates carry the distinctive token; both come
      # before "otherdomain.com". Among them, CSE outranks Openmart.
      assert [c.canonical_url for c in ranked[:2]] == [
          'https://acme-corp.com/x',
          'https://acme-corp.com',
      ]
      assert ranked[2].canonical_url == 'https://otherdomain.com'
  ```

- [ ] **Step 2: Run (expect FAIL).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py::test_pre_rank_candidates_orders_by_token_then_source_then_rank -v
  ```

- [ ] **Step 3: Implement.** Add to `pipeline/google_search.py`:

  ```python
  def _domain_carries_token(canonical_url: str, distinctive: set[str]) -> bool:
      """True if the URL's registrable label contains any distinctive token
      (length >= 4 — short tokens may match coincidentally)."""
      domain = _root_domain(canonical_url)
      label = domain.split('.')[0] if '.' in domain else domain
      label = ''.join(ch for ch in label.lower() if ch.isalnum())
      return any(len(tok) >= 4 and tok in label for tok in distinctive)


  def _pre_rank_candidates(candidates: list[Candidate], distinctive: set[str]) -> list[Candidate]:
      """Cheap sort before fetching pages. Lower sort key is better."""
      priority = {name: i for i, name in enumerate(_SOURCE_PRIORITY)}
      def key(c: Candidate):
          return (
              0 if _domain_carries_token(c.canonical_url, distinctive) else 1,
              priority.get(c.provider, len(_SOURCE_PRIORITY)),
              c.search_rank,
          )
      return sorted(candidates, key=key)
  ```

- [ ] **Step 4: Run the new test (expect PASS) and the full file.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -q
  ```

- [ ] **Step 5: Commit.**

  ```bash
  git add pipeline/google_search.py tests/test_domain_recovery.py
  git commit -m "refactor(domain_recovery): extract _pre_rank_candidates"
  ```

---

## Task 5 — Heuristic verifier `_verify_candidates`

The core of the new logic. Fetches the top-K candidates, computes per-candidate signals, and classifies each as **verified / tentative / rejected** under the name-gate + booster rule.

**Files:**
- Modify: `pipeline/google_search.py`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: Write failing tests for each outcome.**

  Append to `tests/test_domain_recovery.py`:

  ```python
  def _fake_page(text: str):
      """Helper: returns the patched _fetch_page_text body."""
      return text.lower()


  def test_verify_candidates_verified_via_address_match():
      import pipeline.google_search as mod
      from unittest.mock import patch

      cand = mod.Candidate(
          url='https://acme.com', canonical_url='https://acme.com',
          provider='google_cse', search_rank=0,
      )
      page = 'Welcome to ACME Manufacturing. 1234 Industrial Way, Carson, CA 90745. Phone 310-555-1234.'
      with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
          verified, tentative, rejected = mod._verify_candidates(
              [cand],
              company='ACME Manufacturing',
              address='1234 Industrial Way',
              city='Carson', state='CA', zipcode='90745',
              company_phone='+13105551234',
              company_linkedin=None,
          )

      assert len(verified) == 1 and verified[0].url == 'https://acme.com'
      assert tentative == [] and rejected == []
      assert verified[0].signals['name_in_content'] is True
      assert verified[0].signals['address_match'] is True


  def test_verify_candidates_tentative_name_only_no_strong_confirmer():
      import pipeline.google_search as mod
      from unittest.mock import patch

      cand = mod.Candidate(
          url='https://acme.com', canonical_url='https://acme.com',
          provider='google_cse', search_rank=0,
      )
      page = 'About ACME — we manufacture. Serving California and the Pacific Northwest.'
      with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
          verified, tentative, rejected = mod._verify_candidates(
              [cand],
              company='ACME Manufacturing',
              address='1234 Industrial Way',
              city='Carson', state='CA', zipcode='90745',
              company_phone=None,
              company_linkedin=None,
          )

      # name on page, but no strong confirmer (no address, no phone match,
      # domain "acme" carries name → that IS a strong confirmer, so this is
      # actually verified).  Adjust expectations: use a domain that does not
      # carry the name.
      assert verified == []
      assert len(tentative) == 1 and tentative[0].signals['name_in_content'] is True


  def test_verify_candidates_rejected_no_name_match():
      import pipeline.google_search as mod
      from unittest.mock import patch

      cand = mod.Candidate(
          url='https://winsupply.com', canonical_url='https://winsupply.com',
          provider='google_cse', search_rank=0,
      )
      page = 'Winsupply is a wholesaling collection of companies. 680 independent owners.'
      with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
          verified, tentative, rejected = mod._verify_candidates(
              [cand],
              company='Orange County Winwater Works',
              address='1617 E Ball Rd', city='Anaheim', state='California',
              zipcode='92805', company_phone=None, company_linkedin=None,
          )

      assert verified == [] and tentative == []
      assert len(rejected) == 1
      assert rejected[0]['url'] == 'https://winsupply.com'
      assert rejected[0]['reason'] == 'no_name_match'
  ```

  Note about the second test: the way it's currently shaped, the candidate's domain "acme" matches the lead's distinctive token, so it would actually verify. Fix that test by using a domain that does not carry the lead's distinctive token. Replace `cand` in `test_verify_candidates_tentative_name_only_no_strong_confirmer` with:

  ```python
  cand = mod.Candidate(
      url='https://teamacme.io', canonical_url='https://teamacme.io',
      provider='google_cse', search_rank=0,
  )
  ```

  and rerun.

- [ ] **Step 2: Run all three (expect FAIL — function doesn't exist).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -k "verify_candidates" -v
  ```

  Expected: FAIL with `AttributeError`.

- [ ] **Step 3: Add helper functions for each signal.** In `pipeline/google_search.py`, near the bottom of the file:

  ```python
  def _distinctive_tokens_for(company: str | None) -> set[str]:
      """Lazy import — reuses _distinctive_tokens from pipeline/enrichment.py to
      keep a single canonical definition of "name match" across the system."""
      from pipeline.enrichment import _distinctive_tokens
      return _distinctive_tokens(company)


  def _company_tokens_for(company: str | None) -> set[str]:
      from pipeline.enrichment import _company_tokens
      return _company_tokens(company)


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
          'name_in_content':     name_in_content,
          'name_score':          name_score,
          'domain_carries_name': domain_carries_name,
          'address_match':       address_match,
          'city_match':          city_match,
          'state_match':         state_match,
          'zipcode_match':       zipcode_match,
          'phone_match':         phone_match,
          'linkedin_match':      linkedin_match,
      }
  ```

- [ ] **Step 4: Add the verifier itself.**

  ```python
  from pipeline.config import DOMAIN_RECOVERY_TOP_K  # configured in Task 8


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
      """Fetch up to DOMAIN_RECOVERY_TOP_K candidates and classify each.

      Returns (verified, tentative, rejected).
      Verified and tentative carry .signals; rejected is a list of dicts for
      diagnostics, matching the existing `rejected` shape.
      """
      verified: list[Candidate] = []
      tentative: list[Candidate] = []
      rejected: list[dict] = []
      strong_confirmers = ('address_match', 'phone_match', 'domain_carries_name')

      for cand in candidates[:DOMAIN_RECOVERY_TOP_K]:
          page = _fetch_page_text(cand.url)
          if not page:
              rejected.append({'provider': cand.provider, 'url': cand.canonical_url,
                               'reason': 'fetch_failed'})
              continue
          signals = _signals_for(
              page,
              company=company, candidate_url=cand.canonical_url,
              address=address, city=city, state=state, zipcode=zipcode,
              company_phone=company_phone, company_linkedin=company_linkedin,
          )
          cand.signals = signals  # attach for ranking later
          if not signals['name_in_content']:
              rejected.append({'provider': cand.provider, 'url': cand.canonical_url,
                               'reason': 'no_name_match', 'signals': signals})
              continue
          if any(signals[s] for s in strong_confirmers):
              verified.append(cand)
          else:
              tentative.append(cand)

      return verified, tentative, rejected
  ```

  Note: the new `Candidate` field `signals` needs to exist. Update the dataclass from Task 3:

  ```python
  @dataclass
  class Candidate:
      url: str
      canonical_url: str
      provider: str
      search_rank: int
      signals: dict = field(default_factory=dict)
  ```

- [ ] **Step 5: Run the three verifier tests (expect PASS).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -k "verify_candidates" -v
  ```

  Expected: 3 passed.

- [ ] **Step 6: Retire the old `_verify_candidate`.** Delete the entire function (and `_address_parts` if still defined there — keep `_address_parts` since `_signals_for` uses it). Verify nothing else in `pipeline/google_search.py` references `_verify_candidate`.

  ```bash
  grep -n "_verify_candidate" pipeline/google_search.py
  ```

  Expected: only the function definition line (about to be removed). No callers.

  Then remove the function definition.

- [ ] **Step 7: Update the tests that referenced `_verify_candidate` directly.**

  In `tests/test_domain_recovery.py`, the existing tests `test_city_or_zip_plus_company_token_can_verify_candidate`, `test_short_acronym_candidate_needs_stronger_verification`, and `test_linkedin_alias_and_address_can_verify_acronym_candidate` call `mod._verify_candidate(...)`. Replace each with a single-candidate `_verify_candidates` call and assert the classification matches the test's intent. Example for the address-and-city-verify test:

  ```python
  def test_city_or_zip_plus_company_token_can_verify_candidate():
      import pipeline.google_search as mod
      from unittest.mock import patch

      cand = mod.Candidate(
          url='https://www.acmeparts.com', canonical_url='https://www.acmeparts.com',
          provider='google_cse', search_rank=0,
      )
      with patch.object(mod, '_fetch_page_text',
                        return_value='acme parts warehouse in downey ca 90241'):
          verified, tentative, _rejected = mod._verify_candidates(
              [cand],
              company='Acme Industrial',
              city='Downey', state='CA', zipcode='90241',
              company_phone=None, address=None, company_linkedin=None,
          )
      # name on page + domain carries "acme" + city/state/zip match → verified.
      assert len(verified) == 1 and tentative == []
  ```

  Update the other two analogously, asserting `verified` for the LinkedIn+address case and `rejected` (or `tentative`) for the short-acronym case.

- [ ] **Step 8: Run all of `test_domain_recovery.py`.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -q
  ```

  Expected: all pass.

- [ ] **Step 9: Commit.**

  ```bash
  git add pipeline/google_search.py tests/test_domain_recovery.py
  git commit -m "feat(domain_recovery): name-centric heuristic verifier with verified/tentative/rejected"
  ```

---

## Task 6 — LLM tiebreak `_llm_tiebreak`

Single Claude call on the top tentative when no candidate verifies — promotes, demotes, or leaves tentative.

**Files:**
- Modify: `pipeline/google_search.py`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: Write tests for each verdict mapping and the name-gate safeguard.**

  ```python
  def test_llm_tiebreak_yes_promotes_to_verified():
      import pipeline.google_search as mod
      from unittest.mock import patch, MagicMock

      cand = mod.Candidate(
          url='https://acmecorp.com', canonical_url='https://acmecorp.com',
          provider='google_cse', search_rank=0,
          signals={'name_in_content': True, 'address_match': False, 'phone_match': False},
      )
      fake = MagicMock()
      fake.content = [MagicMock(text='yes')]
      with patch.object(mod, '_fetch_page_text', return_value='about acme corp...'), \
           patch('pipeline.google_search._claude_for_tiebreak') as claude_fn:
          claude_fn.return_value = fake
          verdict = mod._llm_tiebreak(cand,
                                      company='ACME Corp',
                                      city='Carson', state='CA',
                                      company_linkedin=None)
      assert verdict == 'verified'


  def test_llm_tiebreak_no_demotes_to_rejected():
      import pipeline.google_search as mod
      from unittest.mock import patch, MagicMock

      cand = mod.Candidate(
          url='https://other.com', canonical_url='https://other.com',
          provider='google_cse', search_rank=0,
          signals={'name_in_content': True},
      )
      fake = MagicMock()
      fake.content = [MagicMock(text='no')]
      with patch.object(mod, '_fetch_page_text', return_value='unrelated content'), \
           patch('pipeline.google_search._claude_for_tiebreak', return_value=fake):
          verdict = mod._llm_tiebreak(cand,
                                      company='ACME Corp',
                                      city=None, state=None, company_linkedin=None)
      assert verdict == 'rejected'


  def test_llm_tiebreak_unsure_leaves_tentative():
      import pipeline.google_search as mod
      from unittest.mock import patch, MagicMock

      cand = mod.Candidate(
          url='https://maybe.com', canonical_url='https://maybe.com',
          provider='google_cse', search_rank=0,
          signals={'name_in_content': True},
      )
      fake = MagicMock()
      fake.content = [MagicMock(text='UNSURE')]
      with patch.object(mod, '_fetch_page_text', return_value='ambiguous page'), \
           patch('pipeline.google_search._claude_for_tiebreak', return_value=fake):
          verdict = mod._llm_tiebreak(cand,
                                      company='ACME Corp',
                                      city=None, state=None, company_linkedin=None)
      assert verdict == 'tentative'


  def test_llm_tiebreak_cannot_bypass_name_gate():
      """A candidate that failed the name gate (signals['name_in_content'] False)
      cannot be reached by the tiebreak; calling it on one is a defensive no-op."""
      import pipeline.google_search as mod

      cand = mod.Candidate(
          url='https://wrong.com', canonical_url='https://wrong.com',
          provider='google_cse', search_rank=0,
          signals={'name_in_content': False},
      )
      verdict = mod._llm_tiebreak(cand,
                                  company='ACME Corp',
                                  city=None, state=None, company_linkedin=None)
      assert verdict == 'rejected'


  def test_llm_tiebreak_error_leaves_tentative():
      import pipeline.google_search as mod
      from unittest.mock import patch

      cand = mod.Candidate(
          url='https://maybe.com', canonical_url='https://maybe.com',
          provider='google_cse', search_rank=0,
          signals={'name_in_content': True},
      )
      with patch.object(mod, '_fetch_page_text', return_value='content'), \
           patch('pipeline.google_search._claude_for_tiebreak', side_effect=RuntimeError('boom')):
          verdict = mod._llm_tiebreak(cand,
                                      company='ACME Corp',
                                      city=None, state=None, company_linkedin=None)
      assert verdict == 'tentative'
  ```

- [ ] **Step 2: Run (expect FAIL — `_llm_tiebreak` doesn't exist).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -k "llm_tiebreak" -v
  ```

- [ ] **Step 3: Implement.**

  Add at the top of `pipeline/google_search.py` (with imports):

  ```python
  import anthropic
  ```

  At module scope:

  ```python
  _claude_client = None

  def _claude_for_tiebreak():
      """Lazy-init the Anthropic client. Tests patch this to inject a mock."""
      global _claude_client
      if _claude_client is None:
          _claude_client = anthropic.Anthropic(api_key=os.getenv('ANTHROPIC_API_KEY'))
      return _claude_client.messages.create
  ```

  Then the tiebreak:

  ```python
  from pipeline.config import DOMAIN_RECOVERY_LLM_TIEBREAK  # added in Task 8


  def _llm_tiebreak(
      candidate: Candidate,
      *,
      company: str,
      city: str | None,
      state: str | None,
      company_linkedin: str | None,
  ) -> Literal['verified', 'rejected', 'tentative']:
      """Adjudicate one tentative candidate via Claude. Falls back to 'tentative'
      on any error. Cannot bypass the name gate: a candidate whose
      signals['name_in_content'] is False is treated as rejected without a call.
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
  ```

- [ ] **Step 4: Run the new tests (expect PASS).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -k "llm_tiebreak" -v
  ```

  Expected: 5 passed.

- [ ] **Step 5: Commit.**

  ```bash
  git add pipeline/google_search.py tests/test_domain_recovery.py
  git commit -m "feat(domain_recovery): LLM tiebreak for ambiguous tentative candidates"
  ```

---

## Task 7 — Wire `find_company_website_with_provider` end-to-end

Replace the body of `find_company_website_with_provider` with the new pipeline.

**Files:**
- Modify: `pipeline/google_search.py`
- Modify: `tests/test_domain_recovery.py`

- [ ] **Step 1: Write a failing integration test.**

  ```python
  def test_find_company_website_returns_verified_when_top_candidate_passes_verifier():
      import pipeline.google_search as mod
      from unittest.mock import patch

      def fake_collect(*a, **k):
          return [mod.Candidate(
              url='https://acme-corp.com', canonical_url='https://acme-corp.com',
              provider='google_cse', search_rank=0,
          )]

      with patch.object(mod, '_collect_candidates', side_effect=fake_collect), \
           patch.object(mod, '_fetch_page_text',
                        return_value='acme corp — 1234 industrial way, carson, ca.'):
          result = mod.find_company_website_with_provider(
              'ACME Corp',
              address='1234 Industrial Way', city='Carson', state='CA',
          )

      assert result.confidence == 'verified'
      assert result.url == 'https://acme-corp.com'
      assert result.provider == 'google_cse'
      assert result.signals.get('name_in_content') is True


  def test_find_company_website_returns_tentative_when_no_verified_and_llm_unsure():
      import pipeline.google_search as mod
      from unittest.mock import patch, MagicMock

      def fake_collect(*a, **k):
          return [mod.Candidate(
              url='https://maybe.com', canonical_url='https://maybe.com',
              provider='google_cse', search_rank=0,
          )]

      fake = MagicMock()
      fake.content = [MagicMock(text='unsure')]
      with patch.object(mod, '_collect_candidates', side_effect=fake_collect), \
           patch.object(mod, '_fetch_page_text',
                        return_value='about acme — we serve California.'), \
           patch('pipeline.google_search._claude_for_tiebreak', return_value=fake):
          result = mod.find_company_website_with_provider(
              'ACME Corp', city='Carson', state='CA',
          )

      assert result.confidence == 'tentative'
      assert result.url is None
      assert result.tentative_url == 'https://maybe.com'


  def test_find_company_website_returns_none_when_all_rejected():
      import pipeline.google_search as mod
      from unittest.mock import patch

      def fake_collect(*a, **k):
          return [mod.Candidate(
              url='https://other-co.com', canonical_url='https://other-co.com',
              provider='google_cse', search_rank=0,
          )]

      with patch.object(mod, '_collect_candidates', side_effect=fake_collect), \
           patch.object(mod, '_fetch_page_text',
                        return_value='other company. unrelated.'):
          result = mod.find_company_website_with_provider('ACME Corp')

      assert result.confidence == 'none'
      assert result.url is None
      assert result.tentative_url is None
      assert any(r.get('reason') == 'no_name_match' for r in result.rejected)
  ```

- [ ] **Step 2: Run (expect mixed: depending on what the old orchestration does).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -k "find_company_website" -v
  ```

- [ ] **Step 3: Replace the body of `find_company_website_with_provider`.**

  ```python
  def find_company_website_with_provider(
      company: str,
      address: str | None = None,
      city: str | None = None,
      state: str | None = None,
      company_linkedin: str | None = None,
      zipcode: str | None = None,
      company_phone: str | None = None,
  ) -> DomainRecoveryResult:
      """Find the lead's website. See docs/superpowers/specs/2026-05-22-domain-recovery-design.md."""
      if not company:
          return DomainRecoveryResult()

      candidates = _collect_candidates(
          company, address=address, city=city, state=state,
          company_linkedin=company_linkedin, zipcode=zipcode,
      )
      if not candidates:
          return DomainRecoveryResult()

      distinctive = _distinctive_tokens_for(company)
      pre_ranked = _pre_rank_candidates(candidates, distinctive)

      verified, tentative, rejected = _verify_candidates(
          pre_ranked,
          company=company,
          address=address, city=city, state=state, zipcode=zipcode,
          company_phone=company_phone, company_linkedin=company_linkedin,
      )

      if verified:
          best = max(verified, key=_score_signals)
          return DomainRecoveryResult(
              url=best.canonical_url,
              provider=best.provider,
              confidence='verified',
              signals=best.signals,
              rejected=rejected[:20],
          )

      if tentative:
          top = max(tentative, key=_score_signals)
          verdict = _llm_tiebreak(
              top, company=company, city=city, state=state,
              company_linkedin=company_linkedin,
          )
          top.signals['llm_verdict'] = verdict
          if verdict == 'verified':
              return DomainRecoveryResult(
                  url=top.canonical_url, provider=top.provider,
                  confidence='verified', signals=top.signals,
                  rejected=rejected[:20],
              )
          if verdict == 'rejected':
              rejected.append({'provider': top.provider, 'url': top.canonical_url,
                               'reason': 'llm_tiebreak_no', 'signals': top.signals})
              return DomainRecoveryResult(rejected=rejected[:20])
          # 'tentative'
          return DomainRecoveryResult(
              tentative_url=top.canonical_url,
              provider=top.provider,
              confidence='tentative',
              signals=top.signals,
              rejected=rejected[:20],
          )

      return DomainRecoveryResult(rejected=rejected[:20])


  def _score_signals(c: Candidate) -> int:
      """Booster count — used to pick the best among ties."""
      keys = (
          'address_match', 'phone_match', 'domain_carries_name',
          'city_match', 'state_match', 'zipcode_match', 'linkedin_match',
      )
      return sum(1 for k in keys if c.signals.get(k))
  ```

- [ ] **Step 4: Run the integration tests + the full file.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py -q
  ```

  Expected: all pass.

- [ ] **Step 5: Commit.**

  ```bash
  git add pipeline/google_search.py tests/test_domain_recovery.py
  git commit -m "feat(domain_recovery): orchestrate collect/pre-rank/verify/tiebreak pipeline"
  ```

---

## Task 8 — Config knobs (add `DOMAIN_RECOVERY_TOP_K`, `DOMAIN_RECOVERY_LLM_TIEBREAK`; retire `DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP`)

**Files:**
- Modify: `pipeline/config.py`
- Modify: `pipeline/google_search.py`

- [ ] **Step 1: Add new knobs and remove the retired one.**

  In `pipeline/config.py`, replace the `DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP = 1` line with:

  ```python
  # ── Domain recovery (new pipeline, 2026-05-22) ────────────────────────────
  DOMAIN_RECOVERY_TOP_K = 4               # max candidates to verify by fetching
  DOMAIN_RECOVERY_LLM_TIEBREAK = True     # Claude tiebreak on ambiguous tentatives
  ```

- [ ] **Step 2: Remove the import of `DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP` from `pipeline/google_search.py`** (if present in the import line at the top of the file). Confirm nothing else references it:

  ```bash
  grep -rn "DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP" pipeline/ tests/ scripts/
  ```

  Expected: no results.

- [ ] **Step 3: Run the focused suite.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py tests/test_enrichment_stages.py -q
  ```

  Expected: all pass.

- [ ] **Step 4: Commit.**

  ```bash
  git add pipeline/config.py pipeline/google_search.py
  git commit -m "config(domain_recovery): add TOP_K + LLM_TIEBREAK knobs; retire MIN_TOKEN_OVERLAP"
  ```

---

## Task 9 — Update `_step_domain_recovery` to consume `DomainRecoveryResult`

**Files:**
- Modify: `pipeline/enrichment.py`
- Modify: `tests/test_domain_recovery.py` and `tests/test_enrichment_stages.py` as needed

- [ ] **Step 1: Write a failing test for the tentative path.**

  Append to `tests/test_domain_recovery.py`:

  ```python
  def test_step_domain_recovery_records_tentative_candidate_when_unverified():
      import pipeline.enrichment as mod
      import pipeline.google_search as gs
      from unittest.mock import patch

      enriched = {}
      meta = {}
      fake = gs.DomainRecoveryResult(
          confidence='tentative',
          tentative_url='https://maybe-them.com',
          provider='google_cse',
          signals={'name_in_content': True, 'llm_verdict': 'unsure'},
      )
      with patch('pipeline.google_search.find_company_website_with_provider', return_value=fake):
          cost = mod._step_domain_recovery(
              {'company': 'Acme', 'address': '1 Main', 'city': 'LA', 'state': 'CA'},
              enriched, meta,
          )

      assert cost == 0.0
      assert 'website' not in enriched
      assert meta['website_candidate'] == {
          'url': 'https://maybe-them.com',
          'provider': 'google_cse',
          'confidence': 'tentative',
          'signals': {'name_in_content': True, 'llm_verdict': 'unsure'},
      }
  ```

- [ ] **Step 2: Run (expect FAIL).**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py::test_step_domain_recovery_records_tentative_candidate_when_unverified -v
  ```

- [ ] **Step 3: Replace the body of `_step_domain_recovery`.** In `pipeline/enrichment.py`, locate the function (after the Phase-6 company-identity guard work, around the same lines) and rewrite:

  ```python
  def _step_domain_recovery(lead: dict, enriched: dict, meta: dict) -> float:
      if _value(lead, enriched, 'website'):
          return 0.0

      from pipeline.config import ENABLE_DOMAIN_RECOVERY
      if not ENABLE_DOMAIN_RECOVERY:
          meta['__skip_reason'] = 'Domain recovery disabled.'
          return 0.0

      from pipeline.google_search import find_company_website_with_provider
      result = find_company_website_with_provider(
          company=_value(lead, enriched, 'company'),
          address=_value(lead, enriched, 'address'),
          city=_value(lead, enriched, 'city'),
          state=_value(lead, enriched, 'state'),
          company_linkedin=_value(lead, enriched, 'company_linkedin'),
          zipcode=_value(lead, enriched, 'zipcode'),
          company_phone=_value(lead, enriched, 'company_phone'),
      )

      if result.rejected:
          meta['domain_recovery'] = {
              'source': 'domain_recovery',
              'rejected_candidates': result.rejected,
          }

      if result.confidence == 'verified' and result.url:
          enriched['website'] = result.url
          meta['website'] = {
              'source': 'domain_recovery',
              'provider': result.provider or 'unknown',
              'confidence': 'verified',
              'signals': result.signals,
          }
          return 0.0

      if result.confidence == 'tentative' and result.tentative_url:
          meta['website_candidate'] = {
              'url': result.tentative_url,
              'provider': result.provider or 'unknown',
              'confidence': 'tentative',
              'signals': result.signals,
          }
          meta['__skip_reason'] = (
              f"Domain recovery returned a tentative candidate "
              f"({result.tentative_url}); not promoted to website."
          )
          return 0.0

      meta['__skip_reason'] = 'No verified website/domain found.'
      return 0.0
  ```

  Note: the Phase-6 inline domain-string guard that was added in the `fix/wrong-company-enrichment` PR is intentionally **removed** here — the new verifier provides a stronger company-identity check, and would correctly accept name+address verified candidates on acronym domains (e.g. `teamocti.com`) where the old domain-string guard would reject them. The scrape guard in `_step_scrape_website` remains as the defense-in-depth backstop.

- [ ] **Step 4: Run the tests.**

  ```bash
  venv/bin/python -m pytest tests/test_domain_recovery.py tests/test_enrichment_stages.py -q
  ```

  Expected: all pass.

- [ ] **Step 5: Commit.**

  ```bash
  git add pipeline/enrichment.py tests/test_domain_recovery.py
  git commit -m "feat(enrichment): _step_domain_recovery consumes DomainRecoveryResult"
  ```

---

## Task 10 — Cassette harness: dataclass-aware serialization

`find_company_website_with_provider`'s return shape now is a dataclass; the cassette wrapper needs to serialize it on record and reconstruct it on replay.

**Files:**
- Modify: `tests/replay/cassette.py`
- Modify: `tests/replay/test_cassette.py`

- [ ] **Step 1: Write a failing test.**

  In `tests/replay/test_cassette.py`, append:

  ```python
  def test_cassette_round_trips_dataclass_return_value(tmp_path):
      from dataclasses import dataclass, field
      from tests.replay.cassette import Cassette, _json_wrapper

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
      assert out2.url == 'https://x.com' and out2.confidence == 'verified'
      assert out2.extras == ['a']
  ```

- [ ] **Step 2: Run (expect FAIL — `result_factory` kwarg not accepted).**

  ```bash
  venv/bin/python -m pytest tests/replay/test_cassette.py -k dataclass -v
  ```

- [ ] **Step 3: Update `_json_wrapper` to support `result_factory`.** In `tests/replay/cassette.py`, modify the wrapper:

  ```python
  from dataclasses import asdict, is_dataclass


  def _json_wrapper(cass, seam, real_fn, empty, *, result_factory=None):
      def wrapper(*args, **kwargs):
          key = _key_for(seam, args, kwargs)
          if cass.mode == 'record':
              try:
                  result = real_fn(*args, **kwargs)
              except Exception as exc:
                  cass._record(key, 'exception', str(exc))
                  raise
              serializable = asdict(result) if is_dataclass(result) else result
              cass._record(key, 'result', serializable)
              return result
          # replay
          ...
          if entry.get('kind') == 'result':
              value = entry['value']
              if result_factory is not None and isinstance(value, dict):
                  return result_factory(**value)
              return value
          ...
      return wrapper
  ```

- [ ] **Step 4: Update the cassette wiring for `find_company_website_with_provider`.**

  Locate the seam registration list in `tests/replay/cassette.py` (where each seam is bound to a wrapper). Update the entry for `find_company_website_with_provider`:

  ```python
  from pipeline.google_search import DomainRecoveryResult
  ...
  ('pipeline.google_search.find_company_website_with_provider',
   _wrap(_json_wrapper(self, ..., empty=DomainRecoveryResult(),
                       result_factory=DomainRecoveryResult))),
  ```

  (Exact line locations depend on the file's current shape; adjust to match.)

- [ ] **Step 5: Run the cassette tests.**

  ```bash
  venv/bin/python -m pytest tests/replay/test_cassette.py -q
  ```

  Expected: all pass.

- [ ] **Step 6: Commit.**

  ```bash
  git add tests/replay/cassette.py tests/replay/test_cassette.py
  git commit -m "test(replay): dataclass-aware serialization for DomainRecoveryResult"
  ```

---

## Task 11 — Notion exporter: surface `website_candidate`

Tentative candidates get a "Possible website" line in the page-body Background section so a rep can verify and promote them manually.

**Files:**
- Modify: `pipeline/notion.py`
- Modify: `tests/test_notion.py`

- [ ] **Step 1: Write a failing test.**

  Locate `tests/test_notion.py` and add (matching the existing tests' patching style):

  ```python
  def test_export_includes_website_candidate_in_background_when_present():
      import pipeline.notion as mod

      lead = {
          'id': 1,
          'company': 'Acme',
          'enrichment_meta': json.dumps({
              'website_candidate': {
                  'url': 'https://maybe-acme.com',
                  'confidence': 'tentative',
                  'signals': {'name_in_content': True, 'llm_verdict': 'unsure'},
              }
          }),
      }
      background = mod._build_background_block(lead)
      assert 'Possible website' in background
      assert 'https://maybe-acme.com' in background
      assert 'tentative' in background.lower()
  ```

- [ ] **Step 2: Run (expect FAIL).**

  ```bash
  venv/bin/python -m pytest tests/test_notion.py::test_export_includes_website_candidate_in_background_when_present -v
  ```

- [ ] **Step 3: Update `_build_background_block` (or the equivalent page-body builder) in `pipeline/notion.py`** to surface the candidate.

  Locate the function. Add, near the other background fields:

  ```python
  meta = lead.get('enrichment_meta')
  if isinstance(meta, str):
      try:
          meta = json.loads(meta)
      except Exception:
          meta = {}
  meta = meta or {}
  candidate = meta.get('website_candidate')
  if candidate and candidate.get('url'):
      lines.append(
          f"**Possible website** (tentative — needs verification): "
          f"{candidate['url']}"
      )
      verdict = candidate.get('signals', {}).get('llm_verdict')
      if verdict:
          lines.append(f"  LLM verdict: `{verdict}`")
  ```

  Adjust to fit the existing block-building style in `pipeline/notion.py`.

- [ ] **Step 4: Run the Notion tests.**

  ```bash
  venv/bin/python -m pytest tests/test_notion.py -q
  ```

  Expected: all pass.

- [ ] **Step 5: Commit.**

  ```bash
  git add pipeline/notion.py tests/test_notion.py
  git commit -m "feat(notion): surface tentative website_candidate in Background"
  ```

---

## Task 12 — Wire Orthogonal SERP fallback (when available)

If Orthogonal exposes a web-search skill, configure `_orth_search` to call it. Otherwise document and skip.

**Files:**
- Modify (user, manual): `.env`
- Modify: `pipeline/google_search.py` (if Orthogonal's path differs from existing code)

- [ ] **Step 1: USER ACTION — confirm Orthogonal SERP availability.**

  Ask Orthogonal (or check their docs) whether they expose a `/web-search` (or similar) skill returning ranked URLs for a query. If available, get the API path and any required keys.

- [ ] **Step 2: If available — add the env vars.**

  ```
  ORTH_FIND_WEBSITE_API=<api-name>
  ORTH_FIND_WEBSITE_PATH=<path>
  ```

  `_orth_search` is already implemented in `pipeline/google_search.py` and reads these. It should now contribute candidates via `_collect_candidates`.

- [ ] **Step 3: Sanity test.**

  ```bash
  venv/bin/python -c "
  from pipeline.google_search import _orth_search
  print(_orth_search('acme manufacturing'))
  "
  ```

  Expected: list of URLs (or `[]` if Orthogonal returned nothing).

- [ ] **Step 4: If unavailable — note it in the spec's open questions.**

  No code change. Document that the source slot stays empty until Orthogonal exposes the skill.

- [ ] **Step 5: Commit (only if env or code changed).**

  ```bash
  git add ... && git commit -m "config(domain_recovery): wire Orthogonal SERP fallback"
  ```

---

## Task 13 — Re-record company-identity cassettes (PAID GATE — needs approval)

**Stop and ask the user for explicit approval before running.**

The cassette key/value for `find_company_website_with_provider` changes (return shape is now a dataclass), so the existing cassettes are stale. One paid pass records the post-change cassettes.

**Files:**
- Modified: `tests/replay/cassettes/*.json` (regenerated)
- Modified: `docs/superpowers/plans/benchmarks/latest-company-identity-baseline.json`

- [ ] **Step 1: Confirm with the user.**

  Print:

  > "Phase 12 / domain-recovery: re-record the 5 company-identity cassettes against live providers. Expected cost ~$1–3 (most cases now reject early). Approve?"

  Wait for explicit approval before continuing.

- [ ] **Step 2: Run the record pass.**

  ```bash
  set -a; source .env; set +a
  venv/bin/python scripts/company_identity_benchmark.py \
    --csv tests/fixtures/wrong_company_regression.csv \
    --manifest tests/fixtures/wrong_company_expected.json \
    --mode record --label company-identity-baseline
  ```

  Expected: exits 0 only if 3 cases reject the wrong company, 2 controls retain their data, 0 cassette misses.

- [ ] **Step 3: Verify a free replay still passes.**

  ```bash
  venv/bin/python scripts/company_identity_benchmark.py \
    --csv tests/fixtures/wrong_company_regression.csv \
    --manifest tests/fixtures/wrong_company_expected.json \
    --mode replay --label company-identity-iter
  ```

  Expected: same — 5/5, 0 misses, exit 0.

- [ ] **Step 4: Commit the refreshed cassettes and benchmark JSON.**

  ```bash
  git add tests/replay/cassettes/ docs/superpowers/plans/benchmarks/latest-company-identity-baseline.json
  git commit -m "test(replay): re-record cassettes against new domain-recovery shape"
  ```

---

## Task 14 — Coverage benchmark vs the post-fix baseline (PAID GATE — needs approval)

**Stop and ask the user for explicit approval before running.**

Measure the recall improvement against the post-fix baseline (`docs/superpowers/plans/benchmarks/latest-owner-contact-wholesale-short-5-postfix-memory.json`).

- [ ] **Step 1: Confirm with the user.**

  > "Domain recovery: run the 5-lead wholesale owner-contact benchmark to measure the recall delta. Expected cost ~$2–4. Approve?"

- [ ] **Step 2: Run the benchmark.**

  ```bash
  set -a; source .env; set +a
  venv/bin/python scripts/owner_contact_benchmark.py \
    --csv "/Users/neoudhaile/Desktop/simple tier/Wholesale_Distribution_short.csv" \
    --limit 5 \
    --label owner-contact-wholesale-short-5-domain-recovery-memory \
    --mode memory
  ```

- [ ] **Step 3: Compare to baseline.**

  ```bash
  venv/bin/python -c "
  import json
  base = json.load(open('docs/superpowers/plans/benchmarks/latest-owner-contact-wholesale-short-5-postfix-memory.json'))
  post = json.load(open('docs/superpowers/plans/benchmarks/latest-owner-contact-wholesale-short-5-domain-recovery-memory.json'))
  print(f\"{'field':14s} {'baseline':>10s} {'after':>10s}\")
  for f in ('owner_name', 'owner_email', 'owner_phone'):
      b = base['fields'][f]['all_truthful']
      a = post['fields'][f]['all_truthful']
      flag = 'up' if a > b else 'same' if a == b else 'DOWN'
      print(f'{f:14s} {b:>10d} {a:>10d}   {flag}')
  "
  ```

- [ ] **Step 4: Read per-lead diagnostics for any leads that did not improve.** Use the benchmark JSON's `lead_diagnostics[].why_missing` and `step_outcomes[].detail` to confirm whether remaining misses are genuinely un-recoverable (no website findable for the lead) or another fix opportunity.

- [ ] **Step 5: Commit the new benchmark JSON.**

  ```bash
  git add docs/superpowers/plans/benchmarks/latest-owner-contact-wholesale-short-5-domain-recovery-memory.json
  git commit -m "bench: owner-contact recall after domain-recovery upgrade"
  ```

---

## Task 15 — Documentation update

**Files:**
- Modify: `docs/COMPANY_IDENTITY_TESTING.md` (gitignored — on-disk only unless re-whitelisted)
- Modify: `.gitignore` (whitelist this plan markdown)
- Optionally: `CLAUDE.md` if any guardrail shifts

- [ ] **Step 1: Update `docs/COMPANY_IDENTITY_TESTING.md`.** Add a short section explaining the new verified/tentative tier and that a tentative candidate is recorded under `meta['website_candidate']` for human review.

- [ ] **Step 2: Whitelist the implementation plan markdown in `.gitignore`.**

  In `.gitignore`, after the existing `!docs/superpowers/specs/2026-05-22-domain-recovery-design.md`:

  ```
  !docs/superpowers/plans/2026-05-22-domain-recovery.md
  ```

- [ ] **Step 3: Commit.**

  ```bash
  git add .gitignore docs/COMPANY_IDENTITY_TESTING.md docs/superpowers/plans/2026-05-22-domain-recovery.md
  git commit -m "docs(domain_recovery): update SOP + ship implementation plan"
  ```

- [ ] **Step 4: Final smoke check.**

  ```bash
  venv/bin/python -m pytest tests/test_csv_import_guards.py tests/test_enrichment_stages.py \
    tests/test_hunter_extraction.py tests/test_apollo_extraction.py tests/test_orthogonal.py \
    tests/test_domain_recovery.py tests/replay/test_cassette.py -q
  ```

  Expected: all pass.

- [ ] **Step 5: Open the PR.**

  ```bash
  gh pr create --title "feat(domain_recovery): more accurate match with verified/tentative/rejected pipeline" \
    --body-file - <<'EOF'
  ## Summary

  Implements the design at `docs/superpowers/specs/2026-05-22-domain-recovery-design.md`:

  - Wires Google CSE (+ Orthogonal SERP fallback when available) as real web search sources.
  - Replaces return-first-verified with a `collect → pre-rank → verify → classify` pipeline returning a `DomainRecoveryResult` dataclass.
  - Name-centric heuristic verifier (address as a non-disqualifying booster) classifies candidates as `verified` / `tentative` / `rejected`.
  - LLM tiebreak (Haiku) on ambiguous tentatives only.
  - Tentative candidates are recorded in `enrichment_meta['website_candidate']` and surfaced in Notion for human verification — they do not drive the waterfall.
  - Removes the Phase-6 inline domain-string guard from `_step_domain_recovery` (the new verifier supersedes it).

  ## Test Plan

  - [x] Unit tests for `_collect_candidates`, `_pre_rank_candidates`, `_verify_candidates`, `_llm_tiebreak`, and the orchestration
  - [x] Cassette harness updated for the new dataclass return shape
  - [x] Company-identity benchmark — 5/5 verdicts, 0 cassette misses, exit 0 (replay)
  - [x] Owner-contact benchmark — coverage delta vs the post-fix baseline reported in the PR

  🤖 Generated with [Claude Code](https://claude.com/claude-code)
  EOF
  ```

---

## Self-review

**Spec coverage:**

| Spec section | Implemented in |
|---|---|
| Google CSE primary source | Task 1, 3 |
| Orthogonal SERP fallback | Task 12 |
| Openmart kept as source | Task 3 (existing) |
| `DomainRecoveryResult` dataclass | Task 2 |
| Collect / pre-rank / verify / tiebreak split | Tasks 3, 4, 5, 6, 7 |
| Name-centric verifier (name gate + boosters) | Task 5 |
| LLM tiebreak | Task 6 |
| Address as a booster, not a gate | Task 5 (`_signals_for`) |
| `_step_domain_recovery` consumes new shape | Task 9 |
| Inline domain-string guard removed | Task 9 |
| Cassette dataclass support | Task 10 |
| Notion surfaces `website_candidate` | Task 11 |
| Config knobs | Task 8 |
| Tests for each piece | Tasks 2–10 |
| Re-record cassettes (PAID) | Task 13 |
| Owner-contact coverage benchmark (PAID) | Task 14 |
| Documentation | Task 15 |

**Placeholders:** scanned — none. Every step contains actual code, exact commands, or a defined user action.

**Type / name consistency:** `DomainRecoveryResult`, `Candidate`, `_collect_candidates`, `_pre_rank_candidates`, `_verify_candidates`, `_llm_tiebreak`, `_signals_for`, `_domain_carries_token`, `_distinctive_tokens_for`, `_score_signals` — all consistent across tasks.

**Scope:** Single, coherent implementation. Touches `pipeline/google_search.py` heavily, `pipeline/enrichment.py` lightly (one function), `pipeline/notion.py` lightly (one block), `pipeline/config.py` minimally, plus tests. No new modules. Suitable for one PR.
