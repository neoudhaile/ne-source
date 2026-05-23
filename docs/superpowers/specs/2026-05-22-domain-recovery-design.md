# Domain Recovery — More Accurate Match Design

Date: 2026-05-22

## Goal

Improve the enrichment waterfall's website-finding step so it returns the *correct* website for more leads — driving honest owner-contact coverage upward without re-introducing the wrong-company class of bugs the recent company-identity guard fixed.

Today `pipeline/google_search.py`'s `find_company_website_with_provider` has no real web search wired in: `_cse_search` (Google) and `_orth_search` (Orthogonal) are coded but the `.env` carries neither set of keys, so recovery falls back to Openmart business-record lookups plus a token-concatenation domain guesser, then verifies candidates with a permissive heuristic (one weak token overlap is enough). The result is two failure modes: leads outside Openmart's coverage either get no website at all (downstream owner enrichment is a dead end) or get a confidently-wrong one (Vellano → `chinohills.org`, Catalina → `mhiusa.net`, Raquel → `urmcashandcarry.com`). The identity guard catches the wrong ones now; this work attacks the root by finding the right ones.

## Scope

In scope:

- Wire Google Custom Search as a primary candidate source and Orthogonal-routed search as a fallback.
- Replace return-first-verified with a collect → pre-rank → verify → classify pipeline.
- Replace the permissive heuristic verifier with a name-centric one that produces a three-tier outcome: **verified** (used as the lead's website), **tentative** (recorded for human review, not used to drive enrichment), or **rejected**.
- Add an LLM tiebreak (Haiku) that fires only on ambiguous tentatives.
- Surface the tentative candidate in `enrichment_meta` and the Notion export so a rep can verify and promote it manually.

Out of scope:

- The no-website-lead path — making Apollo people-search / FullEnrich first-class for leads recovery still can't find a domain for. Related lever, separate spec.
- The Google Places `websiteUri` problem (the parent-corp redirect case). Already handled by the existing scrape guard in `_step_scrape_website`.
- Parallelizing the per-candidate fetches — a perf nice-to-have, not required for correctness.
- Modifying the existing company-identity guard, the scrape guard, or the cassette test harness.

## Background

Phase-5 and Phase-9 evidence (recorded under `docs/superpowers/plans/benchmarks/`) show two related failure modes in the current domain recovery:

1. **Wrong-company domain returned.** With no real search, recovery either relies on Openmart's record having the right URL or guesses a domain by concatenating tokens. Verification then accepts the candidate on as little as one weak token overlap. The Vellano / Catalina / Raquel examples above are the same shape: an unrelated company's domain that happens to share a generic industry word with the lead.
2. **Lead has no website at all.** Many SMBs aren't in Openmart's business DB, and the token guesser fails to find them by chance. Downstream owner enrichment (Hunter, Sixtyfour, scrape) all require a domain, so the lead is a dead end.

The fix isn't to loosen verification — the identity guard correctly stops wrong domains from poisoning a lead. The fix is to find *more correct* domains by adding a real search engine, and to verify candidates by the right signal: the company name on the page, not the lead's specific address. A correct website often shows the corporate HQ or a different branch, or no street address at all; address must be a confirming booster, never a gate.

## Per-lead flow

For each lead with `company, address, city, state, linkedin`:

1. **Search.** Run `_query_variants` against each configured source — Google CSE primary, Orthogonal SERP next, Openmart, and the existing token-concatenation guesser last. Pool the candidate URLs, dedupe by canonical domain, and tag each with `(provider, search_rank)`.
2. **Pre-rank.** Sort the pool by `(domain_carries_distinctive_token, source_priority, search_rank)`. Keep the top *K* candidates (default 4) for fetching.
3. **Fetch + score signals.** For each kept candidate, `_fetch_page_text` and compute a signals record (name on page, address match, phone match, domain match, city/state/zip, LinkedIn slug terms).
4. **Classify.** Each candidate is `verified`, `tentative`, or `rejected` under the name-gate + booster rule (below).
5. **Decide.**
   - If ≥ 1 candidate is `verified`, pick the highest-scoring one. Done.
   - If none verified but ≥ 1 `tentative`, run the LLM tiebreak on the top tentative. It promotes (to verified), demotes (to rejected), or leaves it tentative.
   - Otherwise, return nothing.
6. **Return.**
   - `verified` → set `enriched['website']`; record `meta['website']` with `confidence: 'verified'` and the signals matched.
   - `tentative` → leave `website` empty; record `meta['website_candidate']` with confidence + signals + LLM verdict. Downstream behaves as a no-website lead. Notion surfaces the candidate for a human.
   - Nothing → as today.

## Architecture

Single entry point, widened return:

```
find_company_website_with_provider(
    company, address=None, city=None, state=None,
    company_linkedin=None, zipcode=None,
) -> DomainRecoveryResult
```

```python
@dataclass
class DomainRecoveryResult:
    url: str | None              # the website to use (verified) or None
    provider: str | None         # the source that contributed the chosen URL
    confidence: Literal['verified', 'tentative', 'none']
    tentative_url: str | None    # set only when confidence is 'tentative'; the recorded moderate candidate
    signals: dict                # which heuristic signals matched (audit trail)
    rejected: list[dict]         # diagnostics, as today
```

Internals split into clear, independently-testable pieces, all in `pipeline/google_search.py`:

```
find_company_website_with_provider()
  ├── _collect_candidates(company, address, city, state, linkedin, zipcode)
  │       → list[Candidate]            # pooled across sources, deduped
  ├── _pre_rank_candidates(candidates, distinctive_tokens)
  │       → list[Candidate]            # cheap pre-sort
  ├── _verify_candidates(top_k_candidates, lead)
  │       → tuple[verified, tentative, rejected]
  └── _llm_tiebreak(tentative, lead)
          → Literal['verified', 'rejected', 'tentative']
```

A `Candidate` dataclass carries `url, canonical_url, provider, search_rank` through the pipeline; verification adds a `signals` dict on top.

`_step_domain_recovery` in `pipeline/enrichment.py` reads the widened result: a `verified` outcome sets `enriched['website']` and `meta['website']` as today; a `tentative` outcome leaves `website` empty and writes `meta['website_candidate']`; `none` is the existing no-recovery case.

## Search source layering

Sources, in priority order; candidates are pooled across all sources and deduplicated by `_canonical(url)` before pre-ranking.

| Source        | Function                   | Required env                                                      | Notes                                                                                              |
|---------------|----------------------------|-------------------------------------------------------------------|----------------------------------------------------------------------------------------------------|
| Google CSE    | `_cse_search`              | `GOOGLE_CSE_API_KEY`, `GOOGLE_CSE_ID`                             | New primary. Runs `_query_variants`; takes top 8 per query variant.                                |
| Orthogonal    | `_orth_search`             | `ORTHOGONAL_API_KEY`, `ORTH_FIND_WEBSITE_API`, `ORTH_FIND_WEBSITE_PATH` | Fallback when CSE returns nothing or errors. Requires confirming Orthogonal exposes a SERP-style skill; until then the slot is empty. |
| Openmart      | `_openmart_search`         | `ORTHOGONAL_API_KEY` (or x402)                                    | Existing source — kept. Useful for SMBs already in Openmart's business DB.                         |
| Token guesser | `_guess_domain_candidates` | (none)                                                            | Last-resort heuristic; kept. Its blast radius shrinks under the stricter verifier.                 |

`_collect_candidates` calls each source in turn, collects all URLs, filters via `_filter_business_candidates` (social/directory/marketplace rejected), canonicalizes, dedupes, and returns a `list[Candidate]` tagged with `(provider, search_rank)`. A failure in one source does not block the others.

## Heuristic verification

For each fetched candidate, compute a `signals` record:

```python
{
  'name_in_content':      bool,   # any distinctive lead token on the page
  'name_score':           int,    # count of distinctive lead tokens present
  'domain_carries_name':  bool,   # any distinctive lead token in the domain root
  'address_match':        bool,   # street number AND ≥1 street-name token on the page
  'city_match':           bool,
  'state_match':          bool,
  'zipcode_match':        bool,
  'phone_match':          bool,   # lead's company_phone digits, if known, on the page
  'linkedin_match':       bool,   # linkedin slug terms on the page
}
```

Distinctive-token computation reuses **`_distinctive_tokens`** and **`_company_tokens`** from `pipeline/enrichment.py` (the company-identity guard's generic-word-stripped name match). One canonical definition across the whole system — no drift between domain recovery and the guard.

Classification:

- **Verified** — `name_in_content` is true **AND** at least one *strong confirmer* is true: `address_match` **or** `phone_match` **or** `domain_carries_name`.
- **Tentative** — `name_in_content` is true but no strong confirmer hits. (City/state/zip/LinkedIn matches can still be present and are recorded, but they don't promote to verified on their own.)
- **Rejected** — `name_in_content` is false. Logged in `rejected` with the signal record for diagnostics.

When multiple candidates are verified, pick the one with the most signals matched (ties broken by source priority, then search rank). When multiple are tentative, pick the same way for the recorded `tentative_url`.

**Address is a booster, not a gate.** A company whose website shows corporate HQ or no street address still passes if its name is on the page and another booster hits.

## LLM tiebreak

Fires only when:

1. No candidate is `verified`, AND
2. ≥ 1 candidate is `tentative`.

Any verified result short-circuits — no LLM call. Bounded to **one Claude call per lead**, on the top tentative only.

Prompt sketch (Haiku, small max_tokens):

> You are judging whether a website belongs to a specific company.
>
> Lead company: `<company>`
> Lead city / state: `<city, state>`
> Lead LinkedIn slug terms: `<terms>`
>
> Candidate website: `<url>`
> Page excerpt (first ~3000 characters of fetched content): `<text>`
>
> Answer only from the page. If the page is clearly about the lead's company, answer `yes`. If it's clearly a different company, answer `no`. If you can't tell, answer `unsure`. Return ONLY one of those three words.

Verdict mapping:

- `yes` → promote tentative → **verified**
- `no` → demote → **rejected**
- `unsure` → leave **tentative**

Safeguards:

- The LLM cannot bypass the name gate. Only candidates that already showed `name_in_content` reach the tiebreak.
- One call per lead, on one candidate. Bounded cost.
- Gated by `DOMAIN_RECOVERY_LLM_TIEBREAK` (default `True`). Setting it `False` disables the tiebreak entirely — tentatives stay tentative.

## Confidence handling downstream

`enrichment_meta` schema additions (new keys, no breaking changes):

```json
{
  "website": {
    "source": "domain_recovery",
    "provider": "google_cse",
    "confidence": "verified",
    "signals": {"name_in_content": true, "domain_carries_name": true, "address_match": false, "...": "..."}
  },
  "website_candidate": {
    "url": "https://maybethem.com",
    "provider": "google_cse",
    "confidence": "tentative",
    "signals": {"name_in_content": true, "city_match": true, "...": "..."},
    "llm_verdict": "unsure"
  }
}
```

A `tentative` result writes only `website_candidate` — `website` stays empty. The rest of the waterfall behaves as a no-website lead (Hunter / Sixtyfour / scrape skip, since they all gate on `website`). The Notion exporter (`pipeline/notion.py`) gets a new column or page-body section that surfaces `website_candidate` so a rep can verify and promote it manually.

## Interaction with existing guards

The scrape guard in `_step_scrape_website` stays unchanged. If a wrong-company URL somehow slipped to `verified`, the scrape guard catches it via content — defense in depth.

The post-recovery domain-string guard inside `_step_domain_recovery` (the small "domain root carries a distinctive token" check added in the Phase-6 work) becomes redundant for `verified` results — the new verifier already does a stronger company-identity check (name on the page **plus** a strong confirmer) than a domain-string-only test, and would correctly *accept* a name+address verified candidate on an acronym domain (e.g. `teamocti.com`) where the old domain-string guard would *reject* it. So `_step_domain_recovery` is simplified: it consumes the `DomainRecoveryResult`, trusts `confidence: 'verified'`, and writes through. The old inline guard is removed in the same change.

## Config, env, and secrets

New `.env` keys (the code paths already exist):

- `GOOGLE_CSE_API_KEY` — Google Custom Search API key.
- `GOOGLE_CSE_ID` — Programmable Search Engine ID.
- `ORTH_FIND_WEBSITE_API`, `ORTH_FIND_WEBSITE_PATH` — Orthogonal SERP skill (when confirmed available).

New `pipeline/config.py` knobs:

- `DOMAIN_RECOVERY_TOP_K = 4` — number of candidates verified by fetching.
- `DOMAIN_RECOVERY_LLM_TIEBREAK = True` — enable the LLM tiebreak.
- `DOMAIN_VERIFICATION_MIN_TOKEN_OVERLAP` — **retired**. The distinctive-name gate replaces it.

`ENABLE_DOMAIN_RECOVERY` and `ENABLE_OPENMART_DOMAIN_RECOVERY` stay as today.

## Testing

- `tests/test_domain_recovery.py` — unit tests for each new piece:
  - `_collect_candidates`: per-source mocking, dedupe by canonical URL, source ordering, single-source failure isolation.
  - `_verify_candidates`: page-text fixtures that exercise each outcome — `verified` (address match + name; name + phone; name + domain), `tentative` (name only; name + city only), `rejected` (no distinctive-name overlap).
  - `_llm_tiebreak`: Claude mocked; asserts the `yes/no/unsure` verdict mapping and the "cannot bypass the name gate" safeguard.
- Cassette harness (`tests/replay/`) treats `find_company_website_with_provider` as a recorded black box, so the company-identity replay benchmark is not affected by these internal changes — but the recorded cassettes will need one re-record because the new return shape (a `DomainRecoveryResult` dataclass instead of a `(url, provider, rejected)` tuple) changes the recorded value for that seam. The cassette wrapper applies `dataclasses.asdict()` to the recorded value and reconstructs the dataclass on replay (small, one-time addition to `tests/replay/cassette.py`).
- Optional new fixture lead in the company-identity benchmark: a synthetic lead where the new verifier classifies a candidate as `tentative`, exercising the `website_candidate` downstream path end-to-end.

## Cost

- **Google CSE**: 100 free queries / day, then ~$5 per 1k. At current volume (≤ a few hundred leads / day in benchmarks; a few thousand expected in production), essentially negligible.
- **LLM tiebreak**: Claude Haiku, ~3k input tokens + tiny output. ~$0.005 per call when it fires. With ambiguous cases being a fraction of leads, expected total < $0.01 per lead even worst-case.
- **Per-candidate fetches**: existing `_fetch_page_text` cost (direct fetch with Zyte fallback) — unchanged per fetch, but applied to up to *K* candidates per lead instead of one. Bounded by `DOMAIN_RECOVERY_TOP_K`.

Total domain-recovery cost stays well under $0.02 per lead.

## Failure modes and fallbacks

- **CSE error or empty result** → fall through to Orthogonal (if configured), then Openmart, then the guesser. `_collect_candidates` is non-blocking on any single source's failure.
- **No candidate fetch succeeds** for any pre-ranked URL → no verification possible → return `none`. Treated as a no-website lead.
- **LLM call fails / times out** → log, leave the candidate as `tentative` (the safe default). The tiebreak is not load-bearing.
- **Two same-named companies legitimately exist** (e.g. multiple "Smith Plumbing") → city/state and search rank break the tie. If neither candidate carries a strong confirmer, both stay tentative and the LLM tiebreak adjudicates.

## Open questions

1. **Orthogonal SERP availability.** Confirm whether Orthogonal currently exposes a web-search / SERP skill, and at what cost. If not yet available, the source slot stays empty and CSE is the sole real-search source.
2. **Notion column for `website_candidate`.** Add a new column ("Possible website"), or surface it in the page-body's "Background" section? Schema impact is small either way; the choice is a rep-workflow call.
3. **CSE quota.** 100 / day free is fine for benchmarks. For production runs of 1k+ leads / day, confirm the paid-tier billing is acceptable.

## Decisions resolved (during brainstorming)

- **Search source**: Google CSE primary, Orthogonal-routed search as fallback.
- **Verification stance**: Strict + record confidence — tentative candidates are kept and flagged, not used to drive enrichment.
- **Verifier**: Hybrid heuristic + LLM tiebreak on ambiguous tentatives only.
- **Verification signal**: Name is the gate; address is a non-disqualifying booster (a correct site may show different HQ / branch / no street address).
