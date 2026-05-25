"""Tests for verified company website recovery."""

from unittest.mock import MagicMock, patch


def test_filter_rejects_social_directory_and_marketplace_domains():
    import pipeline.google_search as mod

    candidates = [
        'https://www.facebook.com/acme',
        'https://linkedin.com/company/acme',
        'https://maps.google.com/?cid=1',
        'https://www.yelp.com/biz/acme',
        'https://www.amazon.com/acme-store',
        'https://acme-industrial.com/about',
    ]

    assert mod._filter_business_candidates(candidates) == ['https://acme-industrial.com/about']


def test_filter_normalizes_bare_domain_candidate():
    import pipeline.google_search as mod

    assert mod._filter_business_candidates(['acme-industrial.com']) == ['https://acme-industrial.com']


def test_query_expands_linkedin_company_slug():
    import pipeline.google_search as mod

    query = mod._query(
        'Lead A',
        address='18655 Bishop Avenue, Carson, CA',
        city='Carson',
        state='CA',
        zipcode='90746',
        company_linkedin='https://www.linkedin.com/company/kw-international/',
    )

    assert 'kw international' in query.lower()
    assert '18655 Bishop Avenue' in query
    assert '90746' in query


def test_linkedin_company_terms_clean_messy_slug():
    import pipeline.google_search as mod

    terms = mod._linkedin_company_terms("https://www.linkedin.com/company/raquel's-cash-n'-carry-llc-")

    assert terms == ['raquel', 'cash', 'carry']


def test_openmart_record_urls_reads_nested_content():
    import pipeline.google_search as mod

    urls = mod._record_urls({
        'content': {
            'website_url': 'https://www.kwinternational.com/',
            'from_sources': {
                'GOOGLE_MAP': {'raw_associated_website': 'https://fallback.example'}
            },
        }
    })

    assert 'https://www.kwinternational.com/' in urls


def test_openmart_returns_verified_canonical_url():
    import pipeline.google_search as mod

    with patch.object(mod, '_openmart_search', return_value=['https://acme-industrial.com/about']), \
         patch.object(mod, '_fetch_page_text', return_value='Acme Industrial serves Downey.'):
        result = mod.find_company_website_with_provider('Acme Industrial', city='Downey', state='CA')

    assert result.url == 'https://acme-industrial.com'
    assert result.provider == 'openmart'
    assert result.confidence == 'verified'
    assert result.rejected == []


def test_cse_fallback_returns_verified_canonical_url():
    import pipeline.google_search as mod

    with patch.dict('os.environ', {'GOOGLE_CSE_API_KEY': 'k', 'GOOGLE_CSE_ID': 'cx'}, clear=False), \
         patch.object(mod, '_openmart_search', return_value=[]), \
         patch.object(mod, '_cse_search', return_value=['https://acme-industrial.com/about']), \
         patch.object(mod, '_fetch_page_text', return_value='Acme Industrial serves Downey.'):
        url = mod.find_company_website('Acme Industrial', city='Downey', state='CA')

    assert url == 'https://acme-industrial.com'


def test_orth_skill_preferred_when_configured():
    import pipeline.google_search as mod

    fake_orth = MagicMock(return_value=['https://acme.com'])
    fake_cse = MagicMock(return_value=['https://wrong.com'])
    # No GOOGLE_CSE_API_KEY in env → CSE is not in the source list and must
    # never be called, even though _cse_search is patched. State='CA' + page
    # mentioning 'CA' supplies the locational signal the tightened verifier
    # needs alongside name + domain_carries_name to verify.
    with patch.dict('os.environ', {'ORTH_FIND_WEBSITE_PATH': '/search/web'}, clear=False), \
         patch.object(mod, '_openmart_search', return_value=[]), \
         patch.object(mod, '_orth_search', fake_orth), \
         patch.object(mod, '_cse_search', fake_cse), \
         patch.object(mod, '_fetch_page_text', return_value='About Acme — we ship from CA.'):
        url = mod.find_company_website('Acme', state='CA')

    assert url == 'https://acme.com'
    # State='CA' yields multiple query variants; Orth is the only configured
    # SERP source so it gets called once per variant. The point is that CSE
    # is never reached.
    assert fake_orth.call_count >= 1
    fake_cse.assert_not_called()


def test_unverified_candidate_is_rejected():
    import pipeline.google_search as mod

    with patch.dict('os.environ', {'GOOGLE_CSE_API_KEY': 'k', 'GOOGLE_CSE_ID': 'cx'}, clear=False), \
         patch.object(mod, '_openmart_search', return_value=[]), \
         patch.object(mod, '_cse_search', return_value=['https://random-site.com']), \
         patch.object(mod, '_fetch_page_text', return_value='nothing relevant here'):
        url = mod.find_company_website('Acme Industrial', address='123 Main St')

    assert url is None


def test_rejected_candidates_are_returned_for_diagnostics():
    import pipeline.google_search as mod

    with patch.object(mod, '_openmart_search', return_value=['https://random-site.com']), \
         patch.object(mod, '_cse_search', return_value=[]), \
         patch.object(mod, '_guess_domain_candidates', return_value=[]), \
         patch.object(mod, '_fetch_page_text', return_value='nothing relevant here'):
        result = mod.find_company_website_with_provider('Acme Industrial', address='123 Main St')

    assert result.url is None
    assert result.provider is None
    assert result.confidence == 'none'
    assert len(result.rejected) == 1
    assert result.rejected[0]['provider'] == 'openmart'
    assert result.rejected[0]['url'] == 'https://random-site.com'
    assert result.rejected[0]['reason'] == 'no_name_match'


def test_step_domain_recovery_sets_website_with_source():
    import pipeline.enrichment as mod
    import pipeline.google_search as gs

    enriched = {}
    meta = {}
    fake_result = gs.DomainRecoveryResult(
        url='https://acme.com',
        provider='openmart',
        confidence='verified',
        signals={'name_in_content': True, 'address_match': True},
    )
    with patch('pipeline.google_search.find_company_website_with_provider', return_value=fake_result):
        cost = mod._step_domain_recovery(
            {'company': 'Acme', 'address': '123 Main St', 'city': 'LA', 'state': 'CA'},
            enriched,
            meta,
        )

    assert cost == 0.0
    assert enriched['website'] == 'https://acme.com'
    assert meta['website']['source'] == 'domain_recovery'
    assert meta['website']['provider'] == 'openmart'
    assert meta['website']['confidence'] == 'verified'


def test_step_domain_recovery_records_tentative_candidate_when_unverified():
    """A tentative DomainRecoveryResult is recorded under meta['website_candidate']
    rather than promoted to enriched['website'] — reps must verify it manually."""
    import pipeline.enrichment as mod
    import pipeline.google_search as gs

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
    assert meta['website_candidate']['url'] == 'https://maybe-them.com'
    assert meta['website_candidate']['provider'] == 'google_cse'
    assert meta['website_candidate']['confidence'] == 'tentative'
    assert meta['website_candidate']['signals'] == {
        'name_in_content': True, 'llm_verdict': 'unsure',
    }


def test_find_company_website_returns_domain_recovery_result_dataclass():
    """find_company_website_with_provider returns a DomainRecoveryResult."""
    import pipeline.google_search as mod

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


def test_collect_candidates_pools_and_dedupes_across_sources():
    """_collect_candidates pools URLs from all sources and dedupes by canonical URL."""
    import pipeline.google_search as mod

    with patch.dict('os.environ', {'GOOGLE_CSE_API_KEY': 'k', 'GOOGLE_CSE_ID': 'cx'}, clear=False), \
         patch.object(mod, '_openmart_search', return_value=['https://acme.com/about']), \
         patch.object(mod, '_cse_search', side_effect=[
             ['https://acme.com/'],
             ['https://other.com'],
             ['https://acme.com/contact'],
         ]), \
         patch.object(mod, '_guess_domain_candidates', return_value=[]):
        candidates = mod._collect_candidates(
            'Acme Industrial', city='Downey', state='CA',
        )

    canonicals = [c.canonical_url for c in candidates]
    assert canonicals.count('https://acme.com') == 1
    assert 'https://other.com' in canonicals
    acme = next(c for c in candidates if c.canonical_url == 'https://acme.com')
    assert acme.provider == 'google_cse'


def test_pre_rank_candidates_orders_by_token_then_source_then_rank():
    """A domain that carries a distinctive token outranks one that doesn't,
    regardless of search position. Source priority breaks ties."""
    import pipeline.google_search as mod

    cands = [
        mod.Candidate(url='https://otherdomain.com', canonical_url='https://otherdomain.com',
                      provider='google_cse', search_rank=0),
        mod.Candidate(url='https://acme-corp.com', canonical_url='https://acme-corp.com',
                      provider='openmart', search_rank=2),
        mod.Candidate(url='https://acme-corp.com/x', canonical_url='https://acme-corp.com/x',
                      provider='google_cse', search_rank=3),
    ]
    ranked = mod._pre_rank_candidates(cands, distinctive={'acme'})

    assert [c.canonical_url for c in ranked[:2]] == [
        'https://acme-corp.com/x',
        'https://acme-corp.com',
    ]
    assert ranked[2].canonical_url == 'https://otherdomain.com'


def test_verify_candidates_verified_via_address_match():
    """Address number + street word in page text is a strong confirmer; with
    the company name also in the content, the candidate is verified."""
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://acme.com', canonical_url='https://acme.com',
        provider='google_cse', search_rank=0,
    )
    page = ('Welcome to ACME Manufacturing. 1234 Industrial Way, Carson, CA 90745. '
            'Phone 310-555-1234.')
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
    """Company name on page but no strong confirmer (no address/phone match,
    domain does not carry the name) → tentative."""
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://yourcorp.io', canonical_url='https://yourcorp.io',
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

    assert verified == [] and rejected == []
    assert len(tentative) == 1 and tentative[0].signals['name_in_content'] is True


def test_verify_candidates_domain_only_no_location_is_tentative():
    """Name in page + brand in domain but NO location hit → tentative.

    This is the franchise / sibling-brand case: 'Winwater Works' is the
    brand of dozens of franchise sites. Without an address, phone, or
    location signal we can't tell which one belongs to the lead, so the
    candidate must NOT verify — surface for human review instead.
    """
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://lincolnwinwater.com', canonical_url='https://lincolnwinwater.com',
        provider='openmart', search_rank=0,
    )
    page = 'Lincoln Winwater serves the heartland. Wholesale plumbing distribution.'
    with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
        verified, tentative, rejected = mod._verify_candidates(
            [cand],
            company='Orange County Winwater Works',
            address='1617 E Ball Rd', city='Anaheim', state='California',
            zipcode='92805', company_phone=None, company_linkedin=None,
        )

    assert verified == []
    assert rejected == []
    assert len(tentative) == 1
    assert tentative[0].signals['name_in_content'] is True
    assert tentative[0].signals['domain_carries_name'] is True
    assert not tentative[0].signals['address_match']
    assert not tentative[0].signals['city_match']
    assert not tentative[0].signals['state_match']


def test_verify_candidates_domain_plus_state_verifies():
    """Domain carries name AND a locational signal (state) → verified."""
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://acmeparts.com', canonical_url='https://acmeparts.com',
        provider='google_cse', search_rank=0,
    )
    page = 'ACME Parts — serving California businesses since 1985.'
    with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
        verified, tentative, rejected = mod._verify_candidates(
            [cand],
            company='ACME Industrial',
            city=None, state='California', zipcode=None,
            address=None, company_phone=None, company_linkedin=None,
        )

    assert len(verified) == 1
    assert tentative == [] and rejected == []
    assert verified[0].signals['domain_carries_name'] is True
    assert verified[0].signals['state_match'] is True


def test_verify_url_verified_when_address_matches():
    """verify_url() is the single-URL entry point — Google Maps, manual,
    anything outside the SERP collector. Verified when name + address match.
    The URL is canonicalized (scheme + host only), matching the verifier."""
    import pipeline.google_search as mod

    page = 'ACME Industrial — 1234 Industrial Way, Carson, CA 90745.'
    with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
        result = mod.verify_url(
            'https://acme.example/about',
            company='ACME Industrial',
            address='1234 Industrial Way', city='Carson', state='CA',
            provider='google_places',
        )

    assert result.confidence == 'verified'
    assert result.url == 'https://acme.example'
    assert result.provider == 'google_places'
    assert result.signals['address_match'] is True


def test_verify_url_tentative_when_only_domain_matches():
    """verify_url() returns tentative when the only positive signal is
    domain_carries_name with no location backup — same conservative rule
    as the main verifier. Caller should not promote without review."""
    import pipeline.google_search as mod

    page = 'Lincoln Winwater serves the heartland.'
    with patch.object(mod, '_fetch_page_text', return_value=page.lower()):
        result = mod.verify_url(
            'https://lincolnwinwater.com',
            company='Orange County Winwater Works',
            city='Anaheim', state='California', zipcode='92805',
            provider='google_places',
        )

    assert result.confidence == 'tentative'
    assert result.url is None
    assert result.tentative_url == 'https://lincolnwinwater.com'


def test_verify_url_none_when_name_missing():
    """No distinctive token in page → confidence='none'."""
    import pipeline.google_search as mod

    with patch.object(mod, '_fetch_page_text', return_value='unrelated content'):
        result = mod.verify_url(
            'https://other.com',
            company='ACME Industrial',
            city='Carson', state='CA',
        )

    assert result.confidence == 'none'
    assert result.url is None
    assert result.tentative_url is None


def test_verify_candidates_rejected_no_name_match():
    """Page has no distinctive company token → rejected with 'no_name_match'."""
    import pipeline.google_search as mod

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


def test_llm_tiebreak_yes_promotes_to_verified():
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://acmecorp.com', canonical_url='https://acmecorp.com',
        provider='google_cse', search_rank=0,
        signals={'name_in_content': True, 'address_match': False, 'phone_match': False},
    )
    fake = MagicMock()
    fake.content = [MagicMock(text='yes')]
    with patch.object(mod, '_fetch_page_text', return_value='about acme corp...'), \
         patch('pipeline.google_search._claude_for_tiebreak', return_value=lambda **k: fake):
        verdict = mod._llm_tiebreak(
            cand, company='ACME Corp', city='Carson', state='CA', company_linkedin=None,
        )
    assert verdict == 'verified'


def test_llm_tiebreak_no_demotes_to_rejected():
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://other.com', canonical_url='https://other.com',
        provider='google_cse', search_rank=0,
        signals={'name_in_content': True},
    )
    fake = MagicMock()
    fake.content = [MagicMock(text='no')]
    with patch.object(mod, '_fetch_page_text', return_value='unrelated content'), \
         patch('pipeline.google_search._claude_for_tiebreak', return_value=lambda **k: fake):
        verdict = mod._llm_tiebreak(
            cand, company='ACME Corp', city=None, state=None, company_linkedin=None,
        )
    assert verdict == 'rejected'


def test_llm_tiebreak_unsure_leaves_tentative():
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://maybe.com', canonical_url='https://maybe.com',
        provider='google_cse', search_rank=0,
        signals={'name_in_content': True},
    )
    fake = MagicMock()
    fake.content = [MagicMock(text='UNSURE')]
    with patch.object(mod, '_fetch_page_text', return_value='ambiguous page'), \
         patch('pipeline.google_search._claude_for_tiebreak', return_value=lambda **k: fake):
        verdict = mod._llm_tiebreak(
            cand, company='ACME Corp', city=None, state=None, company_linkedin=None,
        )
    assert verdict == 'tentative'


def test_llm_tiebreak_cannot_bypass_name_gate():
    """A candidate that failed the name gate (signals['name_in_content']=False)
    is treated as rejected without an LLM call."""
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://wrong.com', canonical_url='https://wrong.com',
        provider='google_cse', search_rank=0,
        signals={'name_in_content': False},
    )
    verdict = mod._llm_tiebreak(
        cand, company='ACME Corp', city=None, state=None, company_linkedin=None,
    )
    assert verdict == 'rejected'


def test_llm_tiebreak_error_leaves_tentative():
    """Any exception during the LLM call falls back to 'tentative' — the
    candidate keeps its status, never silently promoted on error."""
    import pipeline.google_search as mod

    cand = mod.Candidate(
        url='https://maybe.com', canonical_url='https://maybe.com',
        provider='google_cse', search_rank=0,
        signals={'name_in_content': True},
    )
    def boom(**kwargs):
        raise RuntimeError('boom')
    with patch.object(mod, '_fetch_page_text', return_value='content'), \
         patch('pipeline.google_search._claude_for_tiebreak', return_value=boom):
        verdict = mod._llm_tiebreak(
            cand, company='ACME Corp', city=None, state=None, company_linkedin=None,
        )
    assert verdict == 'tentative'


def test_find_company_website_returns_verified_when_top_candidate_passes_verifier():
    import pipeline.google_search as mod

    def fake_collect(*a, **k):
        return [mod.Candidate(
            url='https://acme-corp.com', canonical_url='https://acme-corp.com',
            provider='google_cse', search_rank=0,
        )]

    page = 'Acme Corp — 1234 Industrial Way, Carson, CA.'
    with patch.object(mod, '_collect_candidates', side_effect=fake_collect), \
         patch.object(mod, '_fetch_page_text', return_value=page.lower()):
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

    def fake_collect(*a, **k):
        return [mod.Candidate(
            url='https://maybe.com', canonical_url='https://maybe.com',
            provider='google_cse', search_rank=0,
        )]

    fake = MagicMock()
    fake.content = [MagicMock(text='unsure')]
    with patch.object(mod, '_collect_candidates', side_effect=fake_collect), \
         patch.object(mod, '_fetch_page_text',
                      return_value='about acme — we serve california.'), \
         patch('pipeline.google_search._claude_for_tiebreak',
               return_value=lambda **k: fake):
        result = mod.find_company_website_with_provider(
            'ACME Corp', city='Carson', state='CA',
        )

    assert result.confidence == 'tentative'
    assert result.url is None
    assert result.tentative_url == 'https://maybe.com'


def test_orth_search_extracts_links_from_serper_organic_results():
    """_orth_search calls run_api with the SERP body and reads URLs from the
    Serper response's 'organic' array (link field per item)."""
    import pipeline.google_search as mod
    from unittest.mock import patch

    serper_response = {
        'organic': [
            {'link': 'https://acmemfg.com/about-acme/', 'title': 'About ACME', 'position': 1},
            {'link': 'https://www.linkedin.com/company/acme-pcb-assembly', 'title': 'LinkedIn', 'position': 2},
            {'link': 'https://acmemfg.com/acme-historic-legacy/', 'title': 'Legacy', 'position': 3},
        ],
    }

    captured = {}
    def fake_run_api(api, path, *, body=None, query=None, timeout=None):
        captured['api'] = api
        captured['path'] = path
        captured['body'] = body
        return serper_response

    with patch.dict('os.environ', {
        'ORTH_FIND_WEBSITE_API': 'serper',
        'ORTH_FIND_WEBSITE_PATH': '/search',
    }, clear=False), patch('pipeline.orthogonal.run_api', side_effect=fake_run_api):
        urls = mod._orth_search('ACME Manufacturing Carson CA')

    assert urls == [
        'https://acmemfg.com/about-acme/',
        'https://www.linkedin.com/company/acme-pcb-assembly',
        'https://acmemfg.com/acme-historic-legacy/',
    ]
    assert captured['api'] == 'serper'
    assert captured['path'] == '/search'
    assert captured['body']['q'] == 'ACME Manufacturing Carson CA'
    # SERP-shaped body, not URL-encoded query params.
    assert 'num' in captured['body']


def test_find_company_website_returns_none_when_all_rejected():
    import pipeline.google_search as mod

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
