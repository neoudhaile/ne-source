"""Tests for the new 4-stage enrichment waterfall.

Each test mocks the external dependencies of the step under test."""
from unittest.mock import patch, MagicMock


def test_scrape_website_extracts_owner_name():
    import pipeline.enrichment as mod

    lead = {'website': 'https://acme.com', 'company': 'Acme'}
    enriched = {}
    meta = {}

    fake_claude_response = MagicMock()
    fake_claude_response.content = [MagicMock(text=(
        '{"owner_name": "Jane Smith", "services_offered": ["wash"], '
        '"company_description": "Family owned.", "year_established": 1998, '
        '"certifications": null, "facebook_url": null, "yelp_url": null, '
        '"employee_count": null, "company_email": null, "company_phone": null}'
    ))]
    fake_claude_response.usage = MagicMock(input_tokens=100, output_tokens=50)

    with patch.object(mod, 'has_firecrawl_api_key', return_value=True), \
         patch.object(mod, 'scrape_site_pages', return_value=[
             {'url': 'https://acme.com/about', 'markdown': 'About us: owned by Jane Smith.',
              'provider_used': 'direct'}
         ]), \
         patch.object(mod.claude.messages, 'create', return_value=fake_claude_response):
        mod._step_scrape_website(lead, enriched, meta)

    assert enriched['owner_name'] == 'Jane Smith'
    assert meta['owner_name']['source'] == 'scrape'


def test_scrape_source_priority_for_owner_name_is_above_zero():
    import pipeline.enrichment as mod
    assert mod.OWNER_FIELD_SOURCE_PRIORITY['owner_name']['scrape'] == 95


def test_stages_run_in_correct_order():
    """Every step function fires at least once, in the expected overall order."""
    import pipeline.enrichment as mod

    call_order = []

    def record(name):
        def _fn(lead, enriched, meta):
            call_order.append(name)
            return 0.0
        return _fn

    lead = {
        'id': 1,
        'company': 'Acme',
        'website': 'https://acme.com',
        'city': 'LA',
        'state': 'CA',
    }

    with patch.object(mod, 'get_lead', return_value=lead), \
         patch.object(mod, 'update_lead'), \
         patch.object(mod, '_step_google_places', side_effect=record('google_places')), \
         patch.object(mod, '_step_google_maps', side_effect=record('google_maps')), \
         patch.object(mod, '_step_domain_recovery', side_effect=record('domain_recovery')), \
         patch.object(mod, '_step_scrape_website', side_effect=record('scrape_website')), \
         patch.object(mod, '_step_openmart_company', side_effect=record('openmart_company')), \
         patch.object(mod, '_step_apollo', side_effect=record('apollo')), \
         patch.object(mod, '_step_hunter', side_effect=record('hunter')), \
         patch.object(mod, '_step_sixtyfour', side_effect=record('sixtyfour')), \
         patch.object(mod, '_step_owner_email_followup', side_effect=record('owner_email_followup')), \
         patch.object(mod, '_step_fullenrich', side_effect=record('fullenrich')), \
         patch.object(mod, '_step_scrape_reviews', side_effect=record('scrape_reviews')), \
         patch.object(mod, '_step_company_contact_fallback', side_effect=record('company_fallback')), \
         patch.object(mod, '_step_claude_failsafe', side_effect=record('claude_failsafe')):
        mod.enrich_lead(1)

    assert call_order.index('google_places') < call_order.index('scrape_website')
    assert call_order.index('google_maps') < call_order.index('domain_recovery')
    assert call_order.index('domain_recovery') < call_order.index('scrape_website')
    assert call_order.index('scrape_website') < call_order.index('openmart_company')
    assert call_order.index('scrape_website') < call_order.index('apollo')
    assert call_order.index('scrape_website') < call_order.index('hunter')
    assert call_order.index('openmart_company') < call_order.index('sixtyfour')
    assert call_order.index('apollo') < call_order.index('sixtyfour')
    assert call_order.index('hunter') < call_order.index('sixtyfour')
    assert call_order.index('sixtyfour') < call_order.index('fullenrich')
    assert call_order.index('sixtyfour') < call_order.index('owner_email_followup')
    assert call_order.index('owner_email_followup') < call_order.index('fullenrich')
    assert call_order.index('fullenrich') < call_order.index('scrape_reviews')
    assert call_order.index('scrape_reviews') < call_order.index('company_fallback')
    assert call_order.index('company_fallback') < call_order.index('claude_failsafe')


def test_owner_contact_merge_prefers_hunter_identity_and_apollo_phone():
    """Hunter wins identity fields, Apollo wins phone, FullEnrich fills later gaps."""
    import pipeline.enrichment as mod

    def apollo_side_effect(lead, enriched, meta):
        enriched['owner_name'] = 'Apollo Jane'
        meta['owner_name'] = {'source': 'apollo'}
        enriched['owner_phone'] = '555-APOLLO'
        meta['owner_phone'] = {'source': 'apollo'}
        return 0.01

    def openmart_side_effect(lead, enriched, meta):
        enriched['owner_name'] = 'Openmart Jane'
        meta['owner_name'] = {'source': 'openmart'}
        enriched['owner_phone'] = '555-OPENMART'
        meta['owner_phone'] = {'source': 'openmart'}
        return 0.01

    def hunter_side_effect(lead, enriched, meta):
        enriched['owner_name'] = 'Hunter Jane'
        meta['owner_name'] = {'source': 'hunter'}
        enriched['owner_email'] = 'hunter@example.com'
        meta['owner_email'] = {'source': 'hunter'}
        return 0.01

    def fullenrich_side_effect(lead, enriched, meta):
        mod._merge(
            enriched,
            meta,
            {
                'owner_name': 'FE Jane',
                'owner_linkedin': 'https://linkedin.com/fe',
            },
            'fullenrich',
        )
        return 0.10

    lead = {'id': 1, 'company': 'Acme', 'website': 'https://acme.com'}
    captured = {}

    def fake_update(lead_id, fields):
        captured.update(fields)

    with patch.object(mod, 'get_lead', return_value=lead), \
         patch.object(mod, 'update_lead', side_effect=fake_update), \
         patch.object(mod, '_step_google_places', return_value=0.0), \
         patch.object(mod, '_step_google_maps', return_value=0.0), \
         patch.object(mod, '_step_domain_recovery', return_value=0.0), \
         patch.object(mod, '_step_scrape_website', return_value=0.0), \
         patch.object(mod, '_step_openmart_company', side_effect=openmart_side_effect), \
         patch.object(mod, '_step_apollo', side_effect=apollo_side_effect), \
         patch.object(mod, '_step_hunter', side_effect=hunter_side_effect), \
         patch.object(mod, '_step_sixtyfour', return_value=0.0), \
         patch.object(mod, '_step_owner_email_followup', return_value=0.0), \
         patch.object(mod, '_step_fullenrich', side_effect=fullenrich_side_effect), \
         patch.object(mod, '_step_scrape_reviews', return_value=0.0), \
         patch.object(mod, '_step_company_contact_fallback', return_value=0.0), \
         patch.object(mod, '_step_claude_failsafe', return_value=0.0):
        mod.enrich_lead(1)

    assert captured['owner_name'] == 'Hunter Jane'
    assert captured['owner_email'] == 'hunter@example.com'
    assert captured['owner_phone'] == '555-APOLLO'
    assert captured['owner_linkedin'] == 'https://linkedin.com/fe'


def test_openmart_company_enrich_extracts_owner_contacts():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {}
    payload = {
        'decision_makers': [
            {'name': 'Staff Person', 'title': 'Manager', 'email': 'staff@acme.com'},
            {
                'first_name': 'Jane',
                'last_name': 'Smith',
                'title': 'Owner',
                'verified_email': 'jane@acme.com',
                'direct_phone': '+13105551234',
                'linkedin_url': 'https://linkedin.com/in/janesmith',
            },
        ]
    }

    with patch('pipeline.openmart.enrich_company', return_value=payload):
        cost = mod._step_openmart_company(
            {'company': 'Acme', 'website': 'https://acme.com'},
            enriched,
            meta,
        )

    assert cost == 0.01
    assert enriched == {
        'owner_name': 'Jane Smith',
        'owner_email': 'jane@acme.com',
        'owner_phone': '+13105551234',
        'owner_linkedin': 'https://linkedin.com/in/janesmith',
    }
    assert meta['owner_name']['source'] == 'openmart'


def test_company_contact_fallback_only_backfills_owner_email():
    import pipeline.enrichment as mod

    lead = {
        'company_email': 'info@acme.com',
        'company_phone': '555-COMPANY',
    }
    enriched = {}
    meta = {}

    mod._step_company_contact_fallback(lead, enriched, meta)

    assert enriched['owner_email'] == 'info@acme.com'
    assert meta['owner_email']['source'] == 'company_fallback'
    assert 'owner_phone' not in enriched


def test_sixtyfour_tries_company_enrich_without_owner_name():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {}
    with patch.object(mod, '_provider_post_json', return_value={}):
        cost = mod._step_sixtyfour(
            {'company': 'Acme', 'website': 'https://acme.com'},
            enriched,
            meta,
        )

    assert cost == 0.10
    assert enriched == {}
    assert meta['__skip_reason'] == 'Phone provider skipped — no owner or senior decision-maker name found'


def test_sixtyfour_skips_without_verified_domain():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {}
    cost = mod._step_sixtyfour(
        {'company': 'Acme', 'owner_name': 'Jane Smith'},
        enriched,
        meta,
    )

    assert cost == 0.0
    assert enriched == {}
    assert meta['__skip_reason'] == 'Phone provider skipped — no verified domain'


def test_sixtyfour_find_phone_only_sets_owner_phone():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {}
    with patch.object(mod, '_provider_post_json', return_value={'phone': '+13105551234'}) as provider_post:
        cost = mod._step_sixtyfour(
            {
                'company': 'Acme',
                'owner_name': 'Jane Smith',
                'owner_email': 'jane@acme.com',
                'owner_linkedin': 'https://linkedin.com/in/janesmith',
                'website': 'https://acme.com',
                'city': 'LA',
                'state': 'CA',
            },
            enriched,
            meta,
        )

    assert cost == 0.30
    assert enriched == {'owner_phone': '+13105551234'}
    assert meta['owner_phone']['source'] == 'sixtyfour'
    assert provider_post.call_count == 1
    assert provider_post.call_args.args[:2] == ('sixtyfour', '/find-phone')
    payload = provider_post.call_args.kwargs['body']
    assert payload['email'] == 'jane@acme.com'
    assert payload['linkedin_url'] == 'https://linkedin.com/in/janesmith'


def test_owner_email_followup_fills_hunter_email_for_grounded_person_domain():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {'owner_name': {'source': 'scrape'}}
    with patch.object(mod, '_provider_get_json', return_value={
        'data': {
            'email': 'jane@acme.com',
            'first_name': 'Jane',
            'last_name': 'Smith',
        }
    }) as provider_get, \
         patch.object(mod, '_provider_post_json') as provider_post:
        cost = mod._step_owner_email_followup(
            {'company': 'Acme', 'owner_name': 'Jane Smith', 'website': 'https://acme.com'},
            enriched,
            meta,
        )

    assert cost == 0.01
    assert enriched['owner_email'] == 'jane@acme.com'
    assert meta['owner_email']['source'] == 'hunter'
    provider_get.assert_called_once()
    provider_post.assert_not_called()


def test_owner_email_followup_tries_sixtyfour_when_hunter_empty():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {'owner_name': {'source': 'scrape'}}
    with patch.object(mod, '_provider_get_json', return_value={'data': {}}), \
         patch.object(mod, '_provider_post_json', return_value={'person': {'name': 'Jane Smith', 'email': 'jane@acme.com'}}) as provider_post:
        cost = mod._step_owner_email_followup(
            {'company': 'Acme', 'owner_name': 'Jane Smith', 'website': 'https://acme.com'},
            enriched,
            meta,
        )

    assert cost == 0.31
    assert enriched['owner_email'] == 'jane@acme.com'
    assert meta['owner_email']['source'] == 'sixtyfour'
    assert provider_post.call_args.args[:2] == ('sixtyfour', '/find-email')


def test_owner_email_followup_treats_company_fallback_as_missing():
    import pipeline.enrichment as mod

    enriched = {}
    meta = {'owner_name': {'source': 'scrape'}, 'owner_email': {'source': 'company_fallback'}}
    lead = {
        'company': 'Acme',
        'owner_name': 'Jane Smith',
        'owner_email': 'info@acme.com',
        'website': 'https://acme.com',
    }
    with patch.object(mod, '_provider_get_json', return_value={'data': {'email': 'jane@acme.com'}}), \
         patch.object(mod, '_provider_post_json'):
        mod._step_owner_email_followup(lead, enriched, meta)

    assert enriched['owner_email'] == 'jane@acme.com'
    assert meta['owner_email']['source'] == 'hunter'


# ── Company-identity guard (Phase 6 fix) ────────────────────────────────────

def test_distinctive_tokens_strips_generic_industry_words():
    import pipeline.enrichment as mod

    assert mod._distinctive_tokens('Catalina Material Handling') == {'catalina'}
    assert mod._distinctive_tokens('Material Handling Inc.') == set()
    assert mod._distinctive_tokens('JDH Pacific Inc.') == {'jdh', 'pacific'}


def test_company_names_match_requires_distinctive_overlap():
    import pipeline.enrichment as mod

    assert mod._company_names_match('Catalina Material Handling', 'Catalina MH') is True
    # Shares only generic industry words -> not the same company.
    assert mod._company_names_match(
        'Catalina Material Handling', 'Material Handling Inc.') is False
    assert mod._company_names_match(
        'Catalina Material Handling', 'Delta Materials Handling') is False


def test_website_belongs_to_company_by_domain_or_content():
    import pipeline.enrichment as mod

    # Domain root carries a distinctive token.
    assert mod._website_belongs_to_company('JDH Pacific', 'jdhpacific.com') is True
    # Acronym domain, but scraped content carries every distinctive token.
    assert mod._website_belongs_to_company(
        'Orange County Thermal Industries', 'teamocti.com',
        'Orange County Thermal Industries provides custom insulation') is True
    # Wrong site: content is about a different company.
    assert mod._website_belongs_to_company(
        'Orange County Winwater Works', 'winsupplyinc.com',
        'Winsupply is a wholesaling collection of companies') is False


def test_company_identity_ok_accepts_when_there_is_nothing_to_check():
    import pipeline.enrichment as mod

    # No returned company name or domain at all -> nothing to contradict.
    assert mod._company_identity_ok('Acme Co', 'acme.com', None, None) is True
    # Verified-domain match accepts even an acronym org name.
    assert mod._company_identity_ok(
        'Orange County Thermal Industries', 'teamocti.com',
        'Team OCTI', 'teamocti.com') is True
    # Identifiable but different company -> rejected.
    assert mod._company_identity_ok(
        'Catalina Material Handling', None,
        'Delta Materials Handling', 'deltamat.com') is False


_WRONG_APOLLO = {
    'person': {
        'name': 'Sam Rep',
        'email': 'sam@deltamat.com',
        'organization': {
            'name': 'Delta Materials Handling, Inc.',
            'primary_domain': 'deltamat.com',
            'short_description': 'Forklift dealer in Memphis.',
            'estimated_num_employees': 200,
            'founded_year': 1947,
        },
    },
}
_CORRECT_APOLLO = {
    'person': {
        'name': 'Pat Owner',
        'email': 'pat@catalinamh.com',
        'organization': {
            'name': 'Catalina Material Handling',
            'primary_domain': 'catalinamh.com',
            'short_description': 'Forklift sales and service.',
            'estimated_num_employees': 30,
        },
    },
}


def test_apollo_wrong_company_org_rejected_entirely():
    import pipeline.enrichment as mod
    mod.reset_x402_flag()

    lead = {'company': 'Catalina Material Handling',
            'company_linkedin': 'https://www.linkedin.com/company/catalina-material-handling'}
    enriched, meta = {}, {}
    with patch.object(mod, '_provider_post_json', return_value=_WRONG_APOLLO):
        cost = mod._step_apollo(lead, enriched, meta)

    # The whole Apollo result is discarded — org fields AND the person.
    assert enriched == {}
    assert cost == 0.01  # the paid call still happened


def test_apollo_correct_company_org_is_merged():
    import pipeline.enrichment as mod
    mod.reset_x402_flag()

    lead = {'company': 'Catalina Material Handling',
            'company_linkedin': 'https://www.linkedin.com/company/catalina-material-handling'}
    enriched, meta = {}, {}
    with patch.object(mod, '_provider_post_json', return_value=_CORRECT_APOLLO):
        cost = mod._step_apollo(lead, enriched, meta)

    assert enriched['owner_name'] == 'Pat Owner'
    assert enriched['company_description'] == 'Forklift sales and service.'
    assert enriched['employee_count'] == 30
    assert cost == 0.01


def test_extract_openmart_skips_wrong_company_record():
    import pipeline.enrichment as mod

    data = {'contacts': [
        {'full_name': 'Wrong Person', 'email': 'wp@othercorp.com',
         'title': 'Owner', 'company_name': 'Other Corp Industries'},
    ]}
    # No lead_company -> backward-compatible, record is eligible.
    assert mod._extract_openmart_owner_contact(data).get('owner_name') == 'Wrong Person'
    # With a lead_company, the record's own company fails the identity guard.
    assert mod._extract_openmart_owner_contact(
        data, lead_company='Catalina Material Handling') == {}


def test_extract_sixtyfour_skips_wrong_company_record():
    import pipeline.enrichment as mod

    data = {'decision_makers': [
        {'name': 'Wrong Person', 'email': 'wp@deltamat.com', 'title': 'Owner',
         'company_name': 'Delta Materials Handling'},
    ]}
    assert mod._extract_sixtyfour_owner_contact(data).get('owner_name') == 'Wrong Person'
    assert mod._extract_sixtyfour_owner_contact(
        data, lead_company='Catalina Material Handling') == {}


def test_step_domain_recovery_rejects_wrong_company_domain():
    import pipeline.enrichment as mod
    import pipeline.google_search as gs

    enriched, meta = {}, {}
    fake_result = gs.DomainRecoveryResult(
        url='https://www.chinohills.org',
        provider='openmart',
        confidence='verified',
    )
    with patch('pipeline.google_search.find_company_website_with_provider',
               return_value=fake_result):
        cost = mod._step_domain_recovery(
            {'company': 'The Vellano Companies', 'city': 'Ontario', 'state': 'California'},
            enriched, meta,
        )

    assert cost == 0.0
    assert 'website' not in enriched  # wrong-company domain rejected


def test_step_scrape_website_rejects_wrong_company_site():
    import pipeline.enrichment as mod

    lead = {'company': 'Orange County Winwater Works'}
    enriched = {'website': 'https://winsupplyinc.com'}
    meta = {'website': {'source': 'google_places'}}
    pages = [{'url': 'https://winsupplyinc.com/about',
              'markdown': 'Winsupply is a wholesaling collection of companies.',
              'provider_used': 'direct'}]
    with patch.object(mod, 'has_firecrawl_api_key', return_value=True), \
         patch.object(mod, 'scrape_site_pages', return_value=pages):
        cost = mod._step_scrape_website(lead, enriched, meta)

    assert cost == 0.0
    assert 'website' not in enriched  # wrong website discarded
    assert 'company_description' not in enriched
