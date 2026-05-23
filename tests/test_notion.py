"""Tests for Notion export module."""

import os
from unittest.mock import patch

import pipeline.notion as mod


def test_is_viable_lead_with_enrichment():
    lead = {'id': 1, 'company': 'Test', 'enrichment_meta': {'website': {'source': 'google'}}}
    assert mod.is_viable_lead(lead) is True


def test_is_viable_lead_without_enrichment():
    lead = {'id': 1, 'company': 'Test', 'enrichment_meta': None}
    assert mod.is_viable_lead(lead) is False


def test_is_viable_lead_empty_meta():
    lead = {'id': 1, 'company': 'Test', 'enrichment_meta': {}}
    assert mod.is_viable_lead(lead) is False


def test_lead_to_notion_properties_full_new_schema():
    lead = {
        'company': 'Sparkle Wash',
        'owner_name': 'Bob Smith',
        'key_staff': ['Bob Smith — CEO'],
        'owner_email': 'bob@sparkle.com',
        'owner_phone': '555-1234',
        'company_email': 'info@sparkle.com',
        'company_phone': '555-9999',
        'website': 'https://sparkle.com',
        'industry': 'Car Wash',
        'city': 'Los Angeles',
        'state': 'CA',
        'tier': 'tier_1',
        'employee_count': 15,
        'revenue_estimate': '$1M-$5M',
        'company_description': 'Full service car wash',
        'owner_linkedin': 'https://linkedin.com/in/bobsmith',
        'google_maps_url': 'https://maps.google.com/...',
    }
    props = mod._lead_to_notion_properties(lead)

    assert props['Company']['title'][0]['text']['content'] == 'Sparkle Wash'
    assert props['Summary']['rich_text'][0]['text']['content'] == 'Full service car wash'
    assert props['Industry']['select']['name'] == 'Car Wash'
    assert props['Tier']['select']['name'] == 'tier_1'
    assert props['Employees']['number'] == 15.0
    assert props['Revenue Estimate']['rich_text'][0]['text']['content'] == '$1M-$5M'
    assert props['Location']['rich_text'][0]['text']['content'] == 'Los Angeles, CA'
    assert props['Owner']['rich_text'][0]['text']['content'] == 'Bob Smith — CEO'
    assert props['Owner Email']['email'] == 'bob@sparkle.com'
    assert props['Owner Phone']['phone_number'] == '555-1234'
    assert props['Company Email']['email'] == 'info@sparkle.com'
    assert props['Company Phone']['phone_number'] == '555-9999'
    assert props['Website']['url'] == 'https://sparkle.com'
    assert props['Owner LinkedIn']['url'] == 'https://linkedin.com/in/bobsmith'
    assert props['Google Maps']['url'] == 'https://maps.google.com/...'


def test_lead_to_notion_properties_industry_passthrough():
    lead = {'company': 'Test Corp', 'industry': 'Wholesale Distribution'}
    props = mod._lead_to_notion_properties(lead)
    assert props['Industry']['select']['name'] == 'Wholesale Distribution'


def test_lead_to_notion_properties_industry_omitted_when_empty():
    props = mod._lead_to_notion_properties({'company': 'Test Corp'})
    assert 'Industry' not in props


def test_lead_to_notion_properties_phone_normalized():
    lead = {
        'company': 'Acme',
        'owner_phone': '+12814096811',
        'company_phone': '800.624.9771',
    }
    props = mod._lead_to_notion_properties(lead)
    assert props['Owner Phone']['phone_number'] == '(281) 409-6811'
    assert props['Company Phone']['phone_number'] == '(800) 624-9771'


def test_lead_to_notion_properties_google_maps_cleaned():
    lead = {
        'company': 'Acme',
        'google_maps_url': 'https://maps.google.com/?cid=6591424193823728910&g_mp=CiVnb29nbGUu',
    }
    props = mod._lead_to_notion_properties(lead)
    assert props['Google Maps']['url'] == 'https://maps.google.com/?cid=6591424193823728910'


def test_format_phone_us_ten_digit():
    assert mod._format_phone('(323) 235-7500') == '(323) 235-7500'
    assert mod._format_phone('3232357500') == '(323) 235-7500'


def test_format_phone_us_eleven_digit():
    assert mod._format_phone('+12814096811') == '(281) 409-6811'
    assert mod._format_phone('+1 877-540-5588') == '(877) 540-5588'


def test_format_phone_international_kept():
    assert mod._format_phone('+4917644490766') == '+4917644490766'


def test_format_phone_multi_number_cell():
    result = mod._format_phone('+4917644490766 / +4985339186820')
    assert result == '+4917644490766 / +4985339186820'


def test_format_phone_empty_and_unknown():
    assert mod._format_phone('') == ''
    assert mod._format_phone(None) == ''
    assert mod._format_phone('555-1234') == '555-1234'  # 7 digits — passthrough


def test_clean_maps_url_extracts_cid():
    url = 'https://maps.google.com/?cid=14770966306267982556&g_mp=CiVnb29nbGUubWFwcw'
    assert mod._clean_maps_url(url) == 'https://maps.google.com/?cid=14770966306267982556'


def test_clean_maps_url_passthrough_and_empty():
    assert mod._clean_maps_url('') == ''
    assert mod._clean_maps_url('https://maps.google.com/place/Acme') == 'https://maps.google.com/place/Acme'


def test_lead_to_notion_properties_company_contact_split():
    lead = {
        'company': 'Acme',
        'owner_name': 'Bob',
        'owner_email': 'owner@acme.com',
        'owner_phone': '555-0001',
        'company_email': 'info@acme.com',
        'company_phone': '555-9999',
    }
    props = mod._lead_to_notion_properties(lead)
    assert props['Owner Email']['email'] == 'owner@acme.com'
    assert props['Owner Phone']['phone_number'] == '555-0001'
    assert props['Company Email']['email'] == 'info@acme.com'
    assert props['Company Phone']['phone_number'] == '555-9999'


def test_lead_to_notion_properties_owner_sources_from_meta_dict():
    lead = {
        'company': 'Acme',
        'owner_name': 'Jane',
        'owner_email': 'jane@acme.com',
        'owner_phone': '555-0001',
        'enrichment_meta': {
            'owner_name': {'source': 'hunter', 'provider': 'hunter'},
            'owner_email': {'source': 'hunter'},
            'owner_phone': {'provider': 'sixtyfour'},
        },
    }
    props = mod._lead_to_notion_properties(lead)
    text = props['Owner Sources']['rich_text'][0]['text']['content']
    assert 'name: hunter' in text
    assert 'email: hunter' in text
    assert 'phone: sixtyfour' in text


def test_lead_to_notion_properties_owner_sources_from_meta_json_string():
    import json as _json
    lead = {
        'company': 'Acme',
        'owner_email': 'jane@acme.com',
        'enrichment_meta': _json.dumps({'owner_email': {'source': 'hunter'}}),
    }
    props = mod._lead_to_notion_properties(lead)
    assert 'email: hunter' in props['Owner Sources']['rich_text'][0]['text']['content']


def test_lead_to_notion_properties_notes_flag_company_fallback_email():
    lead = {
        'company': 'Acme',
        'owner_name': 'Jane',
        'owner_email': 'info@acme.com',
        'owner_phone': '555-0001',
        'enrichment_meta': {'owner_email': {'source': 'company_fallback', 'fallback': True}},
    }
    props = mod._lead_to_notion_properties(lead)
    notes = props['Notes']['rich_text'][0]['text']['content']
    assert 'company_fallback' in notes


def test_lead_to_notion_properties_notes_flag_missing_owner_contact():
    lead = {'company': 'Acme', 'owner_name': 'Jane'}
    props = mod._lead_to_notion_properties(lead)
    notes = props['Notes']['rich_text'][0]['text']['content']
    assert 'owner_email missing' in notes
    assert 'owner_phone missing' in notes


def test_lead_to_notion_properties_minimal():
    lead = {'company': 'Test Corp'}
    props = mod._lead_to_notion_properties(lead)
    assert props['Company']['title'][0]['text']['content'] == 'Test Corp'
    assert 'Owner' not in props
    assert 'Owner Email' not in props
    assert 'Location' not in props
    assert 'Industry' not in props
    assert 'Tier' not in props


def test_lead_to_notion_properties_location_state_only():
    lead = {'company': 'Acme', 'state': 'CA'}
    props = mod._lead_to_notion_properties(lead)
    assert props['Location']['rich_text'][0]['text']['content'] == 'CA'


def test_lead_to_notion_properties_location_city_only():
    lead = {'company': 'Acme', 'city': 'Los Angeles'}
    props = mod._lead_to_notion_properties(lead)
    assert props['Location']['rich_text'][0]['text']['content'] == 'Los Angeles'


def test_lead_to_notion_properties_never_writes_workflow_columns():
    lead = {
        'company': 'Acme',
        'owner_name': 'Bob',
        'owner_email': 'bob@acme.com',
        'tier': 'tier_1',
        'enrichment_meta': {'owner_email': {'source': 'hunter'}},
    }
    props = mod._lead_to_notion_properties(lead)
    for forbidden in ('Status', 'Disposition', 'Last Contacted', 'Next Action', 'Next Action Date', 'Assigned To'):
        assert forbidden not in props, f'exporter must not write rep-owned column: {forbidden}'


def test_lead_to_notion_properties_drops_old_columns():
    lead = {
        'company': 'Acme',
        'rating': 4.5,
        'review_count': 120,
        'tier_reason': 'great',
        'company_description': 'desc',
        'city': 'LA',
        'state': 'CA',
        'owner_name': 'Bob',
    }
    props = mod._lead_to_notion_properties(lead)
    for dropped in ('Rating', 'Review Count', 'Tier Reason', 'Owner Name', 'City', 'State', 'Company Description'):
        assert dropped not in props, f'old column should be dropped: {dropped}'


def test_lead_to_notion_properties_keeps_year_services_source():
    lead = {
        'company': 'Acme',
        'year_established': 2005,
        'services_offered': ['wash', 'detail'],
        'source': 'openmart',
    }
    props = mod._lead_to_notion_properties(lead)
    assert props['Year Established']['number'] == 2005.0
    assert props['Services']['rich_text'][0]['text']['content'] == 'wash, detail'
    assert props['Source']['rich_text'][0]['text']['content'] == 'openmart'


def test_lead_to_notion_properties_year_services_source_omitted_when_empty():
    lead = {'company': 'Acme'}
    props = mod._lead_to_notion_properties(lead)
    assert 'Year Established' not in props
    assert 'Services' not in props
    assert 'Source' not in props


def test_lead_to_notion_properties_hard_remove_tier_omits_tier():
    lead = {'company': 'Acme', 'tier': 'hard_remove'}
    props = mod._lead_to_notion_properties(lead)
    assert 'Tier' not in props


def test_export_leads_to_notion_calls_api():
    leads = [
        {'id': 1, 'company': 'Co A', 'enrichment_meta': {'x': {}}},
        {'id': 2, 'company': 'Co B', 'enrichment_meta': None},
    ]
    events = []

    with patch.object(mod, 'get_leads_by_ids', return_value=leads), \
         patch.object(mod, 'NOTION_DATABASE_ID', 'db-123'), \
         patch.dict(os.environ, {'NOTION_API_KEY': 'secret'}, clear=False), \
         patch.object(mod, '_post_to_notion', return_value={'id': 'page-1'}) as mock_post, \
         patch.object(mod, '_seed_page_body', return_value=None):
        result = mod.export_leads_to_notion([1, 2], emit=lambda e: events.append(e))

    assert mock_post.call_count == 1
    assert result['exported'] == 1
    assert result['skipped'] == 1
    start_events = [e for e in events if e['type'] == 'export_start']
    done_events = [e for e in events if e['type'] == 'export_done']
    assert len(start_events) == 1
    assert len(done_events) == 1


def test_export_leads_to_notion_skips_when_not_configured():
    events = []

    with patch.object(mod, 'NOTION_DATABASE_ID', ''), \
         patch.dict(os.environ, {}, clear=True):
        result = mod.export_leads_to_notion([1, 2], emit=lambda e: events.append(e))

    assert result == {'exported': 0, 'skipped': 2, 'errors': 0}
    assert events == [{'type': 'export_skip', 'reason': 'Notion export not configured'}]


def test_owner_with_title_from_key_staff_match():
    lead = {'owner_name': 'Bob Smith', 'key_staff': ['Bob Smith — CEO']}
    assert mod._owner_with_title(lead) == 'Bob Smith — CEO'


def test_owner_with_title_case_insensitive_name_match():
    lead = {'owner_name': 'bob smith', 'key_staff': ['Bob Smith — Owner']}
    assert mod._owner_with_title(lead) == 'bob smith — Owner'


def test_owner_with_title_no_key_staff_falls_back_to_name():
    lead = {'owner_name': 'Bob Smith'}
    assert mod._owner_with_title(lead) == 'Bob Smith'


def test_owner_with_title_empty_key_staff_falls_back():
    lead = {'owner_name': 'Bob Smith', 'key_staff': []}
    assert mod._owner_with_title(lead) == 'Bob Smith'


def test_owner_with_title_mismatched_name_falls_back():
    lead = {'owner_name': 'Bob Smith', 'key_staff': ['Jane Doe — CEO']}
    assert mod._owner_with_title(lead) == 'Bob Smith'


def test_owner_with_title_malformed_entry_falls_back():
    lead = {'owner_name': 'Bob Smith', 'key_staff': ['no em-dash here']}
    assert mod._owner_with_title(lead) == 'Bob Smith'


def test_owner_with_title_non_string_key_staff_entry_falls_back():
    lead = {'owner_name': 'Bob Smith', 'key_staff': [{'name': 'Bob Smith', 'title': 'CEO'}]}
    assert mod._owner_with_title(lead) == 'Bob Smith'


def test_owner_with_title_non_string_owner_name_does_not_raise():
    lead = {'owner_name': 42}
    assert mod._owner_with_title(lead) == '42'


def test_owner_with_title_empty_owner_name_returns_none():
    lead = {'owner_name': '', 'key_staff': ['Bob Smith — CEO']}
    assert mod._owner_with_title(lead) is None


def test_owner_with_title_missing_owner_name_returns_none():
    lead = {'key_staff': ['Bob Smith — CEO']}
    assert mod._owner_with_title(lead) is None


def test_background_text_full():
    lead = {
        'company': 'Sparkle Wash',
        'company_description': 'Full-service car wash with detail packages.',
        'services_offered': ['wash', 'detail', 'wax'],
        'revenue_estimate': '$1M–$5M',
        'employee_count': 15,
        'city': 'Los Angeles',
        'state': 'CA',
        'source': 'openmart',
        'enrichment_meta': {
            'owner_name': {'source': 'hunter'},
            'owner_email': {'source': 'hunter'},
            'owner_phone': {'source': 'sixtyfour'},
        },
        'owner_email': 'bob@sparkle.com',
        'owner_phone': '555-1234',
        'owner_name': 'Bob',
    }
    text = mod._background_text(lead)
    # Description leads the paragraph; company name + location live in their
    # own columns and are deliberately not repeated in the narrative.
    assert 'Full-service car wash with detail packages.' in text
    assert '15 employees' in text
    assert '$1M–$5M' in text
    assert 'wash, detail, wax' in text
    assert 'name: hunter' in text
    assert 'phone: sixtyfour' in text


def test_background_text_does_not_repeat_company_name():
    lead = {
        'company': 'NCIX',
        'company_description': 'NCIX is a business supplies provider in City of Industry, CA.',
    }
    text = mod._background_text(lead)
    # The company name appears once (via the description), not twice.
    assert text.count('NCIX') == 1


def test_background_text_facts_sentence_is_capitalized():
    lead = {'company': 'Acme', 'revenue_estimate': '$1M-$5M'}
    text = mod._background_text(lead)
    assert 'Estimated $1M-$5M revenue.' in text


def test_background_text_drops_empty_clauses():
    lead = {'company': 'Acme', 'company_description': 'Does stuff.'}
    text = mod._background_text(lead)
    assert 'Does stuff' in text
    assert 'employees' not in text
    assert 'revenue' not in text.lower()


def test_background_text_surfaces_tentative_website_candidate():
    """A tentative website_candidate is rendered in the Background so reps
    can verify and promote it manually."""
    import json
    lead = {
        'company': 'Acme',
        'enrichment_meta': json.dumps({
            'website_candidate': {
                'url': 'https://maybe-acme.com',
                'confidence': 'tentative',
                'signals': {'name_in_content': True, 'llm_verdict': 'unsure'},
            }
        }),
    }
    text = mod._background_text(lead)
    assert 'Possible website' in text
    assert 'https://maybe-acme.com' in text
    assert 'tentative' in text.lower()
    assert 'unsure' in text


def test_background_text_all_empty_returns_sentinel():
    lead = {'company': 'Acme'}
    assert mod._background_text(lead) == mod.BACKGROUND_EMPTY


def test_background_text_source_only_does_not_return_sentinel():
    lead = {'company': 'Acme', 'source': 'openmart'}
    text = mod._background_text(lead)
    assert text != mod.BACKGROUND_EMPTY
    assert 'Identified via openmart' in text


def test_background_text_owner_sources_omitted_when_no_attribution():
    lead = {'company': 'Acme', 'company_description': 'Does stuff.', 'enrichment_meta': {}}
    text = mod._background_text(lead)
    assert 'Owner sources' not in text


def test_background_text_system_notes_when_company_fallback_email():
    lead = {
        'company': 'Acme',
        'company_description': 'Plumbing services.',
        'owner_name': 'Bob',
        'owner_email': 'info@acme.com',
        'owner_phone': '555-0001',
        'enrichment_meta': {'owner_email': {'source': 'company_fallback'}},
    }
    text = mod._background_text(lead)
    assert 'System notes' in text
    assert 'company_fallback' in text


def test_seed_page_body_payload_shape():
    """_seed_page_body PATCHes the expected blocks to /v1/blocks/{page_id}/children."""
    captured = {}

    class FakeResp:
        status_code = 200
        def raise_for_status(self): pass
        def json(self): return {}

    def fake_patch(url, headers=None, json=None, timeout=None):
        captured['url'] = url
        captured['json'] = json
        return FakeResp()

    lead = {'company': 'Acme', 'company_description': 'Does stuff.'}
    with patch.dict(os.environ, {'NOTION_API_KEY': 'secret'}, clear=False), \
         patch('pipeline.notion.requests.patch', side_effect=fake_patch):
        mod._seed_page_body('page-abc', lead)

    assert captured['url'].endswith('/blocks/page-abc/children')
    children = captured['json']['children']
    types = [c['type'] for c in children]
    assert types == [
        'heading_2', 'paragraph', 'divider',
        'heading_2', 'paragraph', 'divider',
        'heading_2',
    ]
    assert children[0]['heading_2']['rich_text'][0]['text']['content'] == 'Background'
    assert children[3]['heading_2']['rich_text'][0]['text']['content'] == 'Call log'
    assert children[6]['heading_2']['rich_text'][0]['text']['content'] == 'Next steps'
    assert children[4]['paragraph']['rich_text'][0]['text']['content'] == (
        'Format: YYYY-MM-DD — Disposition — One-line summary'
    )


def test_build_seed_blocks_truncates_long_background():
    """Background paragraph must stay within Notion's 2000-char block limit."""
    lead = {'company': 'Acme', 'company_description': 'x' * 5000}
    blocks = mod._build_seed_blocks(lead)
    background_paragraph = blocks[1]['paragraph']['rich_text'][0]['text']['content']
    assert len(background_paragraph) <= 2000


def test_export_calls_post_then_seed_body():
    leads = [{'id': 1, 'company': 'Co A', 'enrichment_meta': {'x': {}}}]
    events = []
    seed_calls = []

    def fake_seed(page_id, lead):
        seed_calls.append(page_id)

    with patch.object(mod, 'get_leads_by_ids', return_value=leads), \
         patch.object(mod, 'NOTION_DATABASE_ID', 'db-123'), \
         patch.dict(os.environ, {'NOTION_API_KEY': 'secret'}, clear=False), \
         patch.object(mod, '_post_to_notion', return_value={'id': 'page-xyz'}), \
         patch.object(mod, '_seed_page_body', side_effect=fake_seed):
        result = mod.export_leads_to_notion([1], emit=lambda e: events.append(e))

    assert seed_calls == ['page-xyz']
    assert result['exported'] == 1


def test_export_continues_when_seed_body_fails():
    """POST succeeds, PATCH fails -> row counted, export_error emitted, loop continues."""
    leads = [
        {'id': 1, 'company': 'Co A', 'enrichment_meta': {'x': {}}},
        {'id': 2, 'company': 'Co B', 'enrichment_meta': {'y': {}}},
    ]
    events = []

    def flaky_seed(page_id, lead):
        if lead['id'] == 1:
            raise RuntimeError('block PATCH 500')

    with patch.object(mod, 'get_leads_by_ids', return_value=leads), \
         patch.object(mod, 'NOTION_DATABASE_ID', 'db-123'), \
         patch.dict(os.environ, {'NOTION_API_KEY': 'secret'}, clear=False), \
         patch.object(mod, '_post_to_notion', return_value={'id': 'page-x'}), \
         patch.object(mod, '_seed_page_body', side_effect=flaky_seed):
        result = mod.export_leads_to_notion([1, 2], emit=lambda e: events.append(e))

    assert result['exported'] == 2  # both rows exist; body failed only on first
    assert result['errors'] == 1
    error_events = [e for e in events if e['type'] == 'export_error']
    assert len(error_events) == 1
    assert error_events[0]['lead_id'] == 1
    assert 'block PATCH 500' in error_events[0]['message']
