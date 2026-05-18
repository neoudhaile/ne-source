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


def test_lead_to_notion_properties_full():
    lead = {
        'company': 'Sparkle Wash',
        'owner_name': 'John Doe',
        'owner_email': 'john@sparkle.com',
        'owner_phone': '555-1234',
        'website': 'https://sparkle.com',
        'industry': 'Car Wash',
        'city': 'Los Angeles',
        'state': 'CA',
        'tier': 'tier_1',
        'rating': 4.5,
        'review_count': 120,
        'employee_count': 15,
        'year_established': 2005,
        'revenue_estimate': '$1M-$5M',
        'company_description': 'Full service car wash',
        'services_offered': ['wash', 'detail', 'wax'],
        'owner_linkedin': 'https://linkedin.com/in/johndoe',
        'google_maps_url': 'https://maps.google.com/...',
        'tier_reason': 'Strong fit for acquisition',
        'source': 'openmart',
    }

    props = mod._lead_to_notion_properties(lead)

    assert props['Company']['title'][0]['text']['content'] == 'Sparkle Wash'
    assert props['Owner Email']['email'] == 'john@sparkle.com'
    assert props['Owner Phone']['phone_number'] == '555-1234'
    assert props['Website']['url'] == 'https://sparkle.com'
    assert props['Industry']['select']['name'] == 'Car Wash'
    assert props['Tier']['select']['name'] == 'tier_1'
    assert props['Rating']['number'] == 4.5
    assert props['Services']['rich_text'][0]['text']['content'] == 'wash, detail, wax'


def test_lead_to_notion_properties_maps_unknown_industry_to_other():
    lead = {'company': 'Test Corp', 'industry': 'Pest Control'}

    props = mod._lead_to_notion_properties(lead)

    assert props['Industry']['select']['name'] == 'Other'


def test_lead_to_notion_properties_company_contact_split():
    lead = {
        'company': 'Acme',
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
    assert 'Owner Email' not in props


def test_export_leads_to_notion_calls_api():
    leads = [
        {'id': 1, 'company': 'Co A', 'enrichment_meta': {'x': {}}},
        {'id': 2, 'company': 'Co B', 'enrichment_meta': None},
    ]
    events = []

    with patch.object(mod, 'get_leads_by_ids', return_value=leads), \
         patch.object(mod, 'NOTION_DATABASE_ID', 'db-123'), \
         patch.dict(os.environ, {'NOTION_API_KEY': 'secret'}, clear=False), \
         patch.object(mod, '_post_to_notion', return_value={'id': 'page-1'}) as mock_post:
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
    assert 'Sparkle Wash' in text
    assert 'Los Angeles, CA' in text
    assert '15 employees' in text
    assert '$1M–$5M' in text
    assert 'wash, detail, wax' in text
    assert 'name: hunter' in text
    assert 'phone: sixtyfour' in text


def test_background_text_drops_empty_clauses():
    lead = {'company': 'Acme', 'company_description': 'Does stuff.'}
    text = mod._background_text(lead)
    assert 'Does stuff' in text
    assert 'employees' not in text
    assert 'revenue' not in text.lower()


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
