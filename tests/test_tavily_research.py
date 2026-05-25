"""Tests for pipeline/tavily_research.py — the Tavily + Haiku research stage.

Mocks the Tavily HTTP call and the Anthropic SDK; the verifier signals are
exercised against real ``pipeline/google_search`` helpers because they have
no network deps.
"""
from unittest.mock import MagicMock, patch


def _tavily_response(results):
    """Build a fake Tavily ``/search`` response."""
    return {'results': results, 'answer': None}


def _haiku_response(payload: dict):
    """Build a fake Claude Haiku response carrying a JSON payload."""
    import json as _json
    response = MagicMock()
    response.content = [MagicMock(text=_json.dumps(payload))]
    response.usage = MagicMock(input_tokens=400, output_tokens=80)
    return response


def test_research_returns_empty_when_no_company():
    import pipeline.tavily_research as mod

    result = mod.research('')
    assert result.found_anything is False


def test_research_returns_empty_when_orthogonal_key_missing(monkeypatch):
    """Tavily routes through Orthogonal — without the API key the stage is a no-op."""
    import pipeline.tavily_research as mod

    monkeypatch.delenv('ORTHOGONAL_API_KEY', raising=False)
    result = mod.research('Acme Industrial', city='Carson', state='CA')
    assert result.found_anything is False


def test_research_returns_empty_when_tavily_returns_nothing(monkeypatch):
    import pipeline.tavily_research as mod

    monkeypatch.setenv('ORTHOGONAL_API_KEY', 'fake')
    with patch.object(mod, '_tavily_search', return_value={'results': []}):
        result = mod.research('Acme Industrial')

    assert result.found_anything is False


def test_research_extracts_owner_fields_from_tavily_results(monkeypatch):
    """End-to-end: Tavily returns aggregator snippets, Haiku extracts structured
    fields, verifier computes signals. The happy-path shape that rescues
    website-less leads."""
    import pipeline.tavily_research as mod

    monkeypatch.setenv('ORTHOGONAL_API_KEY', 'fake')

    tavily_results = [
        {
            'title': 'Exhart Company Profile',
            'url': 'https://www.datanyze.com/companies/exhart/19056286',
            'content': (
                'Headquarters 20364 Plummer St, Chatsworth, California, 91311, '
                'United States (818) 576-9638. CEO Michael Weiser. Company size 38 employees.'
            ),
        },
        {
            'title': 'Margaret Weiser - President and owner. at Exhart',
            'url': 'https://www.linkedin.com/in/margaret-weiser-05567430',
            'content': 'Margaret Weiser President and owner. at Exhart Environmental Systems',
        },
    ]
    extracted = {
        'owner_name': 'Margaret Weiser',
        'owner_title': 'President and owner',
        'owner_email': None,
        'owner_phone': '(818) 576-9638',
        'website': None,
        'address': '20364 Plummer St, Chatsworth, California 91311',
        'company_description': 'Home and garden products company.',
    }

    fake_claude = MagicMock()
    fake_claude.messages.create.return_value = _haiku_response(extracted)

    with patch.object(mod, '_tavily_search', return_value=_tavily_response(tavily_results)), \
         patch('pipeline.enrichment.claude', fake_claude):
        result = mod.research('Exhart', city='Chatsworth', state='California')

    assert result.found_anything is True
    assert result.owner_name == 'Margaret Weiser'
    assert result.owner_title == 'President and owner'
    assert result.owner_phone == '(818) 576-9638'
    assert result.address.startswith('20364 Plummer St')
    assert result.signals['name_in_results'] is True
    assert result.signals['owner_title_seniority'] == 3
    assert result.signals['owner_email_generic'] is True  # no email returned
    assert len(result.sources) == 2


def test_research_drops_generic_emails_via_signal(monkeypatch):
    """Generic mailboxes (info@, sales@) flagged so the caller knows not to
    promote them to owner_email."""
    import pipeline.tavily_research as mod

    monkeypatch.setenv('ORTHOGONAL_API_KEY', 'fake')

    extracted = {
        'owner_name': 'Bob Smith',
        'owner_title': 'CEO',
        'owner_email': 'info@example.com',
        'owner_phone': None,
        'website': None,
        'address': None,
        'company_description': None,
    }
    fake_claude = MagicMock()
    fake_claude.messages.create.return_value = _haiku_response(extracted)

    with patch.object(mod, '_tavily_search', return_value=_tavily_response([
            {'title': 'Acme', 'url': 'https://example.com', 'content': 'Acme is a thing.'}
         ])), \
         patch('pipeline.enrichment.claude', fake_claude):
        result = mod.research('Acme', city='LA', state='CA')

    assert result.owner_email == 'info@example.com'  # extracted as-is
    assert result.signals['owner_email_generic'] is True  # but flagged generic


def test_seniority_score_classifies_titles_correctly():
    import pipeline.tavily_research as mod

    assert mod._seniority_score('Owner') == 3
    assert mod._seniority_score('Co-Founder & CEO') == 3
    assert mod._seniority_score('President') == 3
    assert mod._seniority_score('Managing Partner') == 3
    assert mod._seniority_score('General Manager') == 2
    assert mod._seniority_score('VP of Sales') == 1
    assert mod._seniority_score('Director of Engineering') == 1
    assert mod._seniority_score('Senior Procurement Specialist') == 0
    assert mod._seniority_score(None) == 0
    assert mod._seniority_score('') == 0


def test_research_handles_malformed_haiku_output(monkeypatch):
    """Haiku returning non-JSON falls back to a sources-only result so the
    waterfall keeps moving."""
    import pipeline.tavily_research as mod

    monkeypatch.setenv('ORTHOGONAL_API_KEY', 'fake')

    fake_claude = MagicMock()
    bad_response = MagicMock()
    bad_response.content = [MagicMock(text='not actually json')]
    fake_claude.messages.create.return_value = bad_response

    with patch.object(mod, '_tavily_search', return_value=_tavily_response([
            {'title': 'X', 'url': 'https://x.com', 'content': 'something'}
         ])), \
         patch('pipeline.enrichment.claude', fake_claude):
        result = mod.research('Acme', city='LA', state='CA')

    assert result.found_anything is False
    # We still record the sources we consulted, for diagnostics.
    assert len(result.sources) == 1


def test_research_query_includes_company_city_state():
    import pipeline.tavily_research as mod

    q = mod._build_research_query('Acme Industrial', city='Carson', state='California')
    assert q.startswith('owner of Acme Industrial')
    assert 'Carson' in q
    assert 'California' in q


def test_research_query_works_without_location():
    import pipeline.tavily_research as mod

    q = mod._build_research_query('Acme Industrial')
    assert q == 'owner of Acme Industrial'


def test_looks_generic_email():
    import pipeline.tavily_research as mod

    assert mod._looks_generic_email('info@acme.com') is True
    assert mod._looks_generic_email('sales@acme.com') is True
    assert mod._looks_generic_email('hello@acme.com') is True
    assert mod._looks_generic_email('') is True
    assert mod._looks_generic_email(None) is True
    assert mod._looks_generic_email('mweiser@exhart.com') is False
    assert mod._looks_generic_email('margaret@exhart.com') is False
