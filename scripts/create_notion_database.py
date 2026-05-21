"""Create the Ne'Source Leads database in Notion.

One-shot setup script. Requires:
  - NOTION_API_KEY in .env (already needed for export)
  - NOTION_PARENT_PAGE_ID in .env, OR --parent passed on the command line

The integration must be shared with the parent page in Notion's UI
(Share -> Connect to your integration) before this script can write to it.

Schema mirrors every property `pipeline/notion.py::_lead_to_notion_properties`
writes, so the exporter has somewhere to land each field.

Usage:
  venv/bin/python scripts/create_notion_database.py
  venv/bin/python scripts/create_notion_database.py --parent <page-url-or-id>
  venv/bin/python scripts/create_notion_database.py --list-pages
"""

import argparse
import os
import sys

import requests
from dotenv import load_dotenv

load_dotenv()

NOTION_API = 'https://api.notion.com/v1'
NOTION_VERSION = '2022-06-28'
DATABASE_TITLE = "Ne'Source Leads"

_HEX = set('0123456789abcdefABCDEF')


def headers() -> dict:
    token = os.getenv('NOTION_API_KEY', '').strip()
    if not token:
        sys.exit('NOTION_API_KEY missing from .env')
    return {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json',
        'Notion-Version': NOTION_VERSION,
    }


def normalize_page_id(value: str) -> str:
    """Accept a Notion page URL or raw ID and return a dashed UUID.

    A Notion page URL is `.../<Title>-<32hexID>?<query>`, so the page ID
    is the trailing 32 hex characters once the query string and dashes
    are removed. Taking the trailing run (not a regex search) avoids the
    case where a hex-only tail of the title (e.g. "sour-CE-") bleeds into
    the match window and shifts it.
    """
    cleaned = value.strip().split('?')[0].split('#')[0].rstrip('/').replace('-', '')
    candidate = cleaned[-32:]
    if len(candidate) != 32 or any(c not in _HEX for c in candidate):
        sys.exit(f'Could not extract a 32-char page ID from: {value}')
    raw = candidate.lower()
    return f'{raw[0:8]}-{raw[8:12]}-{raw[12:16]}-{raw[16:20]}-{raw[20:32]}'


def list_pages() -> None:
    """Print every page the integration has been granted access to."""
    resp = requests.post(
        f'{NOTION_API}/search',
        headers=headers(),
        json={'filter': {'property': 'object', 'value': 'page'}},
        timeout=15,
    )
    resp.raise_for_status()
    results = resp.json().get('results', [])
    if not results:
        print('No pages accessible. In Notion, open a page -> Share -> Connect')
        print("your integration so this script can create a database inside it.")
        return
    print(f'Found {len(results)} page(s) the integration can access:\n')
    for page in results:
        title = _page_title(page) or '(untitled)'
        page_id = page.get('id', '')
        url = page.get('url', '')
        print(f'  {page_id}  {title}')
        if url:
            print(f'    {url}')


def _page_title(page: dict) -> str:
    props = page.get('properties') or {}
    for prop in props.values():
        if prop.get('type') == 'title':
            chunks = prop.get('title') or []
            return ''.join(chunk.get('plain_text', '') for chunk in chunks)
    return ''


def build_schema() -> dict:
    """
    27-column CRM schema. System-owned columns are written by
    pipeline/notion.py; rep-owned columns (Status, Disposition,
    Last Contacted, Next Action, Next Action Date, Assigned To)
    are never written by the exporter but exist so reps see them.
    """
    return {
        # Group A — scan / identity (system-owned)
        'Company': {'title': {}},
        'Summary': {'rich_text': {}},
        'Industry': {
            'select': {
                'options': [
                    {'name': 'Car Wash', 'color': 'blue'},
                    {'name': 'Insurance', 'color': 'green'},
                    {'name': 'Other', 'color': 'gray'},
                ]
            }
        },
        'Tier': {
            'select': {
                'options': [
                    {'name': 'tier_1', 'color': 'green'},
                    {'name': 'tier_2', 'color': 'yellow'},
                    {'name': 'tier_3', 'color': 'red'},
                ]
            }
        },
        'Employees': {'number': {'format': 'number'}},
        'Revenue Estimate': {'rich_text': {}},
        'Location': {'rich_text': {}},

        # Group B — contact + evidence (system-owned)
        'Owner': {'rich_text': {}},
        'Owner Phone': {'phone_number': {}},
        'Owner Email': {'email': {}},
        'Company Phone': {'phone_number': {}},
        'Company Email': {'email': {}},
        'Website': {'url': {}},
        'Google Maps': {'url': {}},
        'Owner LinkedIn': {'url': {}},
        'Year Established': {'number': {'format': 'number'}},
        'Services': {'rich_text': {}},
        'Source': {'rich_text': {}},
        'Owner Sources': {'rich_text': {}},
        'Notes': {'rich_text': {}},
        'Exported At': {'created_time': {}},

        # Group C — workflow (rep-owned, exporter never writes)
        'Status': {
            'select': {
                'options': [
                    {'name': 'New', 'color': 'gray'},
                    {'name': 'Attempted', 'color': 'yellow'},
                    {'name': 'Connected', 'color': 'blue'},
                    {'name': 'Qualified', 'color': 'green'},
                    {'name': 'Nurture', 'color': 'purple'},
                    {'name': 'Not a Fit', 'color': 'orange'},
                    {'name': 'Disqualified', 'color': 'red'},
                ]
            }
        },
        'Disposition': {
            'select': {
                'options': [
                    {'name': 'Voicemail', 'color': 'yellow'},
                    {'name': 'No Answer', 'color': 'gray'},
                    {'name': 'Connected — Interested', 'color': 'green'},
                    {'name': 'Callback Requested', 'color': 'blue'},
                    {'name': 'Not Interested', 'color': 'orange'},
                    {'name': 'Wrong Number', 'color': 'red'},
                    {'name': 'Bad Fit', 'color': 'red'},
                ]
            }
        },
        'Last Contacted': {'date': {}},
        'Next Action': {'rich_text': {}},
        'Next Action Date': {'date': {}},
        'Assigned To': {'select': {'options': []}},
    }


def create_database(parent_page_id: str) -> dict:
    payload = {
        'parent': {'type': 'page_id', 'page_id': parent_page_id},
        'title': [{'type': 'text', 'text': {'content': DATABASE_TITLE}}],
        'properties': build_schema(),
    }
    resp = requests.post(
        f'{NOTION_API}/databases',
        headers=headers(),
        json=payload,
        timeout=20,
    )
    if resp.status_code >= 400:
        sys.exit(f'Notion error {resp.status_code}: {resp.text}')
    return resp.json()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--parent',
        help='Parent page URL or ID. Falls back to NOTION_PARENT_PAGE_ID in .env.',
    )
    parser.add_argument(
        '--list-pages',
        action='store_true',
        help='List every page the Notion integration can access and exit.',
    )
    args = parser.parse_args()

    if args.list_pages:
        list_pages()
        return

    raw_parent = args.parent or os.getenv('NOTION_PARENT_PAGE_ID', '').strip()
    if not raw_parent:
        print('No parent page provided.\n')
        print('Either pass --parent <url-or-id>, or set NOTION_PARENT_PAGE_ID in .env.')
        print('Before this script can write, the parent page must be shared with')
        print("the integration in Notion's UI (Share -> Connect).\n")
        print('To see which pages are reachable right now:')
        print('  venv/bin/python scripts/create_notion_database.py --list-pages')
        sys.exit(1)

    parent_id = normalize_page_id(raw_parent)
    result = create_database(parent_id)
    db_id = result.get('id', '')
    db_url = result.get('url', '')

    print(f'Created database "{DATABASE_TITLE}"')
    print(f'  id:  {db_id}')
    if db_url:
        print(f'  url: {db_url}')
    print()
    print('Paste this line into your .env (next to NOTION_API_KEY):')
    print(f'  NOTION_DATABASE_ID={db_id}')


if __name__ == '__main__':
    main()
