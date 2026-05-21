"""Orthogonal Run API client with optional x402 fallback.

The enrichment pipeline should prefer Orthogonal prepaid credits when
ORTHOGONAL_API_KEY is available, while retaining x402 as a fallback during the
migration.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Callable

import requests
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

ORTHOGONAL_RUN_URL = os.getenv('ORTHOGONAL_RUN_URL', 'https://api.orthogonal.com/v1/run')


class OrthogonalInsufficientBalanceError(RuntimeError):
    """Raised when Orthogonal Run API rejects a call for insufficient balance/credits."""


# Once Orthogonal signals insufficient balance, short-circuit subsequent calls in
# the same process so we don't burn time on calls we know will fail.
_insufficient_balance = False


def has_api_key() -> bool:
    return bool(os.getenv('ORTHOGONAL_API_KEY', '').strip())


def is_insufficient_balance() -> bool:
    return _insufficient_balance


def reset_insufficient_balance() -> None:
    global _insufficient_balance
    _insufficient_balance = False


def _looks_like_insufficient_balance(text: str | None) -> bool:
    if not text:
        return False
    lo = text.lower()
    if 'insufficient' not in lo:
        return False
    return any(keyword in lo for keyword in ('balance', 'credit', 'fund'))


def _extract_payload_error(payload: Any) -> str:
    if not isinstance(payload, dict):
        return ''
    parts = []
    for key in ('error', 'message', 'detail'):
        val = payload.get(key)
        if val:
            parts.append(str(val))
    return ' '.join(parts)


def _headers() -> dict[str, str]:
    return {
        'Authorization': f"Bearer {os.getenv('ORTHOGONAL_API_KEY', '').strip()}",
        'Content-Type': 'application/json',
    }


def _unwrap_run_payload(payload: Any) -> Any:
    if isinstance(payload, dict) and payload.get('success') is True and 'data' in payload:
        return payload['data']
    return payload


def _stringify_query(query: dict | None) -> dict:
    if not query:
        return {}
    return {key: str(value) for key, value in query.items() if value is not None}


def run_api(
    api: str,
    path: str,
    *,
    query: dict | None = None,
    body: dict | None = None,
    timeout: int | float = 30,
) -> Any:
    global _insufficient_balance
    if not has_api_key():
        raise RuntimeError('ORTHOGONAL_API_KEY is not configured')
    if _insufficient_balance:
        raise OrthogonalInsufficientBalanceError('Orthogonal credits exhausted')
    resp = requests.post(
        ORTHOGONAL_RUN_URL,
        json={
            'api': api,
            'path': path,
            'query': _stringify_query(query),
            'body': body or {},
        },
        headers=_headers(),
        timeout=timeout,
    )

    # Insufficient-balance detection on non-2xx — flexible match on response body
    # so we don't need an exact error shape from Orthogonal.
    if not resp.ok:
        body_text = (resp.text or '').strip()
        if _looks_like_insufficient_balance(body_text):
            _insufficient_balance = True
            raise OrthogonalInsufficientBalanceError(body_text[:500] or 'Insufficient Orthogonal balance')
        resp.raise_for_status()

    payload = resp.json()
    # Insufficient-balance detection on 200-with-success-false envelope.
    if isinstance(payload, dict) and payload.get('success') is False:
        err_text = _extract_payload_error(payload)
        if _looks_like_insufficient_balance(err_text):
            _insufficient_balance = True
            raise OrthogonalInsufficientBalanceError(err_text[:500] or 'Insufficient Orthogonal balance')

    return _unwrap_run_payload(payload)


def call_with_fallback(
    api: str,
    path: str,
    *,
    query: dict | None = None,
    body: dict | None = None,
    timeout: int | float = 30,
    fallback: Callable[[], Any] | None = None,
) -> Any:
    """Prefer Orthogonal Run API, falling back to x402 if needed."""
    if has_api_key():
        try:
            return run_api(api, path, query=query, body=body, timeout=timeout)
        except OrthogonalInsufficientBalanceError:
            # Surface the insufficient-balance signal so the run can emit the
            # popup once and stop trying paid calls. Don't fall through to x402:
            # the user explicitly opted into Orthogonal as the primary provider.
            raise
        except requests.exceptions.Timeout:
            raise
        except requests.exceptions.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status is not None and 400 <= status < 500:
                raise
            logger.warning('Orthogonal run failed for %s %s: %s', api, path, exc)
            if fallback is None:
                raise
        except Exception as exc:
            logger.warning('Orthogonal run failed for %s %s: %s', api, path, exc)
            if fallback is None:
                raise
    if fallback is None:
        return run_api(api, path, query=query, body=body, timeout=timeout)
    return fallback()
