"""Runtime getter for the generated ``api.nfl.com`` wrappers (:mod:`sportsdataverse.nfl.nfl_api`).

The generated flat-API module imports ``_get`` from here (via the
``getter_module`` field of ``tools/codegen/endpoints/nfl_api.yaml``) instead of
the shared no-auth :mod:`sportsdataverse._codegen_runtime`, because ``api.nfl.com``
requires a bearer token. Auth is shared with :mod:`sportsdataverse.nfl.nfl_games`:
when no ``headers`` dict is supplied, a fresh anonymous ``WEB_DESKTOP`` token is
minted via :func:`sportsdataverse.nfl.nfl_games.nfl_headers_gen`. Reuse one
``headers`` dict across many calls to avoid re-minting tokens.

Like every other wrapper in the package, the actual HTTP call goes through the
shared :func:`sportsdataverse.dl_utils.download` gateway (retry loop + cache +
ESPN-aware error handling) rather than calling :mod:`requests` directly.
"""

from __future__ import annotations

import sys as _sys
from typing import TYPE_CHECKING, Dict, List, Optional, Union

from sportsdataverse._codegen_runtime import _json_body, _transport_errors
from sportsdataverse.dl_utils import _DownloadOptions, download
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.nfl.nfl_games import nfl_headers_gen

if _sys.version_info >= (3, 11):
    from typing import Unpack as _Unpack

if TYPE_CHECKING:
    import requests

    from sportsdataverse.cache import CachedResponse


__all__ = ["_get", "_bool_str"]


def _bool_str(value: Optional[bool]) -> Optional[str]:
    """Render a Python bool as the lowercase ``"true"``/``"false"`` api.nfl.com expects.

    Passes ``None`` through unchanged so ``_get`` still strips it from the query
    string (mirrors :func:`sportsdataverse._codegen_runtime.bool_str`); otherwise a
    ``None`` flag would serialize to the literal ``"none"`` and reach the wire.
    """
    if value is None:
        return None
    return str(value).lower()


def _fetch(
    url: str,
    params: dict | None = None,
    headers: dict[str, str] | None = None,
    **kwargs: _Unpack[_DownloadOptions],
) -> requests.Response | CachedResponse:
    """One ``api.nfl.com`` answer, minting a token when ``headers`` is ``None``; raises as :func:`_get` does."""
    if headers is None:
        headers = nfl_headers_gen()
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    with _transport_errors(url):
        return download(url=url, params=clean, headers=headers, **kwargs)


def _get(
    url: str,
    params: Optional[Dict] = None,
    headers: Optional[Dict[str, str]] = None,
    **kwargs: _Unpack[_DownloadOptions],
) -> Union[Dict, List]:
    """GET a JSON payload from ``api.nfl.com``, minting a token if needed.

    Args:
        url: Absolute ``api.nfl.com`` URL.
        params: Query params; ``None`` values are stripped.
        headers: A :func:`nfl_headers_gen` dict to reuse; minted fresh when ``None``.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`
            (e.g. ``timeout``, ``proxy``, ``num_retries``).

    Returns:
        The parsed JSON response body -- a ``dict`` for most endpoints, or a
        ``list`` for bare-array endpoints (e.g. ``weekly-game-details``).

    Raises:
        NoDataError: api.nfl.com answered 404.
        ValueError: api.nfl.com answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries (an
            expired token's 401, a 429, a 5xx), or a 2xx whose body is empty (not
            204/205) or not JSON, or an object carrying a non-empty GraphQL ``errors``
            list (a partial answer is an unknown one).
    """
    body = _json_body(_fetch(url, params, headers, **kwargs), url)
    if isinstance(body, dict) and body.get("errors"):
        raise AssetFetchError(f"{url} answered with GraphQL errors: {str(body['errors'])[:200]}")
    return body
