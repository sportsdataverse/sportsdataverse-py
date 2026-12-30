"""Runtime getter for the generated ``uefa`` wrappers (UEFA front-end APIs).

The four keyless hosts (``comp`` / ``match`` / ``standings`` / ``matchstats``
``.uefa.com``) sit behind Akamai, which answers ``403 Access Denied`` to the
shared runtime's default ``python-requests`` User-Agent on every route and ``200``
to the same request carrying a browser User-Agent (probed 2026-10-06 from the
droplet). This thin wrapper therefore sends a browser User-Agent plus the
``Accept`` / ``Origin`` pair the reference captures were taken with, and otherwise
defers to :func:`sportsdataverse.dl_utils.download` -- same retry budget, same
error vocabulary, no second HTTP path. A caller's ``headers=`` wins key-by-key.

``matches``, ``players`` and ``teams`` answer 404 unless the request carries both
``limit`` and ``offset``, so the wrappers default them to ``500`` and ``0``. A
Champions League season has 281 matches and 82 teams but more than 500 players
(checked 2026-12-22), so a full first page warns that more may follow.
"""

from __future__ import annotations

import warnings
from typing import Any

from sportsdataverse._codegen_runtime import _CHROME_UA, _json_body, _json_collection, _transport_errors
from sportsdataverse.dl_utils import download

__all__ = ["UEFA_HEADERS", "_get"]

# The default ``limit`` in ``tools/codegen/endpoints/uefa.yaml``.
_DEFAULT_LIMIT = 500

UEFA_HEADERS: dict[str, str] = {
    "User-Agent": _CHROME_UA,
    "Accept": "application/json",
    "Origin": "https://www.uefa.com",
}


def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any] | list[Any]:
    """GET ``url`` as JSON with the browser headers the UEFA edge requires.

    Args:
        url: fully-built request URL (host + substituted path).
        params: query-string parameters; ``None`` values are dropped.
        **kwargs: forwarded to :func:`sportsdataverse.dl_utils.download`. A
            ``headers`` mapping is merged over :data:`UEFA_HEADERS`.

    Returns:
        The parsed JSON body -- a ``list`` for every captured UEFA route.

    Raises:
        sportsdataverse.errors.NoDataError: the host answered 404.
        ValueError: the host answered 400 / 422 -- the request is wrong.
        sportsdataverse.errors.AssetFetchError: any other non-2xx (a 403 means the
            edge rejected the client) or a connection failure after retries, or a
            2xx whose body is empty or not JSON.

    Warns:
        UserWarning: a request for the default first page came back full, so more rows may follow.

    Example:
        Basic use::

            from sportsdataverse.soccer.uefa_runtime import _get

            body = _get("https://comp.uefa.com/v2/competitions", {"competitionIds": "1"})
            print(body[0]["code"])
    """
    headers = {**UEFA_HEADERS, **(kwargs.pop("headers", None) or {})}
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    with _transport_errors(url):
        resp = download(url=url, params=clean, headers=headers, **kwargs)
    body = _json_body(resp, url)
    first_page = str(clean.get("limit")) == str(_DEFAULT_LIMIT) and str(clean.get("offset")) == "0"
    if first_page and isinstance(body, list) and len(body) == _DEFAULT_LIMIT:
        warnings.warn(
            f"UEFA answered the first {_DEFAULT_LIMIT} rows of {url}; more may follow. "
            f"Call again with offset='{_DEFAULT_LIMIT}' for the next page.",
            UserWarning,
            stacklevel=3,
        )
    return _json_collection(body, url)
