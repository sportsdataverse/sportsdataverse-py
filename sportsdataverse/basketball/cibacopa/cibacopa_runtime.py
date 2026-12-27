"""Runtime for the generated CIBACOPA wrappers (``cibacopa.mx``, the league's own site, keyless JSON).

Every request goes through :data:`SESSION`, a shared polite session (at least one second between requests to the
host; a 403 is never retried). A 404 is ``NoDataError``; any other non-2xx, a dead connection, an empty or unreadable
200 is ``AssetFetchError``.

Measured against the live site (2026-12-26): the game list is cut to 100 rows, oldest first, unless a ``limit`` is
sent, so the newest games would go missing. :data:`GAMES_LIMIT` is sent, and a list that reaches it is refused.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball import basketball_runtime as _bb
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://cibacopa.mx"

#: Rows asked for from the game list (about 260 games a season).
GAMES_LIMIT = 5000

#: The pooled session every cibacopa.mx request goes through.
SESSION = _bb.PoliteSession()

_ROUTES = {f"/api/public/{name}" for name in ("games", "teams", "standings", "players")}


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET a cibacopa.mx route and return ``{"rows": <body>}``.

    Args:
        url: the URL a generated wrapper built.
        params: accepted empty from the generated wrappers; no route takes any, so a value raises.
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        ``rows`` is the list the route answers, or the standings object.

    Raises:
        NoDataError: HTTP 404, or an empty list.
        ValueError: a URL that is not one of the wrapped routes.
        AssetFetchError: any other failed or wrong answer, a cut-off game list included.
        TypeError: a query, or an unsupported keyword argument.
    """
    if extra := sorted({*kwargs, *(params or {})}):
        raise TypeError(f"unsupported argument(s) for a CIBACOPA request: {extra}")
    where, path = _rt._where(url), urlsplit(url).path
    if not url.startswith(HOST + "/") or path not in _ROUTES:
        raise ValueError(f"not a CIBACOPA route: {where}")
    games = path.endswith("/games")
    body = _bb._fetch_json(url, {"limit": GAMES_LIMIT} if games else None, session=SESSION)
    rows = body.get("entries") if path.endswith("/standings") and isinstance(body, dict) else body
    if not isinstance(rows, list):
        raise AssetFetchError(f"{where}: the body is not the list the route answers")
    if not rows:
        raise NoDataError(f"{where}: the site lists nothing")
    if games and len(rows) >= GAMES_LIMIT:
        raise AssetFetchError(f"{where}: {len(rows)} games reach the limit asked for, so the newest may be missing")
    return {"rows": body}
