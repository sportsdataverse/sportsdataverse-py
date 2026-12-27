"""HTTP getter for Sumo-API (``sumo-api.com``): professional sumo since 1958.

Free for sumo projects, commercial ones included, and no key. Sumo-API asks every page or screen that shows its data
for a visible credit and link ("Sumo data provided by Sumo-API.com"), and callers to cache what they fetch.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import ITEMS_KEY, LeagueFeed, later_page

__all__: list = []

HOST = "https://www.sumo-api.com/api"
FEED = LeagueFeed(
    routes=(
        r"/api/basho/(?P<basho_id>\d+)(?:/(?:banzuke|torikumi)/(?P<division>\w+)(?:/(?P<day>\d+))?)?",
        r"/api/rikishi/(?P<rikishi_id>\d+)(?:/(?:matches(?:/(?P<opponent_id>\d+))?|stats))?",
    )
)

#: The most rows a route sends at once, whatever ``limit`` says. The answer does not say it was cut.
PAGE_ROWS = {"rikishis": 1000, "measurements": 100, "ranks": 100, "shikonas": 100}


def _rows(body: dict[str, Any]) -> list[Any]:
    """The list an answer holds, itself and not a copy."""
    return next((body[k] for k in ("records", ITEMS_KEY) if isinstance(body.get(k), list)), [])


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route. A list the API cuts (:data:`PAGE_ROWS`) is read to its end unless the caller pages it.

    Returns:
        The route's JSON with ``_request`` (the path arguments and query values) added; a route that answers a JSON
        array comes back under ``items``. ``{}`` on a 204 / 205, which is how an unknown wrestler is answered.

    Raises:
        NoDataError: HTTP 404.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    body = FEED.get(url, params, **kwargs)
    size = PAGE_ROWS.get(url.rsplit("/", 1)[-1])
    if size is None or {"limit", "skip"} & {k for k, v in (params or {}).items() if v is not None}:
        return body
    rows = _rows(body)
    while rows and len(rows) % size == 0:
        with later_page(url, len(rows) // size + 1):
            more = FEED.get(url, {**(params or {}), "skip": len(rows)}, **kwargs)
        page = _rows(more)
        if not page:
            break
        rows.extend(page)
    return body
