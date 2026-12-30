"""HTTP getter for the API behind Major League Volleyball's site, mlvb.com.

sdv-py calls it only when you call a function, one request at a time, and publishes no data from it. The
players' birth dates and ages are taken out of every answer, the raw one too.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, at, later_page, without_birth_dates
from sportsdataverse.errors import AssetFetchError

__all__: list = []

HOST = "https://mlvb.com/api"
FEED = LeagueFeed(routes=(r"/api/rosters/(?P<roster_id>\d+)/player-rosters",), headers={"Accept": "application/json"})

#: The most rows the site sends at once; it sends 15 when not told.
PAGE_ROWS = 200
#: Bound automatic downloads if provider metadata is corrupt. Never return a truncated table.
MAX_PAGES = 100


def _page_count(body: dict[str, Any]) -> int:
    """A single-page route can omit pagination metadata."""
    count = at(body, "meta.last_page")
    if count is None:
        return 1
    if isinstance(count, str):
        digits = count.strip().lstrip("0")
        if len(digits) <= len(str(MAX_PAGES)) and digits.isdecimal():
            count = int(digits)
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= MAX_PAGES:
        raise AssetFetchError(f"MLV last_page must be an integer from 1 to {MAX_PAGES}")
    return count


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route, and the pages after the first.

    Args:
        url: The fully built route URL.
        params: Query values.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The route's JSON with ``_request`` (the path arguments and query values) added and every page's rows in ``data``.

    Raises:
        NoDataError: HTTP 404.
        ValueError: HTTP 400 or 422, such as an id that is not a number.
        AssetFetchError: any other failed request, invalid or excessive page counts, or a page without its rows.
    """
    query = {"per_page": PAGE_ROWS, **(params or {})}
    # the response cache would keep the birth dates
    kwargs["cache_ttl"] = 0
    body = FEED.get(url, query, **kwargs)
    pages = _page_count(body)
    if pages > 1:
        first = body.get("data")
        if not isinstance(first, list):
            raise AssetFetchError(f"{url} answered page 1 without its rows")
        body = {**body, "data": first.copy()}
    for page in range(2, pages + 1):
        with later_page(url, page):
            rows = FEED.get(url, {**query, "page": page}, **kwargs).get("data")
        if not isinstance(rows, list):
            raise AssetFetchError(f"{url} answered page {page} without its rows")
        body["data"].extend(rows)
    filtered: object = without_birth_dates(body, "age")
    if not isinstance(filtered, dict):
        raise AssetFetchError("Expected an MLV response object after removing birth dates and ages")
    return filtered
