"""HTTP getter for the JSON API behind wtatennis.com (rankings, players, tournaments, matches).

No key. The routes are undocumented: sdv-py calls them only when you run a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, later_page
from sportsdataverse.errors import AssetFetchError

__all__: list = []

HOST = "https://api.wtatennis.com/tennis"
FEED = LeagueFeed(
    routes=[
        r"/tennis/players/(?P<player_id>\d+)/headtohead/(?P<opponent_id>\d+)",
        r"/tennis/players/(?P<player_id>\d+)/year/(?P<year>\d+)",
        r"/tennis/players/(?P<player_id>\d+)(?:/\w+)?",
        r"/tennis/tournaments/(?P<tournament_id>\d+)/(?P<year>\d+)/matches/(?P<match_id>\w+)/\w+",
        r"/tennis/tournaments/(?P<tournament_id>\d+)/(?P<year>\d+)(?:/\w+)?",
    ]
)

#: Rows the API puts on a page. It caps a larger ``pageSize`` at this without saying so.
PAGE_SIZE = 100
#: Pages one call may fetch.
MAX_PAGES = 60
# The paged routes, by the end of their path, and the key their rows are under ("items": a bare array).
_PAGED = {"/players/ranked": "items", "/players": "content", "/tournaments/": "content", "/matches": "matches"}
_DISCIPLINES = ("singles", "doubles")


def _route_query(url: str, params: dict[str, Any]) -> dict[str, Any]:
    """The wire query of ``params``: ``discipline`` is spelled differently by each route that takes it."""
    query = {k: v for k, v in params.items() if v is not None}
    if _rows_key(url) is not None:
        query["pageSize"] = PAGE_SIZE
    discipline = query.pop("discipline", None)
    if discipline is None:
        return query
    name = str(discipline).lower()
    if name not in _DISCIPLINES:
        raise ValueError(f"discipline must be 'singles' or 'doubles', not {discipline!r}")
    if url.endswith("/players/ranked"):
        # Both are needed: a mixed pair answers 200 with a list that is neither ranking.
        return {"type": f"rank{name.capitalize()}", "metric": name.upper(), **query}
    return {"type": name[0].upper(), **query}


def _rows_key(url: str) -> str | None:
    if "/tournaments/" in url and not url.endswith("/tournaments/"):
        return None  # everything about one edition comes in one answer
    return next((key for tail, key in _PAGED.items() if url.endswith(tail)), None)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route; a paged one is read to its last page unless ``params`` names a ``page``.

    Args:
        url: The fully built route URL.
        params: Query values. ``discipline`` (``"singles"`` or ``"doubles"``) becomes the route's own parameters.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The JSON object, stamped with the request; a bare array comes back under ``items``.

    Raises:
        NoDataError: HTTP 404, an unknown player.
        ValueError: HTTP 400 or 422, an unknown ``discipline``, or more than :data:`MAX_PAGES` pages.
        AssetFetchError: any other failed request.
    """
    query = _route_query(url, params or {})
    key = _rows_key(url)
    if key is None:
        return FEED.get(url, query, **kwargs)
    body = FEED.get(url, query, **kwargs)
    if "page" in query:
        return body
    # The API's page count is 0 on some routes, so a short page is the only reliable end.
    page, last = 0, body.get(key)
    if not isinstance(last, list) or len(last) != PAGE_SIZE:
        return body
    # A feed cache can hand out the same page on the next request.
    body = {**body, key: list(last)}
    while len(last) == PAGE_SIZE:
        page += 1
        if page >= MAX_PAGES:
            raise ValueError(f"{url} has over {MAX_PAGES} pages for these arguments: narrow them, or pass page=")
        with later_page(url, page + 1):
            last = FEED.get(url, {**query, "page": page}, **kwargs).get(key)
        if not isinstance(last, list):
            raise AssetFetchError(f"{url} answered page {page + 1} without its list")
        body[key].extend(last)
    return body
