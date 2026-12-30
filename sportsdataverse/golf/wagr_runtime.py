"""Getter for the World Amateur Golf Ranking (wagr.com): its JSON API and its event pages.

The ranking belongs to R&A Rules Limited and the USGA. Its terms allow the ranking to be reproduced with credit, and
bar altering it or building another ranking from it.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import requests

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, at, later_page
from sportsdataverse._site_pages import SitePages, next_props
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

SITE = "https://www.wagr.com"
FEED = LeagueFeed()
PAGES = SitePages({r"/events/(?P<event_id>\d+)": next_props("eventDetailsData", "eventResultsData")}, FEED)
#: How each route names men and women. The wrong form is not refused: it answers with the men.
_GENDER: dict[str, tuple[str, dict[str, Any]]] = {
    "getRankings": ("rankingsType", {"men": 0, "women": 1}),
    "getEvents": ("gender", {"men": "M", "women": "F"}),
    "getPlayerNumberOnes": ("gender", {"men": 0, "women": 1}),
    "getPlayersTurnedPro": ("gender", {"men": 0, "women": 1}),
}
PAGE_SIZE = 500
MAX_PAGES = 10


class _Session(requests.Session):
    """Follows no redirect: the site answers what it does not have with one to its 404 page on another host."""

    def request(self, method: str | bytes, url: str | bytes, *args: Any, **kwargs: Any) -> requests.Response:
        """Send the request; a redirect to the 404 page is returned as a 404."""
        kwargs["allow_redirects"] = False
        resp = super().request(method, url, *args, **kwargs)
        if resp.is_redirect and "/404" in resp.headers["location"]:
            resp.status_code = 404
        return resp


SESSION = _Session()


# The lists that are read whole unless a page is asked for: where the rows and their number are.
_WHOLE = {
    "getEvents": ("events", "eventsTableSettings.totalNumberOfEvents"),
    "getPlayerEvents": ("playerProfileEvents", "playerEventsSettings.totalNumberOfEvents"),
}


def _route_query(url: str, params: dict[str, Any]) -> dict[str, Any]:
    """The query sent for a wrapper's arguments: the route's own words, and the first page of a list read whole."""
    route = url.rsplit("/", 1)[-1]
    query = {k: v for k, v in params.items() if v is not None}
    if route in _GENDER:
        name, codes = _GENDER[route]
        gender = query.pop("gender", "men")
        if gender not in codes:
            raise ValueError(f"gender must be men or women, not {gender!r}")
        query[name] = codes[gender]
    if route == "getEvents":
        query.setdefault("year", dt.date.today().year)
        query["tab"] = query["year"]
    if route in _WHOLE and "pageNumber" not in query:
        query.update(pageNumber=1, pageSize=PAGE_SIZE)
    return query


def _page_events(body: dict[str, Any], key: str, url: str, page: int) -> list[dict[str, Any]]:
    """Read event objects without treating an error message or its keys as results."""
    rows = body.get(key)
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise AssetFetchError(f"{url} gave no valid {key} list on page {page}")
    return rows


def _every_page(url: str, query: dict[str, Any], key: str, total: str, **kwargs: Any) -> dict[str, Any]:
    """The answer with the rows of every page joined under ``key``."""
    body = FEED.get(url, query, **kwargs)
    rows = list(_page_events(body, key, url, 1))
    count = at(body, total)
    if count is None and not rows:
        return body
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise AssetFetchError(f"{url} gave no valid event count")
    pages = -(-count // PAGE_SIZE)
    if pages > MAX_PAGES:
        raise ValueError(f"{url} has {pages} pages of {PAGE_SIZE} for these arguments: narrow them, or pass page=")
    for page in range(2, pages + 1):
        with later_page(url, page):
            more = FEED.get(url, {**query, "pageNumber": page}, **kwargs)
        if at(more, total) != count:
            raise AssetFetchError(f"{url} changed the event count on page {page}")
        rows.extend(_page_events(more, key, url, page))
    if len(rows) != count:
        raise AssetFetchError(f"{url} gave {len(rows)} of the {count} rows it says it has")
    ids = {str(row.get("eventId")) for row in rows}
    if len(ids) != count or not all(i.isdecimal() for i in ids):
        raise AssetFetchError(f"{url} gave missing or repeated event identifiers in {key}")
    return {**body, key: rows}


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one API route, or the data one event page carries.

    Args:
        url: The fully built URL.
        params: Query values. ``gender`` is ``"men"`` or ``"women"`` on every route and becomes the route's own.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The JSON object stamped with the request; a bare array comes back under ``items``.

    Raises:
        NoDataError: no such event or player.
        ValueError: an unknown ``gender``, over :data:`MAX_PAGES` pages, or HTTP 400 or 422.
        AssetFetchError: any other failed request, inconsistent event counts, malformed or repeated
            event rows in a paginated list, or an event page without its data.
    """
    kwargs.setdefault("session", SESSION)
    if url.startswith(SITE):
        return PAGES.get(url, params, **kwargs)
    route = url.rsplit("/", 1)[-1]
    asked = {k: v for k, v in (params or {}).items() if v is not None}
    query = _route_query(url, asked)
    stamp = {**query, "gender": asked.get("gender", "men")} if route in _GENDER else query
    if route in _WHOLE and "pageNumber" not in asked:
        return _every_page(url, query, *_WHOLE[route], stamp=stamp, **kwargs)
    body = FEED.get(url, query, stamp=stamp, **kwargs)
    if route == "getPlayerById" and not body.get("playerId"):
        raise NoDataError(f"the World Amateur Golf Ranking has no player {query.get('profileId')}")
    return body
