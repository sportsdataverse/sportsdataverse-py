"""HTTP getter for the AFL's own API (``aflapi.afl.com.au``): AFL, AFLW and the state leagues it runs.

No key. Seasons are addressed by a ``comp_season_id`` from ``afl_seasons``. The API is undocumented: sdv-py calls it
only when you run a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://aflapi.afl.com.au/afl/v2"
FEED = LeagueFeed(
    routes=[
        r"/afl/v2/competitions/(?P<competition_id>[^/]+)/compseasons",
        r"/afl/v2/compseasons/(?P<comp_season_id>[^/]+)/[a-z]+",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON object with ``_request`` (the path arguments and query values) added, its row lists holding
        every page unless ``page`` was passed. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such season or team, or a ladder before the season starts.
        ValueError: HTTP 400 / 422, or more pages than one call may fetch.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.pages(url, params, "meta.pagination.numPages", **kwargs)
