"""HTTP getter for Fleaflicker's documented API (``fleaflicker.com/api``): fantasy leagues of four sports.

No key. Fleaflicker publishes the API for the public and its robots.txt asks for a second between requests, which the
getter keeps. The functions are for reading a league a user names, not for collecting leagues.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://www.fleaflicker.com/api"
FEED = LeagueFeed(min_interval=1.0)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON with ``_request`` (the query values) added. A number that is 0 and a flag that is false are
        left out of it. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
