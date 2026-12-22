"""HTTP getter for nrl.com's own page data: draw, ladder, match centre, season leaders and players.

No key. The routes are undocumented: sdv-py calls them only when you run a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://www.nrl.com"
FEED = LeagueFeed(
    routes=[
        r"/draw/(?P<match_path>[^/]+/\d+/[^/]+/[^/]+)/data",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON object with ``_request`` (the path arguments and query values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such competition, round or match.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
