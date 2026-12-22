"""HTTP getter for Champion Data's match centre (``mc.championdata.com``): netball, and rugby league from the same feed.

No key. A competition id covers one league and season. The files are undocumented: sdv-py calls them only when you run a
function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://mc.championdata.com/data"
FEED = LeagueFeed(
    routes=[
        r"/data/(?P<competition_id>\d+)/fixture\.json",
        r"/data/(?P<competition_id>\d+)/(?P<match_id>\d+)\.json",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON object with ``_request`` (the path arguments and query values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such competition or match.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
