"""HTTP getter for the UFC's live statistics files, the ones behind ufc.com's event pages.

No key. An event's file holds its card, results, scorecards and bonuses, and a bout's file its strikes, takedowns and
control time by round. The files are undocumented: sdv-py calls them only when you run a function, one request at a
time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://d29dxerjsp82wz.cloudfront.net/api/v3"
FEED = LeagueFeed(
    routes=[
        r"/api/v3/event/live/(?P<event_id>[^/]+)\.json",
        r"/api/v3/fight/live/(?P<fight_id>[^/]+)\.json",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON object with ``_request`` (the path arguments and query values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such event or fight.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
