"""HTTP getter for World Rugby's results API (``api.wr-rims-prod.pulselive.com``), the one behind world.rugby.

No key. Matches and events are addressed by UUID. The API is undocumented: sdv-py calls it only when you run a function,
one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://api.wr-rims-prod.pulselive.com/rugby/v3"
FEED = LeagueFeed(
    routes=[
        r"/rugby/v3/rankings/(?P<sport>[^/]+)",
        r"/rugby/v3/match/(?P<match_id>[^/]+)(?:/[a-z]+)?",
        r"/rugby/v3/event/(?P<event_id>[^/]+)/squad/(?P<team_id>[^/]+)",
        r"/rugby/v3/event/(?P<event_id>[^/]+)(?:/[a-z]+)?",
        r"/rugby/v3/player/(?P<player_id>[^/]+)",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON object with ``_request`` (the path arguments and query values) added, its row lists holding
        every page unless ``page`` was passed. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such match, event, team or player.
        ValueError: HTTP 400 / 422, or more pages than one call may fetch.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.pages(url, params, "pageInfo.numPages", **kwargs)
