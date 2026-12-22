"""HTTP getter for the MotoGP results API (``api.motogp.pulselive.com``), the one behind motogp.com's results pages.

No key. Seasons, events, classes and sessions are addressed by UUID, and an event's or a class's UUID changes with the
season, so walk down from ``motogp_seasons``. The API is undocumented: sdv-py calls it only when you run a function,
one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://api.motogp.pulselive.com/motogp"
FEED = LeagueFeed(
    routes=[
        r"/motogp/v1/results/session/(?P<session_id>[^/]+)/classification",
        r"/motogp/v1/results/event/(?P<event_id>[^/]+)/category/(?P<category_id>[^/]+)/grid",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON with ``_request`` (the path arguments and query values) added; a route that answers a JSON
        array comes back under ``items``. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such season, event or session.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
