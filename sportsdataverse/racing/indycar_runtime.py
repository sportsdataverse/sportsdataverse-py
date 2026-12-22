"""HTTP getter for the IndyCar results API (``www.indycar.com/api/results``): the routes behind the site's Results and
Standings pages.

No key. An unknown session or year answers an empty body or an empty list, not a 404. IndyCar publishes no terms for
the API, so sdv-py calls it only when you run a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://www.indycar.com/api/results"
FEED = LeagueFeed()


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON with ``_request`` (the path arguments and query values) added; a route that answers a JSON
        array comes back under ``items``. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such route.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
