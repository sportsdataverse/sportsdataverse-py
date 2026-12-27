"""HTTP getter for the Ultimate Frisbee Association's stats API (``backend.ufastats.com``), documented at docs.ufastats.com.

No key. The league publishes the API for the public and states no licence for the data, so these functions are for
calls a user makes, one question at a time, not for copying the whole history.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://www.backend.ufastats.com/api/v1"
FEED = LeagueFeed()


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON with ``_request`` (the query values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404.
        ValueError: HTTP 400 / 422: a parameter the API refuses.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
