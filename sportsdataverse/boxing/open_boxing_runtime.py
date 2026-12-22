"""HTTP getter for the Open Boxing files (``openboxing.org/api``): world title bouts, reigns and champions.

Published by Open Boxing (https://openboxing.org) under the MIT license. Every route is one static file holding the
whole table, so filter the frame rather than calling again.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://openboxing.org/api"
FEED = LeagueFeed()


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON with ``_request`` (the path arguments and query values) added; a route that answers a JSON
        array comes back under ``items``. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such file.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
