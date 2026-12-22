"""HTTP getter for the Boxerbook API (``boxerbook.com/v1``): schedules, results, boxers and rankings.

Data from Boxerbook (https://boxerbook.com). Show that credit with a link wherever you publish the data. Without a key
an address gets 60 requests a minute and 50 a day; past that the API answers 429, which raises
:class:`~sportsdataverse.errors.AssetFetchError`.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://boxerbook.com/v1"
FEED = LeagueFeed(
    routes=[
        r"/v1/rankings/(?P<division>[^/]+)",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route.

    Returns:
        The route's JSON object with ``_request`` (the path arguments and query values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404: no such division.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
