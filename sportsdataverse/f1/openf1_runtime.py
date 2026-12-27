"""HTTP getter for OpenF1 (``openf1.org``): Formula 1 timing, telemetry and strategy data since 2023.

Sessions that are over are free and need no key; a session under way needs a paid plan, which these functions do not
take. OpenF1 is published under CC BY-NC-SA 4.0: name OpenF1, make no commercial use, share adaptations alike.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://api.openf1.org/v1"
FEED = LeagueFeed()


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route. Every query value filters the rows; ``date>`` and ``date<`` mean from and up to that time.

    Returns:
        ``{"items": [...], "_request": {...}}``: the rows, and the query values. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404, which is how OpenF1 answers when no row passes the filters.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
