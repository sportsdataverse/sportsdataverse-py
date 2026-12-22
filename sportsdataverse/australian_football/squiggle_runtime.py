"""HTTP getter for the Squiggle API (``api.squiggle.com.au``): AFL games, and what forecasting models say about them.

No key. Squiggle asks callers to name themselves, so pass your own ``headers={"User-Agent": "your app, your contact"}``
when you call often, and to fetch a season or a round once and keep it.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://api.squiggle.com.au"
FEED = LeagueFeed(headers={"User-Agent": "sportsdataverse-py (https://github.com/sportsdataverse/sportsdataverse-py)"})


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one query (``q`` names it; the other values narrow it).

    Squiggle separates its query values with ``;`` and reads an encoded ``%3B`` as text, so the query is written into
    the URL here.

    Returns:
        The answer with ``_request`` (the query values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    query = {k: _rt._wire_text(v) for k, v in (params or {}).items() if v is not None}
    text = ";".join(f"{k}={_rt._path_seg(v)}" for k, v in query.items())
    return FEED.get(f"{url}?{text}" if text else url, stamp=query, **kwargs)
