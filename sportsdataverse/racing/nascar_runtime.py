"""HTTP getter for the NASCAR data feeds (``cf.nascar.com``): the JSON files nascar.com's own pages read.

No key. The files are static and CDN-served: a finished race's lap times, pit stops and loop data stay up, and the
``live`` files hold the last state the timing system wrote. A file that does not exist (a race not run yet, a season
the feed does not carry) is a 404. NASCAR publishes no terms for the feed and its site terms bar bulk collection, so
sdv-py calls it only when you run a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://cf.nascar.com"
FEED = LeagueFeed(
    routes=[
        r"/cacher/live/series_(?P<series_id>\d+)/(?P<race_id>\d+)/.*",
        r"/cacher/(?P<season>\d+)/(?P<series_id>\d+)/final/.*",
        r"(?:/cacher|/loopstats/prod)/(?P<season>\d+)/(?P<series_id>\d+)/(?P<race_id>\d+)(?:/.*|\.json)",
        r"/cacher/(?P<season>\d+)/(?:(?P<series_id>\d+)/)?.*",
    ]
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one feed file.

    Returns:
        The file's object with ``_request`` (season, series, race) added; a file that is a JSON array comes back
        under ``items``. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: no such file (HTTP 404): the race has not run, or the season is not in the feed.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, or a body that is not JSON.
    """
    return FEED.get(url, params, **kwargs)
