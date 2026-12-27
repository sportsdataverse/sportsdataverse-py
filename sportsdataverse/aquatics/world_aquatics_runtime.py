"""HTTP getter for the API behind World Aquatics' site, api.worldaquatics.com.

sdv-py calls it only when you call a function, one request at a time, and publishes no data from it. Birth dates are
taken out of every answer, the raw one too: many of the athletes are minors.
"""

from __future__ import annotations

import re
from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://api.worldaquatics.com/fina"
FEED = LeagueFeed(
    routes=(
        r"/fina/competitions/(?P<competition_id>\d+)/(?:events|schedule|medals)",
        r"/fina/events/(?P<event_id>[\w-]+)",
        r"/fina/athletes/(?P<athlete_id>\d+)/(?:results|medals)",
    )
)
_PRIVATE = frozenset({"dateOfBirth", "yearOfBirth", "DOB"})
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


def _public(value: Any) -> Any:
    """``value`` without birth dates, at every depth."""
    if isinstance(value, list):
        return [_public(v) for v in value]
    if isinstance(value, dict):
        return {k: _public(v) for k, v in value.items() if k not in _PRIVATE}
    return value


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route, with every page of a list unless the caller names one.

    Args:
        url: The fully built route URL.
        params: Query values. A bare day is sent as its midnight in UTC.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The route's JSON with ``_request`` (the path arguments and query values) added; a route that answers a JSON
        array comes back under ``items``.

    Raises:
        NoDataError: HTTP 404 for an id World Aquatics has not.
        ValueError: HTTP 400 or 422, or a list of more than 50 pages.
        AssetFetchError: any other failed request. A ranking's 404 is one: World Aquatics sends it, without a word, when
            its ranking service does not answer, and the same request works some minutes later.
    """
    query = {
        k: f"{v}T00:00:00+00:00" if isinstance(v, str) and _DAY.fullmatch(v) else v for k, v in (params or {}).items()
    }
    # the response cache would keep the birth dates
    kwargs["cache_ttl"] = 0
    try:
        body = FEED.pages(url, query, "pageInfo.numPages", limit=50, **kwargs)
    except NoDataError as exc:
        if "/rankings/" not in url:
            raise
        raise AssetFetchError(f"{url} did not answer (an empty HTTP 404). Try again in a few minutes") from exc
    return _public(body)
