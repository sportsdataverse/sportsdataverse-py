"""HTTP getter for MyFantasyLeague's developer API (``api.myfantasyleague.com``): public fantasy football leagues.

No key for a public league. MyFantasyLeague lets anyone use the data "in almost any way", but not to harvest league or
user data, and asks for a second between requests, for caching, and for no second try after an HTTP 429: the getter
waits the second and raises at once on a 429. No login is ever sent, so a private league is an ``AssetFetchError``.
"""

from __future__ import annotations

import re
from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, at
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://api.myfantasyleague.com"
FEED = LeagueFeed(
    routes=(r"/(?P<season>\d{4})/export",),
    min_interval=1.0,
    retry=frozenset({500, 502, 503, 504}),
)
_NOTHING = re.compile(r"invalid league|not been set ?up|no .*(?:found|available)|not found", re.IGNORECASE)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one export request (``TYPE`` names it).

    Returns:
        The JSON object with ``_request`` (the season and the query values) added. Every value in it is text, and a
        list of one is the object itself. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404, or an error that says the league or what was asked for does not exist.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other error the API reports (they come with HTTP 200), a private league among them; any
            other non-2xx, a dead connection, or a body that is not JSON.
    """
    body = FEED.get(url, params, **kwargs)
    error = at(body, "error.$t") or body.get("error")
    if error:
        kind = NoDataError if _NOTHING.search(str(error)) else AssetFetchError
        raise kind(f"{url} ({(params or {}).get('TYPE')}) answered: {error}")
    return body
