"""Page getter for Unrivaled's own site, www.unrivaled.basketball.

The league publishes no JSON route: the numbers ride in its web pages. sdv-py reads a page only when you call
a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._site_pages import SitePages, articles, flight, tables
from sportsdataverse.basketball.basketball_runtime import SESSION

__all__: list = []

HOST = "https://www.unrivaled.basketball"
FEED = SitePages(
    {
        r"/schedule": articles,
        r"/stats/player": flight("playerStats"),
        r"/stats/team": flight("rows", "statColumns"),
        r"/players": flight("players"),
        r"/standings": tables,
        r"/game/(?P<game_id>[^/]+)(?:/box-score|/play-by-play)?": tables,
        r"/player/(?P<player>[^/]+)": tables,
    }
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one page of the site and read its data.

    Args:
        url: The fully built page URL.
        params: Query values.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`; ``session`` defaults to the shared
            basketball session, which reads ``SDV_PY_PROXY``.

    Returns:
        The page's data as a JSON object, stamped with the request.

    Raises:
        NoDataError: HTTP 404, an unknown game or player.
        ValueError: HTTP 400 or 422.
        AssetFetchError: any other failed request, or a page without its data.
    """
    kwargs.setdefault("session", SESSION)
    return FEED.get(url, params, **kwargs)
