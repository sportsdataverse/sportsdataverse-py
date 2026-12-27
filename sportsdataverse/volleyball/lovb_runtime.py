"""Page getter for League One Volleyball's site, www.lovb.com.

The site has no public data route, so the data its pages carry is read. sdv-py reads a page only when you call a
function, one request at a time, and publishes no data from it.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._site_pages import SitePages, flight, flights

__all__: list = []

HOST = "https://www.lovb.com"
_SEASON = r"/(?P<season>\d{4})"
_TEAMS = flight("stats", "teamNamesBySlug")
_PLAYERS = flight("stats", "athleteDisplayBySlug")
_TOTALS = flight("rows", "season")


def _statistics(html: str) -> dict[str, Any] | None:
    """The three tables of the statistics page: clubs, players, and players' counts."""
    parts = {"teams": _TEAMS(html), "players": _PLAYERS(html), "totals": _TOTALS(html)}
    return parts if all(parts.values()) else None


FEED = SitePages(
    {
        rf"{_SEASON}/schedule": flight("games", "allSeasons"),
        rf"{_SEASON}/standings": flights("standings", "teamNamesBySlug"),
        rf"{_SEASON}/league-statistics": _statistics,
        rf"{_SEASON}/schedule/(?P<match>[\w-]+)": flight("boxScore", "teamComparison", "gameStats", "gameId"),
        r"/teams/(?P<team>[\w-]+)/roster": flight("players", "coaches"),
    }
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one page of the site and read its data.

    Args:
        url: The fully built page URL.
        params: Query values; the pages take none.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The page's data as a JSON object, stamped with the request.

    Raises:
        NoDataError: HTTP 404, a season, match or club the site has no page for.
        ValueError: HTTP 400 or 422.
        AssetFetchError: any other failed request, or a page without its data.
    """
    return FEED.get(url, params, **kwargs)
