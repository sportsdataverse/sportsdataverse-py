"""Getter for the Women's Pro Baseball League's stats feed, ``stats.womensprobaseballleague.com`` (the data behind
the league's schedule, standings, player and box score pages).

A list the feed has nothing for (an unknown season or team, a leaderboard nobody qualifies for) is HTTP 200 with
``"count": 0``, which becomes :class:`~sportsdataverse.errors.NoDataError` here. The games list is cut at 50 rows
without a word unless a ``limit`` is sent, so this getter always sends one and reads on until the list ends.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, later_page
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

FEED = LeagueFeed(
    routes=(
        r"/v1/seasons/(?P<season_id>[^/]+)/(?:standings|leaders)",
        r"/v1/games/(?P<game_id>[^/]+)/boxscore",
        r"/v1/teams/(?P<team_id>[^/]+)/(?:players|stats)",
        r"/v1/players/(?P<player_id>[^/]+)(?:/stats)?",
    ),
    min_interval=1.0,
)
#: Games asked for at a time, and the most pages one call reads.
PAGE_SIZE, MAX_PAGES = 200, 20
# The list each route answers with; a route that is not here answers with one object, or HTTP 404.
_LISTS = ("seasons", "games", "teams", "players", "standings", "leaders")


def _route_query(url: str, params: dict[str, Any]) -> dict[str, Any]:
    """The feed's own query for a wrapper's arguments."""
    query = {k: v for k, v in params.items() if v is not None}
    if url.endswith("/games"):
        query["limit"] = PAGE_SIZE
    return query


def _all_games(url: str, query: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    """The games list to its end."""
    body: dict[str, Any] = FEED.get(url, query, **kwargs)
    first = body.get("games")
    if not isinstance(first, list):
        raise AssetFetchError(f"{url} answered page 1 without its list")
    if len(first) < PAGE_SIZE:
        return body
    games = first.copy()
    start = int(query.get("offset") or 0)
    page = 1
    while len(games) == page * PAGE_SIZE:
        page += 1
        if page > MAX_PAGES:
            raise ValueError(f"{url} has more than {len(games)} games for these arguments: name a season_id")
        with later_page(url, page):
            more = FEED.get(url, {**query, "offset": start + len(games)}, **kwargs).get("games")
        if not isinstance(more, list):
            raise AssetFetchError(f"{url} answered page {page} without its list")
        if more == games[-PAGE_SIZE:]:
            raise AssetFetchError(f"{url} repeated page {page - 1} at offset {start + len(games)}")
        games.extend(more)
    return {**body, "games": games, "count": len(games)}


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """Read one route of the feed.

    Args:
        url: The fully built route URL.
        params: Query values; ``None`` is dropped.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The JSON object stamped with the request.

    Raises:
        NoDataError: the feed has no such season, team, player or game, or nobody on that leaderboard.
        ValueError: an argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of.
        AssetFetchError: any other failed request.
    """
    query = _route_query(url, params or {})
    body = _all_games(url, query, **kwargs) if url.endswith("/games") else FEED.get(url, query, **kwargs)
    kind = url.rstrip("/").rsplit("/", 1)[-1]
    if kind in _LISTS and kind in body and not body[kind]:
        request = {k: v for k, v in body["_request"].items() if k != "limit"}
        asked = ", ".join(f"{k}={v}" for k, v in request.items()) or "this request"
        raise NoDataError(f"the Women's Pro Baseball League feed has no {kind} for {asked}")
    return body
