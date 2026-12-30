"""Hand-written MLB Stats API wrappers the URL-builder codegen can't express.

Live alongside the generated :mod:`sportsdataverse.mlb.mlb_api`. These use
conditional `_csv` query inclusion, multi-param shaping, or the /api/v1.1/ host
override. ``tests/codegen/test_native_families_cut_over.py`` checks this module imports.
"""

from __future__ import annotations

import sys as _sys
from collections.abc import Mapping as _Mapping

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _csv, _json_body, _transport_errors
from sportsdataverse.dl_utils import _DownloadOptionsWithHeaders, _DownloadOptionsWithParams, download
from sportsdataverse.errors import AssetFetchError as _AssetFetchError
from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_officials

if _sys.version_info >= (3, 11):
    from typing import Unpack as _Unpack

_BASE = "https://statsapi.mlb.com"

__all__ = [
    "mlb_attendance",
    "mlb_divisions",
    "mlb_draft_prospects",
    "mlb_game_officials",
    "mlb_pbp_diff",
    "mlb_pbp_live",
    "mlb_person_stats",
    "mlb_schedule",
    "mlb_seasons",
    "mlb_standings",
    "mlb_stats",
    "mlb_stats_leaders",
    "mlb_stats_streaks",
    "mlb_team_leaders",
    "mlb_team_stats",
    "mlb_teams",
]


def _get_resource(
    path: str, params: _Mapping[str, object] | None = None, **kwargs: _Unpack[_DownloadOptionsWithHeaders]
) -> dict | list:
    """Fetch a Stats API resource, including array-valued live patches.

    Strips ``None`` values from ``params`` before sending so caller wrappers can
    pass every optional param uniformly without producing ``?foo=&bar=`` urls.

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: any other non-2xx or a connection failure after retries, or
            a 2xx whose body is empty (not 204/205) or not JSON.
    """
    # False and zero are meaningful wire values. Never mutate a caller's
    # parameter dictionary when dropping the absent fields.
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    url = f"{_BASE}{path}"
    with _transport_errors(url):
        resp = download(url=url, params=clean, **kwargs)
    data: object = _json_body(resp, url)
    if not isinstance(data, (dict, list)):
        raise _AssetFetchError("Expected an MLB Stats API object or array")
    return data


def _get(
    path: str, params: _Mapping[str, object] | None = None, **kwargs: _Unpack[_DownloadOptionsWithHeaders]
) -> dict:
    """Schedule, live feed, team, player and league resources use object envelopes."""
    data = _get_resource(path, params=params, **kwargs)
    if not isinstance(data, dict):
        raise _AssetFetchError("Expected an MLB Stats API object")
    return data


def mlb_schedule(
    date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    team_id: int | None = None,
    opponent_id: int | None = None,
    season: int | str | None = None,
    sport_id: int | str | None = 1,
    game_type: str | None = None,
    league_id: int | str | None = None,
    hydrate: str | None = None,
    fields: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/schedule — schedule of games for a date, range, team, or season.

    Response: ``dates[].games[]``. ``sport_id`` is the level, or several separated by commas: 1 is MLB, 11 Triple-A,
    12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. ``game_type="F,D,L,W,C"`` gives a level's own postseason.
    :func:`mlb_game_pks` gives a day's games as a table.

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright``, the ``totalItems`` / ``totalGames`` /
            ``totalGamesInProgress`` counts and ``dates`` -- one dict per date, each with its own
            counts and a ``games`` list.

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/schedule",
        params={
            "date": date,
            "startDate": start_date,
            "endDate": end_date,
            "teamId": team_id,
            "opponentId": opponent_id,
            "season": season,
            "sportId": sport_id,
            "gameType": game_type,
            "leagueId": _csv(league_id),
            "hydrate": hydrate,
            "fields": fields,
        },
        **kwargs,
    )


def mlb_pbp_live(
    game_pk: int,
    language: str | None = None,
    timecode: str | None = None,
    hydrate: str | None = None,
    fields: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1.1/game/{gamePk}/feed/live — live firehose (v1.1).

    Top-level keys: ``copyright, gamePk, link, metaData, gameData, liveData``.
    Includes Statcast metrics where available. The historical name
    ``mlb_pbp`` is preserved as an alias in the generated module.

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright``, ``gamePk``, ``link``, ``metaData``, ``gameData``
            (teams, players, venue, status) and ``liveData`` (plays, linescore, boxscore).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        f"/api/v1.1/game/{game_pk}/feed/live",
        params={
            "language": language,
            "timecode": timecode,
            "hydrate": hydrate,
            "fields": fields,
        },
        **kwargs,
    )


def mlb_game_officials(
    game_pk: int,
    *,
    return_parsed: bool = True,
    return_as_pandas: bool = False,
    **kwargs: _Unpack[_DownloadOptionsWithParams],
) -> pl.DataFrame | pd.DataFrame | dict:
    """GET /api/v1/game/{gamePk}/boxscore — the umpires who worked one game.

    One row per umpire, with the position worked. StatsAPI answers its own per-umpire game list
    (``mlb_umpire_games``) with HTTP 401, so a game's crew is read from its boxscore.
    See :func:`sportsdataverse.mlb.mlb_api_parsers.parse_mlb_api_officials` for the coverage before 2000.

    Args:
        game_pk: MLB game id.
        return_parsed: Return the tidy frame (default). ``False`` returns the whole raw boxscore.
        return_as_pandas: With ``return_parsed``, return pandas instead of polars.
        **kwargs: Passed to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        One row per umpire: ``game_pk``, ``official_id``, ``official_name``, ``official_position``;
        zero rows with those columns when the boxscore lists none (e.g. before the crew is posted).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_game_officials
            crew = mlb_game_officials(745282)

        Pipeline next step (the plate umpire)::

            crew.filter(pl.col("official_position") == "Home Plate")

        See Also:
            * `baseballr`_ -- ``load_umpire_ids()``, the R table of umpire assignments

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    raw = _get(f"/api/v1/game/{game_pk}/boxscore", **kwargs)
    if not return_parsed:
        return raw
    return parse_mlb_api_officials(raw, game_pk=game_pk, return_as_pandas=return_as_pandas)


def mlb_pbp_diff(
    game_pk: int,
    start_timecode: str,
    end_timecode: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict | list:
    """GET /api/v1.1/game/{gamePk}/feed/live/diffPatch — JSON-patch diff of the live feed.

    Replays of in-game state for low-bandwidth clients.

    Returns:
        dict | list: A full feed object when a patch is unavailable, or a list of
            changes. Identical timecodes can return an empty list.

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get_resource(
        f"/api/v1.1/game/{game_pk}/feed/live/diffPatch",
        params={
            "startTimecode": start_timecode,
            "endTimecode": end_timecode,
        },
        **kwargs,
    )


def mlb_teams(
    season: int | str | None = None,
    sport_id: int = 1,
    league_ids: int | list[int] | str | None = None,
    active_status: str | None = None,
    all_star_statuses: str | None = None,
    hydrate: str | None = None,
    fields: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/teams — list teams. ``sport_id=1`` = MLB.

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright`` and ``teams`` (one dict per team).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/teams",
        params={
            "season": season,
            "sportId": sport_id,
            "leagueIds": _csv(league_ids),
            "activeStatus": active_status,
            "allStarStatuses": all_star_statuses,
            "hydrate": hydrate,
            "fields": fields,
        },
        **kwargs,
    )


def mlb_team_stats(
    team_id: int,
    season: int | str,
    stats: str = "season",
    group: str = "hitting",
    sport_ids: int | list[int] | None = None,
    game_type: str | None = None,
    fields: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/teams/{teamId}/stats — team-level stats.

    ``stats``: ``season``, ``career``, ``yearByYear``, ``byMonth``, ``byDayOfWeek``, …
    ``group``: ``hitting``, ``pitching``, ``fielding``.

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        f"/api/v1/teams/{team_id}/stats",
        params={
            "season": season,
            "stats": stats,
            "group": group,
            "sportIds": _csv(sport_ids),
            "gameType": game_type,
            "fields": fields,
        },
        **kwargs,
    )


def mlb_team_leaders(
    team_id: int,
    leader_categories: str,
    season: int | str | None = None,
    leader_game_types: str | None = None,
    limit: int = 10,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/teams/{teamId}/leaders — team leaders.

    ``leader_categories`` e.g. ``homeRuns``, ``battingAverage``, ``wins``,
    ``earnedRunAverage`` (comma-separated for multi).

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        f"/api/v1/teams/{team_id}/leaders",
        params={
            "leaderCategories": leader_categories,
            "season": season,
            "leaderGameTypes": leader_game_types,
            "limit": limit,
        },
        **kwargs,
    )


def mlb_person_stats(
    person_id: int,
    stats: str,
    group: str = "hitting",
    season: int | str | None = None,
    season_type: str | None = None,
    sport_ids: int | list[int] | None = None,
    game_type: str | None = None,
    fields: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/people/{personId}/stats — player aggregate stats.

    ``stats``: ``season``, ``career``, ``yearByYear``, ``vsTeam``, ``vsPlayer``,
    ``byMonth``, ``byDayOfWeek``, ``homeAndAway``, ``gameLog``, ``lastXGames``, …

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright`` and ``stats`` -- one dict per requested stat
            type with ``type``, ``group`` and ``splits``.

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        f"/api/v1/people/{person_id}/stats",
        params={
            "stats": stats,
            "group": group,
            "season": season,
            "seasonType": season_type,
            "sportIds": _csv(sport_ids),
            "gameType": game_type,
            "fields": fields,
        },
        **kwargs,
    )


def mlb_standings(
    league_id: int | str | list[int] = "103,104",
    season: int | str | None = None,
    date: str | None = None,
    standings_types: str | None = None,
    hydrate: str | None = None,
    fields: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/standings — league standings.

    ``league_id``: ``103`` AL, ``104`` NL (comma-separated for both, the default).
    ``standings_types`` e.g. ``regularSeason``, ``wildCard``, ``divisionLeaders``.

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright`` and ``records`` -- one dict per division standings
            table (``standingsType``, ``league``, ``division``, ``lastUpdated`` and ``teamRecords``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/standings",
        params={
            "leagueId": _csv(league_id),
            "season": season,
            "date": date,
            "standingsTypes": standings_types,
            "hydrate": hydrate,
            "fields": fields,
        },
        **kwargs,
    )


def mlb_stats(
    stats: str,
    group: str,
    season: int | str | None = None,
    sport_id: int = 1,
    league_id: int | str | None = None,
    team_id: int | None = None,
    player_pool: str | None = None,
    game_type: str | None = None,
    limit: int = 50,
    offset: int = 0,
    fields: str | None = None,
    position: str | None = None,
    sort_stat: str | None = None,
    order: str | None = None,
    sit_codes: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/stats — generic stats query.

    ``stats`` selects the slice (``season``, ``career``, ``yearByYear``, …) and
    ``group`` selects the stat group (``hitting``, ``pitching``, ``fielding``).
    Filters: ``season``, ``team_id``, ``league_id``, ``game_type``, ``player_pool``, ``position`` (``SS``).
    ``sport_id`` is the level: 1 is MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie.

    ``sort_stat`` orders the players by a stat (``homeRuns``), highest first, or lowest with ``order="asc"``. MLB
    ignores ``sit_codes`` (``vl`` is against left-handers) unless ``stats`` is ``statSplits``, and ``start_date`` and
    ``end_date`` (``YYYY-MM-DD``) unless it is ``byDateRange``. Only qualified players come back unless ``player_pool``
    is ``ALL`` or the answer is sorted.

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/stats",
        params={
            "stats": stats,
            "group": group,
            "season": season,
            "sportId": sport_id,
            "leagueId": _csv(league_id),
            "teamId": team_id,
            "playerPool": player_pool,
            "gameType": game_type,
            "limit": limit,
            "offset": offset,
            "fields": fields,
            "position": position,
            "sortStat": sort_stat,
            "order": order,
            "sitCodes": sit_codes,
            "startDate": start_date,
            "endDate": end_date,
        },
        **kwargs,
    )


def mlb_stats_leaders(
    leader_categories: str,
    season: int | str | None = None,
    leader_game_types: str | None = None,
    stat_group: str | None = None,
    league_id: int | str | None = None,
    sport_id: int = 1,
    limit: int = 10,
    player_pool: str | None = None,
    position: str | None = None,
    stat_type: str | None = None,
    sit_codes: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/stats/leaders — top-N leaders for a stat category.

    ``sport_id`` is the level: 1 is MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. ``player_pool``
    is ``qualified``, ``all`` or ``rookies``, and ``position`` keeps one position (``SS``). MLB ignores ``sit_codes``
    (``vl`` is against left-handers) unless ``stat_type`` is ``statSplits``, and ``start_date`` and ``end_date``
    (``YYYY-MM-DD``) unless it is ``byDateRange``.

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/stats/leaders",
        params={
            "leaderCategories": leader_categories,
            "season": season,
            "leaderGameTypes": leader_game_types,
            "statGroup": stat_group,
            "leagueId": _csv(league_id),
            "sportId": sport_id,
            "limit": limit,
            "playerPool": player_pool,
            "position": position,
            "statType": stat_type,
            "sitCodes": sit_codes,
            "startDate": start_date,
            "endDate": end_date,
        },
        **kwargs,
    )


def mlb_stats_streaks(
    streak_type: str,
    streak_threshold: int = 1,
    season: int | str | None = None,
    stat_group: str | None = None,
    active_streak: bool | None = None,
    sport_id: int = 1,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/stats/streaks — active or historical streaks.

    ``streak_type`` e.g. ``hittingStreakOverall``, ``onBaseOverall``.

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/stats/streaks",
        params={
            "streakType": streak_type,
            "streakThreshold": streak_threshold,
            "season": season,
            "statGroup": stat_group,
            "activeStreak": str(active_streak).lower() if active_streak is not None else None,
            "sportId": sport_id,
        },
        **kwargs,
    )


def mlb_divisions(
    sport_id: int = 1,
    league_id: int | str | None = None,
    division_id: int | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/divisions — list divisions.

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright`` and ``divisions`` (one dict per division).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/divisions",
        params={
            "sportId": sport_id,
            "leagueId": _csv(league_id),
            "divisionId": division_id,
        },
        **kwargs,
    )


def mlb_seasons(
    sport_id: int = 1,
    season: int | str | None = None,
    all_seasons: bool = False,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/seasons — list of seasons for a sport.

    Returns:
        dict: The StatsAPI JSON body, unparsed: ``copyright`` and ``seasons`` (one dict per season with its key dates).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/seasons",
        params={
            "sportId": sport_id,
            "season": season,
            "all": str(all_seasons).lower() if all_seasons else None,
        },
        **kwargs,
    )


def mlb_draft_prospects(
    year: int | str,
    scouting_report: bool | None = None,
    limit: int = 100,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/draft/prospects/{year} — draft prospect list for a year.

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        f"/api/v1/draft/prospects/{year}",
        params={
            "scoutingReport": str(scouting_report).lower() if scouting_report is not None else None,
            "limit": limit,
        },
        **kwargs,
    )


def mlb_attendance(
    team_id: int | None = None,
    league_id: int | str | None = None,
    season: int | str | None = None,
    league_list_id: str | None = None,
    game_type: str | None = None,
    **kwargs: _Unpack[_DownloadOptionsWithHeaders],
) -> dict:
    """GET /api/v1/attendance — game attendance figures.

    Returns:
        dict: The StatsAPI JSON body for this endpoint, unparsed (no committed capture
            pins its keys yet; inspect ``.keys()``).

    Raises:
        NoDataError: statsapi answered 404.
        ValueError: statsapi answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or a 2xx
            whose body is empty or not JSON.
    """
    return _get(
        "/api/v1/attendance",
        params={
            "teamId": team_id,
            "leagueId": _csv(league_id),
            "season": season,
            "leagueListId": league_list_id,
            "gameType": game_type,
        },
        **kwargs,
    )
