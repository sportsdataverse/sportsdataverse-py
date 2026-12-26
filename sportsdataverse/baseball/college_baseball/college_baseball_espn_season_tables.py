"""baseballr's season, team and ranking tables from ESPN (``baseballr::espn_college_baseball_*``).

The college twins of :mod:`sportsdataverse.mlb.mlb_espn_season_tables`: the same parsers
(:mod:`sportsdataverse.baseball._espn_baseball_season_tables`) over ESPN's ``college-baseball``
routes. The generated endpoint wrappers in
:mod:`sportsdataverse.baseball.college_baseball.college_baseball_espn_ext` are unchanged.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.baseball import _espn_baseball_season_tables as _tables
from sportsdataverse.baseball._espn_baseball_parsed import _core_items, _core_json, _site_teams_json, _to_pandas

__all__ = [
    "espn_college_baseball_season_ranking",
    "espn_college_baseball_season_rankings",
    "espn_college_baseball_team_record_detail",
    "espn_college_baseball_team_season_profile",
    "espn_college_baseball_team_season_roster",
    "espn_college_baseball_team_season_statistics",
    "espn_college_baseball_teams",
    "espn_college_baseball_week_ranking",
    "espn_college_baseball_week_rankings",
]


def _season(season: int | None) -> int:
    """The season asked for, or the most recent one (college baseball starts in February)."""
    if season is not None:
        return season
    today = date.today()
    return today.year if today.month >= 2 else today.year - 1


def espn_college_baseball_season_ranking(
    ranking_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the weekly editions of one college baseball ranking.

    The baseballr table of the same name (``baseballr::espn_college_baseball_season_ranking``), over
    ESPN's Core v2 route.

    Args:
        ranking_id: ESPN ranking id, from :func:`espn_college_baseball_season_rankings`.
        season: Season year, defaults to the most recent college baseball season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per edition, with the ``season_type`` and ``week`` that
        :func:`espn_college_baseball_week_ranking` takes. Every id is ``Int64``. Zero rows with the
        documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_season_ranking
            editions = espn_college_baseball_season_ranking(ranking_id=10543, season=2025)
            print(editions.shape)

        Pipeline next step (one line)::

            editions.select("season_type", "week")

    See Also:
        * :func:`espn_college_baseball_week_ranking` -- the teams of one edition.
        * :func:`espn_college_baseball_season_rankings` -- the ranking ids.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_season_ranking`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("college_baseball", "seasons", season, "rankings", ranking_id, **kwargs)
    return _to_pandas(_tables.season_ranking(payload, "college_baseball", season, ranking_id), return_as_pandas)


def espn_college_baseball_season_rankings(
    season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the college baseball rankings ESPN keeps for one season.

    The baseballr table of the same name (``baseballr::espn_college_baseball_season_rankings``),
    over ESPN's Core v2 route.

    Args:
        season: Season year, defaults to the most recent college baseball season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per ranking: its ``ranking_id`` and link. Every id is ``Int64``. Zero
        rows with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_season_rankings
            rankings = espn_college_baseball_season_rankings(season=2025)
            print(rankings.shape)

        Pipeline next step (one line)::

            rankings["ranking_id"].to_list()

    See Also:
        * :func:`espn_college_baseball_season_ranking` -- one ranking's weekly editions.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_season_rankings`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("college_baseball", "seasons", season, "rankings", **kwargs)
    return _to_pandas(_tables.season_rankings(payload, "college_baseball", season), return_as_pandas)


def espn_college_baseball_team_record_detail(
    team_id: int | str,
    season: int,
    record_id: int | str,
    season_type: int = 2,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull every statistic of one college baseball team's record for one season.

    The baseballr table of the same name (``baseballr::espn_college_baseball_team_record_detail``),
    over ESPN's Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_college_baseball_teams`.
        season: Season year.
        record_id: ESPN record id; 0 is the overall record.
        season_type: 2 for the regular season, 3 for the postseason.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per statistic (wins, losses, streak, runs for and against, games
        behind, ...), with the record's ``record_summary`` on each. Every id is ``Int64``. Zero rows
        with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_record_detail
            record = espn_college_baseball_team_record_detail(team_id=199, season=2025, record_id=0)
            print(record.shape)

        Pipeline next step (one line)::

            record.select("stat_name", "stat_display_value")

    See Also:
        * :func:`espn_college_baseball_team_season_statistics` -- the team's statistics.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_team_record_detail`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "college_baseball", "seasons", season, "types", season_type, "teams", team_id, "records", record_id, **kwargs
    )
    frame = _tables.team_record_detail(payload, "college_baseball", team_id, season, record_id, season_type)
    return _to_pandas(frame, return_as_pandas)


def espn_college_baseball_team_season_profile(
    team_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one college baseball team as ESPN describes it for one season.

    The baseballr table of the same name (``baseballr::espn_college_baseball_team_season_profile``),
    over ESPN's Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_college_baseball_teams`.
        season: Season year, defaults to the most recent college baseball season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row: names, colors, logos and one ``*_ref`` link per resource ESPN keeps
        for the team. Every id is ``Int64``. Zero rows with the documented columns when ESPN answers
        with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_season_profile
            profile = espn_college_baseball_team_season_profile(team_id=199, season=2025)
            print(profile.shape)

        Pipeline next step (one line)::

            profile.select("display_name", "color", "logo")

    See Also:
        * :func:`espn_college_baseball_team_season_statistics` -- the team's statistics.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_team_season_profile`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("college_baseball", "seasons", season, "teams", team_id, **kwargs)
    return _to_pandas(_tables.team_season_profile(payload, season), return_as_pandas)


def espn_college_baseball_team_season_roster(
    team_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the athletes ESPN keeps for one college baseball team in one season.

    The baseballr table of the same name (``baseballr::espn_college_baseball_team_season_roster``),
    over ESPN's Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_college_baseball_teams`.
        season: Season year, defaults to the most recent college baseball season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per athlete: ``athlete_id`` and link, every page of ESPN's list. ESPN
        gives no names here. Every id is ``Int64``. Zero rows with the documented columns when ESPN
        answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_season_roster
            roster = espn_college_baseball_team_season_roster(team_id=199, season=2025)
            print(roster.shape)

        Pipeline next step (one line)::

            roster["athlete_id"].to_list()

    See Also:
        * :func:`espn_college_baseball_teams` -- team ids and names.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_team_season_roster`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    items = _core_items("college_baseball", "seasons", season, "teams", team_id, "athletes", **kwargs)
    return _to_pandas(_tables.team_season_roster(items, "college_baseball", team_id, season), return_as_pandas)


def espn_college_baseball_team_season_statistics(
    team_id: int | str, season: int | None = None, season_type: int = 2, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one college baseball team's season statistics, one row per statistic.

    The baseballr table of the same name
    (``baseballr::espn_college_baseball_team_season_statistics``), over ESPN's Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_college_baseball_teams`.
        season: Season year, defaults to the most recent college baseball season.
        season_type: 2 for the regular season, 3 for the postseason.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per batting, pitching and fielding statistic. ESPN gives no ``rank``
        for college teams, and no statistics for many seasons (404). Every id is ``Int64``. Zero
        rows with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_season_statistics
            stats = espn_college_baseball_team_season_statistics(team_id=199, season=2016)
            print(stats.shape)

        Pipeline next step (one line)::

            stats.select("category_name", "stat_name", "value", "rank")

    See Also:
        * :func:`espn_college_baseball_team_record_detail` -- the team's record.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_team_season_statistics`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json(
        "college_baseball", "seasons", season, "types", season_type, "teams", team_id, "statistics", **kwargs
    )
    frame = _tables.team_season_statistics(payload, "college_baseball", team_id, season, season_type)
    return _to_pandas(frame, return_as_pandas)


def espn_college_baseball_teams(return_as_pandas: bool = False, **kwargs: Any) -> pl.DataFrame | pd.DataFrame:
    """List every college baseball team in ESPN's directory.

    The baseballr table of the same name (``baseballr::espn_college_baseball_teams``), over ESPN's
    site route.

    Args:
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per team: ``team_id``, names, color and logos. ESPN's further logos
        are ``logos_href_3``, ``logos_href_4``, ... Every id is ``Int64``. Zero rows with the
        documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.baseball.college_baseball import espn_college_baseball_teams
            teams = espn_college_baseball_teams()
            print(teams.shape)

        Pipeline next step (one line)::

            teams.filter(pl.col("team") == "LSU")["team_id"].item()

    See Also:
        * :func:`espn_college_baseball_team_season_roster` -- one team's athletes.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_teams`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _site_teams_json("college_baseball", **kwargs)
    return _to_pandas(_tables.teams(payload), return_as_pandas)


def espn_college_baseball_week_ranking(
    ranking_id: int | str,
    week: int,
    season: int | None = None,
    season_type: int = 2,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull one weekly edition of one college baseball ranking: the teams in order.

    The baseballr table of the same name (``baseballr::espn_college_baseball_week_ranking``), over
    ESPN's Core v2 route.

    Args:
        ranking_id: ESPN ranking id, from :func:`espn_college_baseball_season_rankings`.
        week: Week of the season type, from :func:`espn_college_baseball_season_ranking`.
        season: Season year, defaults to the most recent college baseball season.
        season_type: 2 for the regular season, 3 for the postseason.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per ranked team: ``current`` and ``previous`` rank, ``points``,
        ``first_place_votes``, ``trend`` and ``record_summary``. Every id is ``Int64``. Zero rows
        with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_week_ranking
            poll = espn_college_baseball_week_ranking(ranking_id=10543, week=5, season=2025)
            print(poll.shape)

        Pipeline next step (one line)::

            poll.select("current", "team_id", "record_summary")

    See Also:
        * :func:`espn_college_baseball_season_ranking` -- the weeks a ranking has.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_week_ranking`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json(
        "college_baseball", "seasons", season, "types", season_type, "weeks", week, "rankings", ranking_id, **kwargs
    )
    frame = _tables.week_ranking(payload, "college_baseball", season, season_type, week, ranking_id)
    return _to_pandas(frame, return_as_pandas)


def espn_college_baseball_week_rankings(
    week: int, season: int | None = None, season_type: int = 2, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the college baseball rankings ESPN keeps for one week.

    The baseballr table of the same name (``baseballr::espn_college_baseball_week_rankings``), over
    ESPN's Core v2 route.

    Args:
        week: Week of the season type, from :func:`espn_college_baseball_season_ranking`.
        season: Season year, defaults to the most recent college baseball season.
        season_type: 2 for the regular season, 3 for the postseason.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per ranking: its ``ranking_id`` and link. Every id is ``Int64``. Zero
        rows with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import espn_college_baseball_week_rankings
            rankings = espn_college_baseball_week_rankings(week=5, season=2025)
            print(rankings.shape)

        Pipeline next step (one line)::

            rankings["ranking_id"].to_list()

    See Also:
        * :func:`espn_college_baseball_week_ranking` -- the teams of one edition.
        * `baseballr`_ -- R sister package; ``espn_college_baseball_week_rankings`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json(
        "college_baseball", "seasons", season, "types", season_type, "weeks", week, "rankings", **kwargs
    )
    return _to_pandas(_tables.week_rankings(payload, "college_baseball", season, season_type, week), return_as_pandas)
