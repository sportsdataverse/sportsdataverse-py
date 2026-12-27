"""baseballr's season, team, ranking and player tables from ESPN (``baseballr::espn_mlb_*``).

The generated ``espn_mlb_*`` endpoint wrappers in :mod:`sportsdataverse.mlb.mlb_espn_ext` return
ESPN's payloads as ESPN shapes them; the functions here return the tables baseballr builds from
those payloads, under baseballr's names and column names. The game tables are in
:mod:`sportsdataverse.mlb.mlb_espn_parsed`, the parsers in
:mod:`sportsdataverse.baseball._espn_baseball_season_tables`.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.baseball import _espn_baseball_season_tables as _tables
from sportsdataverse.baseball._espn_baseball_parsed import (
    _core_items,
    _core_json,
    _core_records,
    _site_team_json,
    _to_pandas,
)
from sportsdataverse.mlb.mlb_schedule import most_recent_mlb_season

__all__ = [
    "espn_mlb_athletes_index",
    "espn_mlb_coaches",
    "espn_mlb_draft_status",
    "espn_mlb_freeagents",
    "espn_mlb_futures",
    "espn_mlb_player_contract",
    "espn_mlb_player_eventlog_v2",
    "espn_mlb_season_leaders",
    "espn_mlb_season_ranking",
    "espn_mlb_season_rankings",
    "espn_mlb_team_current_roster",
    "espn_mlb_team_depthchart",
    "espn_mlb_team_record_detail",
    "espn_mlb_team_season_profile",
    "espn_mlb_team_season_roster",
    "espn_mlb_team_season_statistics",
    "espn_mlb_team_stats",
    "espn_mlb_week_ranking",
    "espn_mlb_week_rankings",
]


def _season(season: int | None) -> int:
    return most_recent_mlb_season() if season is None else season


def espn_mlb_athletes_index(
    season: int | None = None, limit: int = 5000, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the athletes ESPN keeps for one MLB season.

    The baseballr table of the same name (``baseballr::espn_mlb_athletes_index``), over ESPN's Core
    v2 route. baseballr's ``active`` argument is left out: ESPN refuses it for baseball.

    Args:
        season: Season year, defaults to the most recent MLB season.
        limit: Stop after this many athletes. ESPN lists every athlete it knows (37,730 for 2025),
            so the default is not all of them.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per athlete, in ESPN's order. ESPN sends links here, so
        ``athlete_id``, ``link`` and ``ref_url`` are filled and the descriptive columns are null
        unless ESPN includes them. Every id is ``Int64``. Zero rows with the documented columns when
        ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_athletes_index
            athletes = espn_mlb_athletes_index(season=2025, limit=100)
            print(athletes.shape)

        Pipeline next step (one line)::

            athletes.select("athlete_id", "ref_url")

    See Also:
        * :func:`espn_mlb_coaches` -- the season's coaches.
        * `baseballr`_ -- R sister package; ``espn_mlb_athletes_index`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    items = _core_items("mlb", "seasons", season, "athletes", limit=limit, **kwargs)
    return _to_pandas(_tables.athletes_index(items), return_as_pandas)


def espn_mlb_coaches(
    season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull the managers ESPN lists for one MLB season.

    The baseballr table of the same name (``baseballr::espn_mlb_coaches``), over ESPN's Core v2
    route. One request for the list and one for each coach.

    Args:
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per manager: names, years of ``experience`` and ``team_id``. A coach
        whose own record fails keeps the id alone, with a warning. Every id is ``Int64``. Zero rows
        with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_coaches
            coaches = espn_mlb_coaches(season=2025)
            print(coaches.shape)

        Pipeline next step (one line)::

            coaches.sort("experience", descending=True).select("full_name", "experience")

    See Also:
        * :func:`espn_mlb_athletes_index` -- the season's athletes.
        * `baseballr`_ -- R sister package; ``espn_mlb_coaches`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    ids = _tables.item_ids(_core_items("mlb", "seasons", season, "coaches", **kwargs), "coaches")
    records = _core_records("mlb", ("seasons", season, "coaches"), ids, "espn_mlb_coaches", **kwargs)
    return _to_pandas(_tables.coaches(records), return_as_pandas)


def espn_mlb_draft_status(
    season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull the state of one season's MLB draft: the current round and whether it is over.

    The baseballr table of the same name (``baseballr::espn_mlb_draft_status``), over ESPN's Core v2
    route.

    Args:
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row. ``type_state`` is ``"pre"``, ``"in"`` or ``"post"``. Every id is
        ``Int64``. Zero rows with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_draft_status
            status = espn_mlb_draft_status(season=2025)
            print(status.shape)

        Pipeline next step (one line)::

            status.select("round", "type_state", "description")

    See Also:
        * :func:`espn_mlb_season_leaders` -- the season's statistical leaders.
        * `baseballr`_ -- R sister package; ``espn_mlb_draft_status`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "draft", "status", **kwargs)
    return _to_pandas(_tables.draft_status(payload, "mlb", season), return_as_pandas)


def espn_mlb_freeagents(
    season: int | None = None, limit: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB season's free agents: old team, new team and contract.

    The baseballr table of the same name (``baseballr::espn_mlb_freeagents``), over ESPN's Core v2
    route. One request for the list and one for each free agent.

    Args:
        season: Season year, defaults to the most recent MLB season.
        limit: Stop after this many free agents (ESPN takes one request for each).
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per free agent. ``prior_team_id`` and ``signed_team_id`` are null
        where ESPN names no team; ``contract_value`` is ESPN's ``salary``, 0 when it does not know
        it. ESPN gives no name, position or signing date here, so ``athlete_name``, ``position`` and
        ``signed_date`` are null: join on ``athlete_id``. Every id is ``Int64``. Zero rows with the
        documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_freeagents
            agents = espn_mlb_freeagents(season=2008, limit=20)
            print(agents.shape)

        Pipeline next step (one line)::

            agents.group_by("status").len()

    See Also:
        * :func:`espn_mlb_player_contract` -- one player's contract.
        * `baseballr`_ -- R sister package; ``espn_mlb_freeagents`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    items = _core_items("mlb", "seasons", season, "freeagents", limit=limit, **kwargs)
    ids = _tables.item_ids(items, "freeagents")
    records = _core_records("mlb", ("seasons", season, "freeagents"), ids, "espn_mlb_freeagents", **kwargs)
    return _to_pandas(_tables.freeagents(season, records), return_as_pandas)


def espn_mlb_futures(
    season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull the season's MLB futures odds: one row per market, sportsbook and team.

    The baseballr table of the same name (``baseballr::espn_mlb_futures``), over ESPN's Core v2
    route.

    Args:
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: ``odds_value`` is text as the book prints it (``"+450"``); ``market_name`` and
        ``provider_name`` say what and whose. Every id is ``Int64``. Zero rows with the documented
        columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb import espn_mlb_futures
            odds = espn_mlb_futures(season=2026)
            print(odds.shape)

        Pipeline next step (one line)::

            odds.filter(pl.col("market_id") == odds["market_id"][0]).select("team_id", "odds_value")

    See Also:
        * :func:`espn_mlb_season_rankings` -- ESPN's rankings for a season.
        * `baseballr`_ -- R sister package; ``espn_mlb_futures`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "futures", query={"limit": 200}, **kwargs)
    return _to_pandas(_tables.futures(payload, "mlb", season), return_as_pandas)


def espn_mlb_player_contract(
    athlete_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB player's contract for one season.

    The baseballr table of the same name (``baseballr::espn_mlb_player_contract``), over ESPN's Core
    v2 route.

    Args:
        athlete_id: ESPN athlete id, from :func:`espn_mlb_player_box`.
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row. For baseball ESPN fills ``salary``, ``bonus`` and ``signed_through``
        and leaves most other columns null. Every id is ``Int64``. Zero rows with the documented
        columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_player_contract
            contract = espn_mlb_player_contract(athlete_id=33192, season=2017)
            print(contract.shape)

        Pipeline next step (one line)::

            contract.select("athlete_id", "season", "salary")

    See Also:
        * :func:`espn_mlb_freeagents` -- the season's free agents.
        * `baseballr`_ -- R sister package; ``espn_mlb_player_contract`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "athletes", athlete_id, "contracts", season, **kwargs)
    return _to_pandas(_tables.player_contract(payload, "mlb", athlete_id, season), return_as_pandas)


def espn_mlb_player_eventlog_v2(
    athlete_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the games of one MLB player's team in one season and whether they played.

    The baseballr table of the same name (``baseballr::espn_mlb_player_eventlog_v2``), over ESPN's
    Core v2 route.

    Args:
        athlete_id: ESPN athlete id, from :func:`espn_mlb_player_box`.
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per game: ``event_id``, the ``team_id`` the player was with and
        ``played``. Every id is ``Int64``. Zero rows with the documented columns when ESPN answers
        with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb import espn_mlb_player_eventlog_v2
            log = espn_mlb_player_eventlog_v2(athlete_id=33192, season=2025)
            print(log.shape)

        Pipeline next step (one line)::

            log.filter(pl.col("played"))["event_id"].to_list()

    See Also:
        * :func:`espn_mlb_player_box` -- a game's player box score.
        * `baseballr`_ -- R sister package; ``espn_mlb_player_eventlog_v2`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "athletes", athlete_id, "eventlog", query={"limit": 1000}, **kwargs)
    return _to_pandas(_tables.player_eventlog(payload, "mlb", athlete_id, season), return_as_pandas)


def espn_mlb_season_leaders(
    season: int | None = None, season_type: int = 2, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull ESPN's MLB statistical leaders for one season, every category.

    The baseballr table of the same name (``baseballr::espn_mlb_season_leaders``), over ESPN's Core
    v2 route.

    Args:
        season: Season year, defaults to the most recent MLB season.
        season_type: 2 for the regular season, 3 for the postseason.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per leader per category, ``rank`` 1 first, with ``athlete_id``,
        ``team_id`` and the ``value``. Every id is ``Int64``. Zero rows with the documented columns
        when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb import espn_mlb_season_leaders
            leaders = espn_mlb_season_leaders(season=2025)
            print(leaders.shape)

        Pipeline next step (one line)::

            leaders.filter(pl.col("rank") == 1).select("category_display", "athlete_id", "display_value")

    See Also:
        * :func:`espn_mlb_team_season_statistics` -- one team's statistics and league ranks.
        * `baseballr`_ -- R sister package; ``espn_mlb_season_leaders`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "types", season_type, "leaders", **kwargs)
    return _to_pandas(_tables.season_leaders(payload, "mlb", season, season_type), return_as_pandas)


def espn_mlb_season_ranking(
    ranking_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the weekly editions of one MLB ranking.

    The baseballr table of the same name (``baseballr::espn_mlb_season_ranking``), over ESPN's Core
    v2 route.

    Args:
        ranking_id: ESPN ranking id, from :func:`espn_mlb_season_rankings`.
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per edition, with the ``season_type`` and ``week`` that
        :func:`espn_mlb_week_ranking` takes. Every id is ``Int64``. Zero rows with the documented
        columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_season_ranking
            editions = espn_mlb_season_ranking(ranking_id=1, season=2013)
            print(editions.shape)

        Pipeline next step (one line)::

            editions.select("season_type", "week")

    See Also:
        * :func:`espn_mlb_week_ranking` -- the teams of one edition.
        * :func:`espn_mlb_season_rankings` -- the ranking ids.
        * `baseballr`_ -- R sister package; ``espn_mlb_season_ranking`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "rankings", ranking_id, **kwargs)
    return _to_pandas(_tables.season_ranking(payload, "mlb", season, ranking_id), return_as_pandas)


def espn_mlb_season_rankings(
    season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the MLB rankings ESPN keeps for one season.

    The baseballr table of the same name (``baseballr::espn_mlb_season_rankings``), over ESPN's Core
    v2 route.

    Args:
        season: Season year, defaults to the most recent MLB season.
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

            from sportsdataverse.mlb import espn_mlb_season_rankings
            rankings = espn_mlb_season_rankings(season=2013)
            print(rankings.shape)

        Pipeline next step (one line)::

            rankings["ranking_id"].to_list()

    See Also:
        * :func:`espn_mlb_season_ranking` -- one ranking's weekly editions.
        * `baseballr`_ -- R sister package; ``espn_mlb_season_rankings`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "rankings", **kwargs)
    return _to_pandas(_tables.season_rankings(payload, "mlb", season), return_as_pandas)


def espn_mlb_team_current_roster(
    team_id: int | str, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB team's current roster with every player's details.

    The baseballr table of the same name (``baseballr::espn_mlb_team_current_roster``), over ESPN's
    site route.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per player: the team (``team_*``), its franchise and park
        (``franchise_*``), its division (``group_id``) and league (``parent_group_id``), then the
        player (``athlete_*``: names, jersey, position, height, weight, birth date and place,
        status). Every id is ``Int64``. Zero rows with the documented columns when ESPN answers with
        none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_team_current_roster
            roster = espn_mlb_team_current_roster(team_id=10)
            print(roster.shape)

        Pipeline next step (one line)::

            roster.select("athlete_display_name", "athlete_position_abbreviation", "athlete_jersey")

    See Also:
        * :func:`espn_mlb_team_season_roster` -- a past season's roster ids.
        * :func:`espn_mlb_team_depthchart` -- the team's depth chart.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_current_roster`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _site_team_json("mlb", team_id, **kwargs)
    return _to_pandas(_tables.team_current_roster(payload), return_as_pandas)


def espn_mlb_team_depthchart(
    team_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB team's depth chart for one season.

    The baseballr table of the same name (``baseballr::espn_mlb_team_depthchart``), over ESPN's Core
    v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
        season: Season year, defaults to the most recent MLB season.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per player per position; ``rank`` 1 is the starter. Every id is
        ``Int64``. Zero rows with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb import espn_mlb_team_depthchart
            depth = espn_mlb_team_depthchart(team_id=10, season=2025)
            print(depth.shape)

        Pipeline next step (one line)::

            depth.filter(pl.col("rank") == 1).select("position", "athlete_id")

    See Also:
        * :func:`espn_mlb_team_current_roster` -- the players' names.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_depthchart`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "teams", team_id, "depthcharts", **kwargs)
    return _to_pandas(_tables.team_depthchart(payload, "mlb", team_id, season), return_as_pandas)


def espn_mlb_team_record_detail(
    team_id: int | str,
    season: int,
    record_id: int | str,
    season_type: int = 2,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull every statistic of one MLB team's record for one season.

    The baseballr table of the same name (``baseballr::espn_mlb_team_record_detail``), over ESPN's
    Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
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

            from sportsdataverse.mlb import espn_mlb_team_record_detail
            record = espn_mlb_team_record_detail(team_id=10, season=2025, record_id=0)
            print(record.shape)

        Pipeline next step (one line)::

            record.select("stat_name", "stat_display_value")

    See Also:
        * :func:`espn_mlb_team_season_statistics` -- the team's statistics.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_record_detail`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _core_json(
        "mlb", "seasons", season, "types", season_type, "teams", team_id, "records", record_id, **kwargs
    )
    frame = _tables.team_record_detail(payload, "mlb", team_id, season, record_id, season_type)
    return _to_pandas(frame, return_as_pandas)


def espn_mlb_team_season_profile(
    team_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB team as ESPN describes it for one season.

    The baseballr table of the same name (``baseballr::espn_mlb_team_season_profile``), over ESPN's
    Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
        season: Season year, defaults to the most recent MLB season.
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

            from sportsdataverse.mlb import espn_mlb_team_season_profile
            profile = espn_mlb_team_season_profile(team_id=10, season=2025)
            print(profile.shape)

        Pipeline next step (one line)::

            profile.select("display_name", "color", "logo")

    See Also:
        * :func:`espn_mlb_team_season_statistics` -- the team's statistics.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_season_profile`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "teams", team_id, **kwargs)
    return _to_pandas(_tables.team_season_profile(payload, season), return_as_pandas)


def espn_mlb_team_season_roster(
    team_id: int | str, season: int | None = None, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the athletes ESPN keeps for one MLB team in one season.

    The baseballr table of the same name (``baseballr::espn_mlb_team_season_roster``), over ESPN's
    Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
        season: Season year, defaults to the most recent MLB season.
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

            from sportsdataverse.mlb import espn_mlb_team_season_roster
            roster = espn_mlb_team_season_roster(team_id=10, season=2025)
            print(roster.shape)

        Pipeline next step (one line)::

            roster["athlete_id"].to_list()

    See Also:
        * :func:`espn_mlb_team_current_roster` -- the current roster, with names.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_season_roster`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    items = _core_items("mlb", "seasons", season, "teams", team_id, "athletes", **kwargs)
    return _to_pandas(_tables.team_season_roster(items, "mlb", team_id, season), return_as_pandas)


def espn_mlb_team_season_statistics(
    team_id: int | str, season: int | None = None, season_type: int = 2, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB team's season statistics, one row per statistic.

    The baseballr table of the same name (``baseballr::espn_mlb_team_season_statistics``), over
    ESPN's Core v2 route.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
        season: Season year, defaults to the most recent MLB season.
        season_type: 2 for the regular season, 3 for the postseason.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row per batting, pitching and fielding statistic, with the team's league
        ``rank`` where ESPN gives one. Every id is ``Int64``. Zero rows with the documented columns
        when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ESPN rejected the request (any other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_team_season_statistics
            stats = espn_mlb_team_season_statistics(team_id=10, season=2025)
            print(stats.shape)

        Pipeline next step (one line)::

            stats.select("category_name", "stat_name", "value", "rank")

    See Also:
        * :func:`espn_mlb_team_stats` -- the same statistics as one wide row.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_season_statistics`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "types", season_type, "teams", team_id, "statistics", **kwargs)
    frame = _tables.team_season_statistics(payload, "mlb", team_id, season, season_type)
    return _to_pandas(frame, return_as_pandas)


def espn_mlb_team_stats(
    team_id: int | str,
    year: int,
    season_type: str = "regular",
    total: bool = False,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull one MLB team's season statistics as one wide row.

    The baseballr table of the same name (``baseballr::espn_mlb_team_stats``), over ESPN's Core v2
    route. Two requests: the statistics and the team.

    Args:
        team_id: ESPN team id, from :func:`espn_mlb_teams_site`.
        year: Season year.
        season_type: ``"regular"`` or ``"postseason"``.
        total: Ask ESPN for its ``/statistics/0`` totals route; the numbers are the same where both
            answer.
        return_as_pandas: Return a pandas frame instead of polars (pyarrow-backed columns, so the
            nullable ids stay integers).
        **kwargs: Forwarded to the HTTP download (``timeout``, ``proxy``, ...).

    Returns:
        pl.DataFrame: One row: the team, then one ``<category>_<stat>`` column (``Float64``) per
        statistic, such as ``batting_home_runs`` and ``pitching_era``. The widths, heights and tags
        baseballr keeps of ESPN's third and later logos (``logos_*``) are left out. Every id is
        ``Int64``. Zero rows with the documented columns when ESPN answers with none.

    Raises:
        NoDataError: ESPN answered 404, or 400 saying it is not supported.
        ValueError: ``season_type`` is not one of the two names, or ESPN rejected the request (any
            other HTTP 400, or 422).
        AssetFetchError: The request failed (any other non-2xx answer, or a connection failure
            after retries).

    Example:
        Quick start::

            from sportsdataverse.mlb import espn_mlb_team_stats
            stats = espn_mlb_team_stats(team_id=10, year=2025)
            print(stats.shape)

        Pipeline next step (one line)::

            stats.select("team_display_name", "batting_home_runs", "pitching_era")

    See Also:
        * :func:`espn_mlb_team_season_statistics` -- one row per statistic, with league ranks.
        * `baseballr`_ -- R sister package; ``espn_mlb_team_stats`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    types = {"regular": 2, "postseason": 3}
    if season_type.lower() not in types:
        raise ValueError(f"season_type must be 'regular' or 'postseason', not {season_type!r}")
    route = ("seasons", year, "types", types[season_type.lower()], "teams", team_id, "statistics")
    payload = _core_json("mlb", *route, *(("0",) if total else ()), **kwargs)
    team = _core_json("mlb", "seasons", year, "teams", team_id, **kwargs)
    return _to_pandas(_tables.team_stats(payload, team), return_as_pandas)


def espn_mlb_week_ranking(
    ranking_id: int | str,
    week: int,
    season: int | None = None,
    season_type: int = 2,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Pull one weekly edition of one MLB ranking: the teams in order.

    The baseballr table of the same name (``baseballr::espn_mlb_week_ranking``), over ESPN's Core v2
    route.

    Args:
        ranking_id: ESPN ranking id, from :func:`espn_mlb_season_rankings`.
        week: Week of the season type, from :func:`espn_mlb_season_ranking`.
        season: Season year, defaults to the most recent MLB season.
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

            from sportsdataverse.mlb import espn_mlb_week_ranking
            poll = espn_mlb_week_ranking(ranking_id=1, week=5, season=2013)
            print(poll.shape)

        Pipeline next step (one line)::

            poll.select("current", "team_id", "record_summary")

    See Also:
        * :func:`espn_mlb_season_ranking` -- the weeks a ranking has.
        * `baseballr`_ -- R sister package; ``espn_mlb_week_ranking`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json(
        "mlb", "seasons", season, "types", season_type, "weeks", week, "rankings", ranking_id, **kwargs
    )
    frame = _tables.week_ranking(payload, "mlb", season, season_type, week, ranking_id)
    return _to_pandas(frame, return_as_pandas)


def espn_mlb_week_rankings(
    week: int, season: int | None = None, season_type: int = 2, return_as_pandas: bool = False, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame:
    """List the MLB rankings ESPN keeps for one week.

    The baseballr table of the same name (``baseballr::espn_mlb_week_rankings``), over ESPN's Core
    v2 route.

    Args:
        week: Week of the season type, from :func:`espn_mlb_season_ranking`.
        season: Season year, defaults to the most recent MLB season.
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

            from sportsdataverse.mlb import espn_mlb_week_rankings
            rankings = espn_mlb_week_rankings(week=5, season=2013)
            print(rankings.shape)

        Pipeline next step (one line)::

            rankings["ranking_id"].to_list()

    See Also:
        * :func:`espn_mlb_week_ranking` -- the teams of one edition.
        * `baseballr`_ -- R sister package; ``espn_mlb_week_rankings`` there.

    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season = _season(season)
    payload = _core_json("mlb", "seasons", season, "types", season_type, "weeks", week, "rankings", **kwargs)
    return _to_pandas(_tables.week_rankings(payload, "mlb", season, season_type, week), return_as_pandas)
