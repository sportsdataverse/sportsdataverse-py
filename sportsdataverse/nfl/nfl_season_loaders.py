"""Loaders over the season tables nfl-data publishes (``nfl_player_war``, ``nfl_team_summaries``, ``nfl_passing``, ...)
(the injury report and game officials too) and ESPN's NFL play participants, betting lines, injuries and transactions.

Hand-written (NFL is not a generated-loader league), so a season with no asset raises ``NoDataError``.
Each reads through :data:`sportsdataverse.nfl.nfl_tag_loaders._NFL_TAG_RELEASES`.
"""

from __future__ import annotations

from typing import Literal, overload

import pandas as _pd
import polars as pl

from sportsdataverse.nfl.cache import cached_loader
from sportsdataverse.nfl.nfl_tag_loaders import _load_nfl_tag_release

__all__ = [
    "load_nfl_adjusted_breakdowns",
    "load_nfl_espn_injuries",
    "load_nfl_espn_transactions",
    "load_nfl_event_odds",
    "load_nfl_game_officials",
    "load_nfl_injury_report",
    "load_nfl_passing",
    "load_nfl_play_participants",
    "load_nfl_player_war",
    "load_nfl_special_teams_phase",
    "load_nfl_team_summaries",
    "load_nfl_team_week_profile",
]


@overload
def load_nfl_adjusted_breakdowns(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adjusted_breakdowns(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adjusted_breakdowns(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adjusted_breakdowns(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL team EPA and success rate by down and play type (``nfl_adjusted_breakdowns`` release).

    One row per team and regular season: EPA per play and success rate by down group and play type on offense and
    defense, raw and shrunk toward the league mean. The opponent-adjusted columns are null: no NFL breakdown passed the
    reliability rule. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays
    (CC BY 4.0). season is the starting calendar year. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adjusted_breakdowns
            df = load_nfl_adjusted_breakdowns(seasons=[2025])
            print(df.select("pos_team", "epa_all_off", "epa_all_off_shrunk").head())

        See Also:
            * ``nfl_adjusted_breakdowns`` -- computes the same table from a play-by-play frame
            * `nfl_adjusted_breakdowns <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_adjusted_breakdowns>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adjusted_breakdowns", seasons, return_as_pandas)


@overload
def load_nfl_espn_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_espn_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_espn_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_espn_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's daily NFL injury list (``espn_nfl_injuries`` release).

    ESPN's NFL injury list as captured daily: one row per (snapshot day, athlete). A player still listed repeats on
    every as_of_date, so filter to one snapshot for the current list. Snapshots start on September 8, 2026 and are only
    added to: ESPN lists the present, not the past. season is the starting calendar year. load_nfl_injuries is the
    official game-status report from nflverse, a different source. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2026.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            import polars as pl

            from sportsdataverse.nfl import load_nfl_espn_injuries
            df = load_nfl_espn_injuries(seasons=[2026])
            print(df.filter(pl.col("as_of_date") == df["as_of_date"].max()).height)

        See Also:
            * ``load_nfl_injuries`` -- the official game-status report, from nflverse
            * `espn_nfl_injuries <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_injuries>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("espn_injuries", seasons, return_as_pandas)


@overload
def load_nfl_espn_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_espn_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_espn_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_espn_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's daily NFL transactions feed (``espn_nfl_transactions`` release).

    ESPN's NFL transactions feed as captured daily since December 16, 2026: one row per team and day of moves, each
    kept once (unique transaction_key). ESPN's feed reached back to the start of January 2026 at the first capture, so
    moves of the season before are in the file too: go by transaction_date. load_nfl_transactions reads Yahoo's feed, a
    different source. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2026.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_espn_transactions
            df = load_nfl_espn_transactions(seasons=[2026])
            print(df.sort("transaction_date").tail())

        See Also:
            * ``load_nfl_transactions`` -- Yahoo's feed, captured the same way
            * `espn_nfl_transactions <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_transactions>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("espn_transactions", seasons, return_as_pandas)


@overload
def load_nfl_event_odds(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_event_odds(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_event_odds(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_event_odds(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's daily NFL pregame betting lines (``espn_nfl_event_odds`` release).

    ESPN's NFL pregame betting lines as captured daily: one row per (snapshot day, game, sportsbook) with the
    moneyline, spread and total, each as opened and as it stood at the snapshot. Every line so far is DraftKings'. A
    game still to be played repeats on every as_of_date. Snapshots start on December 16, 2026 and are only added to:
    ESPN serves no history. seasons is the starting calendar year; the file has no season column. A season with no
    asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2026.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_event_odds
            df = load_nfl_event_odds(seasons=[2026])
            print(df.select("event_id", "details", "over_under").head())

        See Also:
            * ``load_nfl_odds`` -- Yahoo's lines with the share of wagers on each side
            * `espn_nfl_event_odds <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_event_odds>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("event_odds", seasons, return_as_pandas)


@overload
def load_nfl_game_officials(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_game_officials(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_game_officials(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_game_officials(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the officials of each NFL game (``nfl_officials`` release).

    One row per official per game with the position worked. Crews come from ESPN's game summaries and, where ESPN's
    is short or repeats a position, from nflverse; ``source`` says which. Before 2002 most games list only the referee.
    A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_game_officials
            df = load_nfl_game_officials(seasons=[2026])
            print(df.group_by("official_name").len())

        See Also:
            * ``load_nfl_officials`` -- nflverse's table, 2001 on, every season in one file
            * `nfl_officials <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_officials>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("game_officials", seasons, return_as_pandas)


@overload
def load_nfl_injury_report(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_injury_report(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_injury_report(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_injury_report(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the weekly NFL injury report with each practice day (``nfl_injuries`` release).

    One row per player, team and week. Same feed as nflverse's ``load_nfl_injuries``, with nflverse's names for the
    shared columns, plus the ``practice_1`` to ``practice_4`` dates and statuses. The feed lacks some playoff rounds: 2013
    has no Super Bowl, 2023 stops after the wild card round and 2024 has no divisional round.
    A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2009 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2009.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nfl import load_nfl_injury_report
            df = load_nfl_injury_report(seasons=[2026])
            print(df.filter(pl.col("report_status") == "Out").shape)

        See Also:
            * ``load_nfl_injuries`` -- nflverse's file, without the practice days
            * `nfl_injuries <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_injuries>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("injury_report", seasons, return_as_pandas)


@overload
def load_nfl_passing(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_passing(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_passing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_passing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL passing by player and season (``nfl_passing`` release).

    One row per passer and regular season: EPA per play, success rate, CPOE, sacks and the EPA and CPOE composite, with
    ranks and percentiles among passers with at least 14 dropbacks per team game. Built by nfl-data from ESPN's
    play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY 4.0). season is the starting calendar year.
    A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_passing
            df = load_nfl_passing(seasons=[2025])
            print(df.sort("EPAplay_rank").select("passer_player_name", "EPAplay", "cpoe").head())

        See Also:
            * ``load_nfl_receiving`` -- the receivers' twin (``load_nfl_rushing`` for runners)
            * `nfl_passing <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_passing>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("passing", seasons, return_as_pandas)


@overload
def load_nfl_play_participants(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_play_participants(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_play_participants(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_play_participants(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the players ESPN credits on each NFL play (``espn_nfl_play_participants`` release).

    One row per play (unique game_id, play_id) with the players ESPN credits in each role: the first player of a role,
    and every player of it as a JSON list in text. Seasons 2014 to 2024 also carry five downed_by_* columns ESPN no
    longer sends (as published, ids as text), and earlier files lack the roles ESPN added later. Built by nfl-data.
    season is the starting calendar year. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 2014 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2014.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_play_participants
            df = load_nfl_play_participants(seasons=[2025])
            print(df.select("game_id", "play_id", "passer_player_name").head())

        See Also:
            * ``load_nfl_espn_pbp`` -- the plays these rows join to
            * `espn_nfl_play_participants <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_play_participants>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("play_participants", seasons, return_as_pandas)


@overload
def load_nfl_player_war(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_player_war(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_player_war(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_player_war(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL player wins above replacement by season (``nfl_player_war`` release).

    One row per player and regular season: wins above replacement for quarterbacks, runners and receivers by the method
    of the nflWAR paper, split into its passing and rushing parts. season is the starting calendar year. A season with
    no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 2006 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2006.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_player_war
            df = load_nfl_player_war(seasons=[2025])
            print(df.sort("war", descending=True).select("player_name", "position", "war").head())

        See Also:
            * ``nfl_player_war`` -- fits the same table from play-by-play
            * `nfl_player_war <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_player_war>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("player_war", seasons, return_as_pandas)


@overload
def load_nfl_special_teams_phase(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_special_teams_phase(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_special_teams_phase(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_special_teams_phase(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL special-teams EPA by phase and team (``nfl_special_teams_phase`` release).

    One row per team and regular season: EPA by special-teams phase (field goals, punts, kickoffs and their returns)
    with ranks. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY
    4.0). season is the starting calendar year. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_special_teams_phase
            df = load_nfl_special_teams_phase(seasons=[2025])
            print(df.shape)

        See Also:
            * ``nfl_special_teams_phase`` -- computes the same table from a play-by-play frame
            * `nfl_special_teams_phase <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_special_teams_phase>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("special_teams_phase", seasons, return_as_pandas)


@overload
def load_nfl_team_summaries(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_team_summaries(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_team_summaries(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_team_summaries(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL team season summaries (``nfl_team_summaries`` release).

    One row per team and regular season with 858 columns: every efficiency, tempo, situational and luck metric on
    offense and defense, each with its sample size, league rank and conference percentile. Pick the columns you need.
    Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY 4.0). season
    is the starting calendar year. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_summaries
            df = load_nfl_team_summaries(seasons=[2025])
            print(df.select("pos_team", "EPAplay_off", "EPAplay_def").head())

        See Also:
            * ``load_cfb_team_summaries`` -- the CFB twin
            * `nfl_team_summaries <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_summaries>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("team_summaries", seasons, return_as_pandas)


@overload
def load_nfl_team_week_profile(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_team_week_profile(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_team_week_profile(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_team_week_profile(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL team game-by-game profiles (``nfl_team_week_profile`` release).

    One row per team, game and side of the ball (off, def): the game's EPA, success rate and explosiveness, with the
    team's running form before and after it. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from
    nflverse-data plays (CC BY 4.0). season is the starting calendar year. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2025 =
            the 2025-26 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads
            are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_week_profile
            df = load_nfl_team_week_profile(seasons=[2025])
            print(df.shape)

        See Also:
            * ``nfl_team_week_profile`` -- computes the same table from a play-by-play frame
            * `nfl_team_week_profile <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_week_profile>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("team_week_profile", seasons, return_as_pandas)
