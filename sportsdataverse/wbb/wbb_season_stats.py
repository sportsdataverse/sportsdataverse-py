"""Season and game stats for women's college basketball players and teams, added up from ESPN play-by-play.

Example:
    Quick start::

        from sportsdataverse.wbb import calculate_wbb_player_stats, load_wbb_pbp
        stats = calculate_wbb_player_stats(load_wbb_pbp([2025]))
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._common.basketball_season_stats import COLLEGE, player_stats, team_stats

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["calculate_wbb_player_stats", "calculate_wbb_team_stats"]


@overload
def calculate_wbb_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def calculate_wbb_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def calculate_wbb_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = "season",
    season_type: str = "both",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Add up box-score stats for each women's college basketball player from play-by-play.

    ``fouls`` leaves technical fouls out; recent college box scores add them in, so there it is ``fouls +
    technical_fouls``.

    ``games`` counts the games the feed names a player in, so a college player who only came on and did nothing else is
    not counted there. A technical foul from the bench counts in
    ``technical_fouls`` but not in ``games``.

    Play-by-play before 2009 records no turnovers or blocks, so they are null there, and misses many assists and
    steals. 2009 has about 40% of the turnovers.

    A basket the feed calls a three counts as a two when the score rose by two.

    Args:
        pbp: Plays from :func:`sportsdataverse.wbb.load_wbb_pbp`, each game's in the order they came. The published
            plays are already cleaned, so nothing has to run first.
        summary_level: ``"season"`` for one row per player, team and season, or ``"game"`` for one per game.
        season_type: ``"regular"``, ``"postseason"`` (the NCAA tournament and the other national
            ones; conference tournaments are ``"regular"``) or ``"both"``.
        return_as_pandas: Return a pandas DataFrame instead of polars. Defaults to ``False``.

    Returns:
        One row per player and team, most points first. Percentages are fractions, null with no attempts;
        ``effective_field_goal_pct`` and ``true_shooting_pct`` reach 1.5 for a player who only made threes. Game rows have
        ``game_id``, ``game_date``, ``season_type`` and the opponent in place of ``games``.

    Raises:
        ValueError: If a needed column is missing, or ``summary_level`` or ``season_type`` is not one of the above.

    Example:
        Season leaders::

            import polars as pl
            from sportsdataverse.wbb import calculate_wbb_player_stats, load_wbb_pbp
            stats = calculate_wbb_player_stats(load_wbb_pbp([2025]))
            print(stats.head())

        Game logs from the regular season::

            logs = calculate_wbb_player_stats(load_wbb_pbp([2025]), summary_level="game", season_type="regular")

        Best shooters with 200 attempts (one line)::

            stats.filter(pl.col("field_goals_attempted") >= 200).sort("true_shooting_pct", descending=True).head()

        See Also:
            * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball in R
    """
    out = player_stats(pbp, COLLEGE, summary_level=summary_level, season_type=season_type)
    return out.to_pandas() if return_as_pandas else out


@overload
def calculate_wbb_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def calculate_wbb_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def calculate_wbb_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = "season",
    season_type: str = "both",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Add up box-score stats, possessions, ratings and the four factors for each women's college basketball team from play-by-play.

    A team's rebounds include the ones credited to the team itself, as its box score does, but not a rebound after
    a missed first free throw.

    ``fouls`` leaves technical fouls out; recent college box scores add them in, so there it is ``fouls +
    technical_fouls``.

    Ratings are points per 100 possessions, counted from the feed's ``possession_number``.

    Play-by-play before 2009 records no turnovers or blocks and misses many assists and steals. Turnovers and
    blocks are null there, and so are possessions and every rate that needs them. 2009 has about 40% of the
    turnovers.

    A basket the feed calls a three counts as a two when the score rose by two.

    Args:
        pbp: Plays from :func:`sportsdataverse.wbb.load_wbb_pbp`, each game's in the order they came. The published
            plays are already cleaned, so nothing has to run first.
        summary_level: ``"season"`` for one row per team and season, or ``"game"`` for one per game.
        season_type: ``"regular"``, ``"postseason"`` (the NCAA tournament and the other national
            ones; conference tournaments are ``"regular"``) or ``"both"``.
        return_as_pandas: Return a pandas DataFrame instead of polars. Defaults to ``False``.

    Returns:
        One row per team, best net rating first. ``opponent_`` columns are the other side's; percentages are fractions.
        Game rows have ``game_id``, ``game_date``, ``season_type`` and the opponent in place of ``games``.

    Raises:
        ValueError: If a needed column is missing, or ``summary_level`` or ``season_type`` is not one of the above.

    Example:
        Season ratings::

            import polars as pl
            from sportsdataverse.wbb import calculate_wbb_team_stats, load_wbb_pbp
            stats = calculate_wbb_team_stats(load_wbb_pbp([2025]))
            print(stats.select("team", "offensive_rating", "defensive_rating", "net_rating").head())

        One row per team and game::

            games = calculate_wbb_team_stats(load_wbb_pbp([2025]), summary_level="game")

        Best offensive rebounding teams (one line)::

            stats.sort("offensive_rebound_pct", descending=True).head()

        See Also:
            * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball in R
    """
    out = team_stats(pbp, COLLEGE, summary_level=summary_level, season_type=season_type)
    return out.to_pandas() if return_as_pandas else out
