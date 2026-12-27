"""Season and game stats for NBA players and teams, added up from ESPN play-by-play.

Example:
    Quick start::

        from sportsdataverse.nba import calculate_nba_player_stats, load_nba_pbp
        stats = calculate_nba_player_stats(load_nba_pbp([2025]))
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._common.basketball_season_stats import NBA, player_stats, team_stats

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["calculate_nba_player_stats", "calculate_nba_team_stats"]


@overload
def calculate_nba_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def calculate_nba_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def calculate_nba_player_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = "season",
    season_type: str = "both",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Add up box-score stats for each NBA player from play-by-play.

    ``fouls`` leaves technical fouls out, as the box score does. A double foul, personal or technical, counts for both
    players and both teams.

    ``games`` counts the games the feed names a player in, a substitution included. A technical foul from the bench
    counts in ``technical_fouls`` but not in ``games``.

    All-Star games are left out. The NBA Cup final, which the league keeps out of its own totals, is counted.

    A missed heave at the end of a period is no one's attempt, as in the box score since 2025-26.
    A basket the feed calls a three counts as a two when the score rose by two.

    Args:
        pbp: Plays from :func:`sportsdataverse.nba.load_nba_pbp`, each game's in the order they came. The published
            plays are already cleaned, so nothing has to run first.
        summary_level: ``"season"`` for one row per player, team and season, or ``"game"`` for one per game.
        season_type: ``"regular"``, ``"postseason"`` or ``"both"``. The play-in games count only under ``"both"``.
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
            from sportsdataverse.nba import calculate_nba_player_stats, load_nba_pbp
            stats = calculate_nba_player_stats(load_nba_pbp([2025]))
            print(stats.head())

        Game logs from the regular season::

            logs = calculate_nba_player_stats(load_nba_pbp([2025]), summary_level="game", season_type="regular")

        Best shooters with 200 attempts (one line)::

            stats.filter(pl.col("field_goals_attempted") >= 200).sort("true_shooting_pct", descending=True).head()

        See Also:
            * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball in R
    """
    out = player_stats(pbp, NBA, summary_level=summary_level, season_type=season_type)
    return out.to_pandas() if return_as_pandas else out


@overload
def calculate_nba_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def calculate_nba_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = ...,
    season_type: str = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def calculate_nba_team_stats(
    pbp: pl.DataFrame,
    *,
    summary_level: str = "season",
    season_type: str = "both",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Add up box-score stats, possessions, ratings and the four factors for each NBA team from play-by-play.

    A team's rebounds are its players' own, as in the box score, and its turnovers include team turnovers (shot clock,
    five seconds), which ``team_turnovers`` counts.

    ``fouls`` leaves technical fouls out, as the box score does. A double foul, personal or technical, counts for both
    players and both teams.

    Ratings are points per 100 possessions, counted from the feed's ``possession_number``.

    All-Star games are left out. The NBA Cup final, which the league keeps out of its own totals, is counted.

    A missed heave at the end of a period is no one's attempt, as in the box score since 2025-26.
    A basket the feed calls a three counts as a two when the score rose by two.

    Args:
        pbp: Plays from :func:`sportsdataverse.nba.load_nba_pbp`, each game's in the order they came. The published
            plays are already cleaned, so nothing has to run first.
        summary_level: ``"season"`` for one row per team and season, or ``"game"`` for one per game.
        season_type: ``"regular"``, ``"postseason"`` or ``"both"``. The play-in games count only under ``"both"``.
        return_as_pandas: Return a pandas DataFrame instead of polars. Defaults to ``False``.

    Returns:
        One row per team, best net rating first. ``opponent_`` columns are the other side's; percentages are fractions.
        Game rows have ``game_id``, ``game_date``, ``season_type`` and the opponent in place of ``games``.

    Raises:
        ValueError: If a needed column is missing, or ``summary_level`` or ``season_type`` is not one of the above.

    Example:
        Season ratings::

            import polars as pl
            from sportsdataverse.nba import calculate_nba_team_stats, load_nba_pbp
            stats = calculate_nba_team_stats(load_nba_pbp([2025]))
            print(stats.select("team", "offensive_rating", "defensive_rating", "net_rating").head())

        One row per team and game::

            games = calculate_nba_team_stats(load_nba_pbp([2025]), summary_level="game")

        Best offensive rebounding teams (one line)::

            stats.sort("offensive_rebound_pct", descending=True).head()

        See Also:
            * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball in R
    """
    out = team_stats(pbp, NBA, summary_level=summary_level, season_type=season_type)
    return out.to_pandas() if return_as_pandas else out
