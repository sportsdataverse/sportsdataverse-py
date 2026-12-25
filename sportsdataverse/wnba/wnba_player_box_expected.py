"""WNBA per-36 box rates, the ranked season table and the usage-adjusted box expectation:
``wnba.player_season_box_rates`` / ``wnba.player_season_ranks`` / ``wnba.player_game_expected_box``.

Thin wrappers over :mod:`sportsdataverse._common.player_box_expected` on the ESPN
``load_wnba_player_boxscore`` release.
"""

from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse._common.player_box_expected import league_player_box_expected

__all__ = ["wnba_player_game_expected_box", "wnba_player_season_box_rates", "wnba_player_season_ranks"]


def wnba_player_season_box_rates(
    seasons: int | list[int], *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """WNBA per-36 points, rebounds and assists per player-season, ranked, with the season usage.

    Over the regular season (a playoff or play-in game is measured against it; an All-Star weekend game and the Commissioner's Cup final are left out), from ESPN's player box. ``pts_per36`` / ``reb_per36`` /
    ``ast_per36`` are 36 x the total / minutes, each with ``_n`` (the minutes) and
    ``_rank`` / ``_pct`` among the season's players whose minutes reach the rate's gate (the
    minutes at which it is half signal on odd / even games). ``usg_pct`` is the season usage
    (FGA + 0.44 FTA + TOV over the team's while on the floor), not ranked.

    Args:
        seasons: A season or list of seasons, named by the year it ends (2025 is the 2025 season).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, athlete_id)`` (the ESPN id): ``team_id`` (his last game's team),
        ``games``, ``minutes``, ``pts`` / ``reb`` / ``ast``, ``usg_pct`` with
        ``usg_pct_n``, and the three per-36 rates with ``_n`` / ``_rank`` / ``_pct``. A season
        without a release returns that schema with zero rows.

    Example:
        Quick start::

            from sportsdataverse.wnba.wnba_player_box_expected import wnba_player_season_box_rates
            rates = wnba_player_season_box_rates(2025)
            rates.sort("pts_per36_rank").select("athlete_id", "minutes", "pts_per36", "pts_per36_pct").head()

        See Also:
            * `wehoop`_ -- the R companion for WNBA and women's college basketball

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    out = league_player_box_expected("wnba", seasons)["player_season_box_rates"]
    return out.to_pandas() if return_as_pandas else out


def wnba_player_game_expected_box(
    seasons: int | list[int], *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """WNBA points, rebounds and assists per player-game against his season, per minute and usage-adjusted.

    For every played player-game: ``<s>_base`` is his season per-minute rate times the game's
    minutes; ``<s>_exp`` scales that by the game's usage and minutes against his season's
    (a Poisson model fitted on earlier seasons, scored on later held-out ones). Both use the
    season without this game (over the regular season (a playoff or play-in game is measured against it)), so a game is never in its own baseline.
    ``<s>_exp`` is null before the model's first held-out season and where a usage is unknown.
    An All-Star weekend game or the Commissioner's Cup final (ESPN files both as regular-season games) has no row.

    Args:
        seasons: A season or list of seasons, named by the year it ends (2025 is the 2025 season).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(game_id, athlete_id)``: ``season``, ``season_type``, ``team_id``,
        ``minutes``, ``usg_pct``, ``pts`` / ``reb`` / ``ast``, the season-without-the-game
        ``rate_games`` / ``rate_minutes`` / ``rate_usg_pct``, and ``pts_base`` / ``reb_base`` /
        ``ast_base`` / ``pts_exp`` / ``reb_exp`` / ``ast_exp``. A season without a release returns
        that schema with zero rows.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.wnba.wnba_player_box_expected import wnba_player_game_expected_box
            games = wnba_player_game_expected_box(2025)
            games.with_columns((pl.col("pts") - pl.col("pts_exp")).alias("pts_vs_exp")).sort("pts_vs_exp").tail()

        See Also:
            * `wehoop`_ -- the R companion for WNBA and women's college basketball

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    out = league_player_box_expected("wnba", seasons)["player_game_expected_box"]
    return out.to_pandas() if return_as_pandas else out


def wnba_player_season_ranks(
    seasons: int | list[int], *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """WNBA player leaderboards: per-game, per-36 and shooting rates ranked over a minutes minimum.

    One row per player over every regular-season game (the All-Star game and the Commissioner's Cup final are left out),
    from ESPN's player box. A player is ``qualified`` with a quarter of the 40 minutes a game of a
    full team-season to date (``min_minutes``: 440 minutes in a finished 44-game season). Only
    qualified players are ranked, and each rate also needs its own sample: the games, minutes or attempts at
    which it is half signal on odd / even games. ``fg3_pct`` never reaches that within a season, so it
    is given without a rank.

    Args:
        seasons: A season or list of seasons, named by the year it ends (2025 is the 2025 season).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, athlete_id)`` (the ESPN id): ``team_id`` (the last game's team),
        ``games``, ``minutes``, ``min_minutes``, ``qualified``, then per game (``_pg``) minutes,
        points, rebounds, assists, steals, blocks, turnovers and threes made, the same per 36 minutes
        (``_per36``), ``fg_pct`` / ``fg3_pct`` / ``ft_pct`` / ``efg_pct`` / ``ts_pct`` as fractions and
        ``usg_pct`` in percent, each with ``_n`` (its games, minutes or attempts), ``_rank`` (1 is
        best; fewest for turnovers) and ``_pct``. A season without a release returns that schema with
        zero rows.

    Example:
        Quick start::

            from sportsdataverse.wnba.wnba_player_box_expected import wnba_player_season_ranks
            ranks = wnba_player_season_ranks(2026)
            ranks.sort("pts_pg_rank").select("athlete_id", "games", "pts_pg", "pts_pg_rank").head(10)

        See Also:
            * `wehoop`_ -- the R companion for WNBA and women's college basketball

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    out = league_player_box_expected("wnba", seasons)["player_season_ranks"]
    return out.to_pandas() if return_as_pandas else out
