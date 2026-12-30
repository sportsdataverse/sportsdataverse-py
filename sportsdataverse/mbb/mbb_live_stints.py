"""Live lineups for college basketball: who is on the floor and for how long, from ESPN's play-by-play.

``mbb_live_stints`` (and :func:`~sportsdataverse.wbb.wbb_live_stints.wbb_live_stints`) works during a game, about 45
seconds behind the floor, and on finished games since February 2025. :func:`~sportsdataverse.mbb.mbb_game_stints.mbb_game_stints`
is the table for finished games before that: it reads stats.ncaa.org, which lists a game only once it is over.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._common.live_stints import live_stints

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["mbb_live_stints"]


@overload
def mbb_live_stints(
    plays: pl.DataFrame, player_box: pl.DataFrame, *, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...
@overload
def mbb_live_stints(
    plays: pl.DataFrame, player_box: pl.DataFrame, *, return_as_pandas: Literal[True]
) -> pd.DataFrame: ...
def mbb_live_stints(
    plays: pl.DataFrame, player_box: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Every player's stretches on the floor so far in a men's college game, from ESPN's plays.

    The box marks five starters a side, and ESPN's plays list each substitution since. ESPN adds and rewrites rows
    during a game, so call this again on each new read: it works the whole game out from the start. A stretch in which
    a side does not have exactly five on the floor is left out for that side, never guessed: about 0.8% of the clock over
    600 games of 2025-26, where a player's minutes were within one of the box's 98% of the time.

    Args:
        plays: The game's plays (:func:`~sportsdataverse.mbb.mbb_play_by_play.helper_mbb_play_by_play`), or
            :func:`~sportsdataverse.mbb.mbb_loaders.load_mbb_pbp` rows of any number of games.
        player_box: The same games' player box, for the starters:
            :func:`~sportsdataverse.mbb.mbb_player_box.helper_mbb_player_box` with ``allow_partial=True`` during a game
            (without it an unfinished box has no rows), or
            :func:`~sportsdataverse.mbb.mbb_loaders.load_mbb_player_boxscore`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per player and stint, sorted by game, team, player and stint: ``season``, ``game_id``, ``team_id``,
        ``opp_team_id``, ``athlete_id``, ``stint_number``, ``period``, ``clock_in`` and ``clock_out`` (seconds left in
        the period), ``seconds``, ``minutes``, ``pts``, ``opp_pts``, ``plus_minus`` and ``on_floor`` (the player is on
        now; false once the game has ended). A free throw counts for the five on the floor at its foul. No rows for a
        game without five marked starters on both sides, or whose plays list no substitution by the second half (most
        games before February 2025). A player ESPN gives no name or id (one or two games in a hundred, nearly always on a
        team outside Division I) has no rows either; his teammates keep theirs.

    Raises:
        polars.exceptions.ColumnNotFoundError: If either frame lacks a column the walk reads.

    Example:
        Who is on the floor in a live game::

            import polars as pl
            from sportsdataverse.mbb import (
                espn_mbb_pbp, helper_mbb_play_by_play, helper_mbb_player_box, mbb_live_stints,
            )
            game = espn_mbb_pbp(401911260, return_parsed=False)
            stints = mbb_live_stints(helper_mbb_play_by_play(game), helper_mbb_player_box(game, allow_partial=True))
            stints.filter(pl.col("on_floor") == True).select("team_id", "athlete_id", "seconds", "plus_minus")

        Minutes and plus-minus so far::

            stints.group_by("team_id", "athlete_id").agg(pl.col("minutes", "plus_minus").sum())

        See Also:
            * `hoopR`_ -- men's basketball in R

        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    out = live_stints(plays, player_box, regulation_periods=2)
    return _as_pandas(out) if return_as_pandas else out
