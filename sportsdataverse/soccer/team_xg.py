"""Expected goals of a soccer team from its box score, for leagues without shot locations.

The rule behind the weights, and how close they come to expected goals made from shot locations, is in
``docs/docs/architecture/soccer-team-xg.md``. ``tools/fit_soccer_team_xg.py`` fits them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = ["soccer_team_xg"]

# tools/fit_soccer_team_xg.py, on 2022-23 and 2023-24 of the five big European leagues.
SHOT_XG: float = 0.0991
PENALTY_XG: float = 0.7876


def soccer_team_xg(team_stats: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Estimate each team's expected goals from its box score.

    For leagues that publish no shot locations. Every shot counts 0.0991 goals and every penalty kick 0.7876, so the
    number says how much a side shot, not how good its chances were. Shots on target are left out on purpose: counting
    them more made the estimate worse in all three American leagues it was tested on. Own goals are never included.
    Where a league has expected goals from shot locations (American Soccer Analysis for the American leagues), use
    those: a match here is off by about 0.4 goals a team.

    Args:
        team_stats: The ``team_stats`` frame of ``espn_soccer_summary``, one row per team. Several matches may be
            stacked when a ``game_id`` column tells them apart.
        return_as_pandas: Return pandas instead of polars.

    Returns:
        ``team_stats`` with ``team_xg`` added. It is null when the match has no box score, which ESPN sends as zeros
        for both teams, or when a count is missing.

    Example:
        One match of a league without shot locations::

            from sportsdataverse.soccer import espn_soccer_summary, soccer_team_xg
            stats = espn_soccer_summary("usa.usl.l1", 723387)["team_stats"]
            print(soccer_team_xg(stats).select("team_name", "team_xg"))

    See Also:
        * :func:`~sportsdataverse.soccer.asa.asa_games_xgoals` -- expected goals from shot locations, American leagues
    """
    shots, penalties = (
        (pl.col(c) if c in team_stats.columns else pl.lit(None)).cast(pl.Float64, strict=False)
        for c in ("total_shots", "penalty_kick_shots")
    )
    total = shots.sum()
    played = (total.over("game_id") if "game_id" in team_stats.columns else total) > 0
    xg = SHOT_XG * pl.max_horizontal(shots - penalties, pl.lit(0.0)) + PENALTY_XG * penalties
    out = team_stats.with_columns(team_xg=pl.when(played & shots.is_not_null()).then(xg))
    return _as_pandas(out) if return_as_pandas else out
