"""Women's college transfer moves and their team-strength impact.

Thin shim over :mod:`sportsdataverse.mbb.mbb_transfer_impact` with ``league="womens"``: the women's
box BPM, ratings and replacement level. The women's box score covers Division I from 2017, so moves
start in 2018.

Example:
    Quick start::

        from sportsdataverse.wbb import wbb_transfer_impact
        imp = wbb_transfer_impact(2026)
"""

from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse.mbb.mbb_transfer_impact import mbb_transfer_impact, mbb_transfer_moves

__all__ = ["wbb_transfer_impact", "wbb_transfer_moves"]


def wbb_transfer_moves(seasons: int | list[int], *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Women's Division I transfer moves, read from who played for whom in the box score.

    Delegates to :func:`sportsdataverse.mbb.mbb_transfer_impact.mbb_transfer_moves` with
    ``league="womens"``, which states the rule for a sat-out year and a first season. The box BPM
    weights behind ``talent_points`` were fitted on 2025-2026. LIU has its current team id, 112358,
    in every season.

    Args:
        seasons: Destination season(s), 2018 or later, named by the year they end (``2026`` is
            2025-26). Sit-outs are complete from 2021, when the whole four-season window is covered.
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per move side: ``season``, ``team_id``, ``player_id``, ``player``, ``direction``
        (``"in"`` or ``"out"``), ``prior_team_id``, ``prior_season``, ``prior_min``,
        ``prior_box_bpm`` and ``talent_points``. See the mbb core for the definitions.

    Raises:
        SeasonNotFoundError: If a season is 2017 or earlier.

    Example:
        Quick start::

            import polars as pl

            from sportsdataverse.wbb import wbb_transfer_moves

            moves = wbb_transfer_moves(2026)
            moves.filter(pl.col("direction") == "in").sort("talent_points", descending=True).head(10)

    See Also:
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    return mbb_transfer_moves(seasons, league="womens", return_as_pandas=return_as_pandas)


def wbb_transfer_impact(
    target_season: int | list[int], *, alpha: float = 1.0, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Women's net transfer talent and the projected change in team strength per team-season.

    Delegates to :func:`sportsdataverse.mbb.mbb_transfer_impact.mbb_transfer_impact` with
    ``league="womens"``; the method and its out-of-sample check are described there. The check covers
    only six women's seasons (2021-2026), and the box BPM weights behind the talent were fitted on
    2025-2026, so an earlier season's forecast carries later information.

    Args:
        target_season: Season (or list) to score, 2018 or later. 2018 has no earlier season to fit
            on, so its ``pred_em_delta`` is null.
        alpha: Ridge L2 penalty on the two slopes.
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per Division I (season, team_id): ``transfers_in``, ``transfers_out``,
        ``talent_in``, ``talent_out``, ``net_transfer_talent``, ``prior_adj_em`` and
        ``pred_em_delta``. See the mbb core for the definitions.

    Raises:
        SeasonNotFoundError: If a season is 2017 or earlier.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_transfer_impact
            imp = wbb_transfer_impact(2026)
            imp.sort("net_transfer_talent", descending=True).head(10)

    See Also:
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    return mbb_transfer_impact(target_season, league="womens", alpha=alpha, return_as_pandas=return_as_pandas)
