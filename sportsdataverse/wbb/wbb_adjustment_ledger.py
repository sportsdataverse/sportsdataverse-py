"""Women's college basketball opponent-adjustment ledger.

Thin shim over :mod:`sportsdataverse.mbb.mbb_adjustment_ledger` with
``league="womens"`` (the WBB schedule / box releases and the women's home-court
constant). Callers of the frame-level engine
:func:`sportsdataverse.mbb.mbb_adjustment_ledger.adjustment_ledger` pass ``league="womens"``.

Example:
    Quick start::

        from sportsdataverse.wbb.wbb_adjustment_ledger import wbb_adjustment_ledger
        ledger = wbb_adjustment_ledger(2025)
"""

from __future__ import annotations

from typing import Union

import pandas as pd
import polars as pl

from sportsdataverse.mbb.mbb_adjustment_ledger import mbb_adjustment_ledger

# Only the league-bound entry point: the frame-level engine (adjustment_ledger) defaults to the
# men's home-court constant, so WBB callers of it pass league="womens" from the mbb module.
__all__ = ["wbb_adjustment_ledger"]


def wbb_adjustment_ledger(
    seasons: Union[int, list[int]],
    *,
    loo: bool = True,
    main_group: bool = False,
    team_names: bool = False,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Women's per-(game, team) adjustment ledger: each game's term in the season AdjEM.

    Delegates to :func:`sportsdataverse.mbb.mbb_adjustment_ledger.mbb_adjustment_ledger`
    with ``league="womens"``.

    Args:
        seasons: A season (e.g. ``2025`` = 2024-25) or list of seasons.
        loo: Fill ``loo_influence``.
        main_group: Rate only each season's main schedule group (2020 raises without it).
        team_names: Append the display names ``team`` and ``opponent``.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per (season, game_id, team_id) in
        :data:`~sportsdataverse.mbb.mbb_adjustment_ledger.LEDGER_SCHEMA`, plus
        ``team`` and ``opponent`` with ``team_names=True``.

    Example:
        Quick start::

            from sportsdataverse.wbb.wbb_adjustment_ledger import wbb_adjustment_ledger
            wbb_adjustment_ledger(2025).sort("loo_influence").head()
    """
    return mbb_adjustment_ledger(
        seasons,
        league="womens",
        loo=loo,
        main_group=main_group,
        team_names=team_names,
        return_as_pandas=return_as_pandas,
    )
