"""NFL game excitement: Game on Paper's GEI, lead changes and the biggest swing, ranked within the season.

Binds the football side of :mod:`sportsdataverse.cfb.cfb_game_excitement` (the method is documented
there) to the NFL's ESPN-processed play frame: ``NFLPlayProcess`` output and the ``espn_nfl_pbp``
release, which share the college frame's columns.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse.cfb.cfb_game_excitement import _football_game_excitement

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nfl_game_excitement"]


def nfl_game_excitement(pbp: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Every NFL game's excitement index, lead changes and biggest swing, ranked within its season.

    Args:
        pbp: The ESPN-processed plays of one or many games: the ``espn_nfl_pbp`` release or a live game's
            ``NFLPlayProcess.plays_frame`` (set by ``run_processing_pipeline()``), with the columns
            :func:`~sportsdataverse.cfb.cfb_game_excitement.cfb_game_excitement` lists. Where the frame has
            no ``homeFinalScore`` / ``awayFinalScore`` (the release has none), a completed game must reach the
            fourth quarter.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        The frame :func:`~sportsdataverse.cfb.cfb_game_excitement.cfb_game_excitement` returns: one row per
        game with ``gei``, ``lead_changes``, ``max_swing_pts``, ``completed``, the season ranks
        (``gei_rank``, ``gei_pct``, ``gei_n``) and the comeback low. A tie's last play goes to 0.5 and its
        winner columns are null.

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``pbp`` lacks a required column.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nfl.nfl_game_excitement import nfl_game_excitement
            url = (
                "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
                "espn_nfl_pbp/play_by_play_2025.parquet"
            )
            gei = nfl_game_excitement(pl.read_parquet(url, use_pyarrow=True))

        The season's best games::

            gei.sort("gei_rank", nulls_last=True).head(10)

        See Also:
            * `nflfastR`_ -- the R companion for NFL play-by-play
            * `nflverse`_ -- the NFL data ecosystem

        .. _nflfastR: https://www.nflfastr.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    out = _football_game_excitement(pbp)
    return _pandas_ids(out) if return_as_pandas else out
