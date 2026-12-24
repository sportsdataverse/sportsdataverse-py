"""One dtype for cfbfastR's ``id_play``, whichever way a season's file stores it."""

from __future__ import annotations

import polars as pl

from sportsdataverse._codegen_runtime import _cast_ids_int64


def _id_play_int64(df: pl.DataFrame, season: int) -> pl.DataFrame:
    """Cast one season's ``id_play`` (a double, or text) to ``Int64`` before the seasons are stacked.

    Args:
        df: one season of the ``cfbfastR_cfb_pbp`` release.
        season: the season, unused (the loader passes it to every season hook).

    Returns:
        The frame with ``id_play`` as ``Int64``. An id the file stored as a double keeps the double's rounding.
    """
    return _cast_ids_int64(df, ["id_play"])
