"""One dtype per column for cfbfastR's plays, whichever way a season's file stores it."""

from __future__ import annotations

import polars as pl

from sportsdataverse._codegen_runtime import _cast_ids_int32, _cast_ids_int64

# doubles in 2021, 2022, 2025 and 2026, Int32 in the other files; every value is whole
_TIMEOUTS = ["pos_team_timeouts", "def_pos_team_timeouts", "offense_timeouts", "defense_timeouts"]


def _id_play_int64(df: pl.DataFrame, _season: int) -> pl.DataFrame:
    """Cast one season's ``id_play`` to ``Int64`` and its timeouts to ``Int32`` before the seasons are stacked.

    Args:
        df: one season of the ``cfbfastR_cfb_pbp`` release.
        _season: unused (the loader passes it to every season hook).

    Returns:
        The frame with ``id_play`` as ``Int64`` and the four timeout counts as ``Int32``. An id the file stored as a
        double keeps the double's rounding; a column with a value that is not whole is left as it is.
    """
    return _cast_ids_int32(_cast_ids_int64(df, ["id_play"]), _TIMEOUTS)
