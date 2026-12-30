"""The shipped EP model at the next snap's state, with the clock the earlier play ended on.

A play's end value and the next snap's start value are the same state at two clocks: the run-off between
them is all that separates them. Scoring the snap at the earlier clock takes that run-off out, so a test can
ask for equality instead of a tolerance that has to grow each time the model's clock gradient does.
"""

import polars as pl

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.cfb.model_vars import ep_start_columns

#: xgboost float32
EXACT = 1e-4


def ep_at_clock(plays: pl.DataFrame, snap_id: int, seconds: float, yards_to_endzone: float | None = None) -> float:
    """EP of ``snap_id``'s start state (``id`` is Int64) with ``seconds`` left in the half.

    ``yards_to_endzone`` also moves the snap to the spot the earlier play ended on, where the feed's two differ.
    """
    clock, spot = ep_start_columns[:2]
    state = plays.filter(pl.col("id") == snap_id).select(ep_start_columns)
    assert state.height == 1, (snap_id, state.height)
    state = state.with_columns(pl.lit(seconds).cast(state.schema[clock]).alias(clock))
    if yards_to_endzone is not None:
        state = state.with_columns(pl.lit(yards_to_endzone).cast(state.schema[spot]).alias(spot))
    proc = object.__new__(CFBPlayProcess)
    return float(proc._CFBPlayProcess__score_ep(state)[0])
