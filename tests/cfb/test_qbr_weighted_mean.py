"""xQBR's leverage-weighted EPA means skip plays with no EPA, as cfbfastR's ``.qbr_weighted_mean`` does.

cfbfastR-cran-parity-audit 06 P1-7: dividing by every play's weight counted a play with no EPA
as an EPA of 0. Game 262940151 (tests/cfb/fixtures) carries one such Cedrick Dorsey rush; the
old mean halved his qbr_epa and rush_epa.
"""

from __future__ import annotations

import math

import polars as pl

from sportsdataverse.cfb.cfb_pbp import _qbr_weighted_mean


def test_a_play_with_no_epa_leaves_the_denominator():
    df = pl.DataFrame({"x": [-0.5, None, 1.0], "w": [0.6, 1.0, 0.9]})
    got = df.select(m=_qbr_weighted_mean("x", "w"))["m"][0]
    assert math.isclose(got, (-0.5 * 0.6 + 1.0 * 0.9) / (0.6 + 0.9))


def test_no_play_with_both_is_nan_for_the_booster():
    # 0/0 stays NaN: the QBR booster routes a missing component down its own branch.
    df = pl.DataFrame({"x": [None, 2.0], "w": [1.0, None]}, schema={"x": pl.Float64, "w": pl.Float64})
    assert math.isnan(df.select(m=_qbr_weighted_mean("x", "w"))["m"][0])
