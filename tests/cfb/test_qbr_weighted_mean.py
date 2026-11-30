"""xQBR's leverage-weighted EPA means skip plays with no EPA, as cfbfastR's ``.qbr_weighted_mean`` does.

cfbfastR-cran-parity-audit 06 P1-7: dividing by every play's weight counted a play with no EPA
as an EPA of 0. On the 132 offline fixture games no passer has such a play, so the served
``advBoxScore["pass"]`` features are unchanged and these tests pin the helper itself.
"""

from __future__ import annotations

import math

import polars as pl

from sportsdataverse.cfb.cfb_pbp import _qbr_weighted_mean


def test_a_play_with_no_epa_leaves_the_denominator():
    df = pl.DataFrame({"x": [-0.5, None, 1.0], "w": [0.6, 1.0, 0.9]})
    got = df.select(m=_qbr_weighted_mean("x", "w"))["m"][0]
    assert math.isclose(got, (-0.5 * 0.6 + 1.0 * 0.9) / (0.6 + 0.9))


def test_per_group_as_the_pipeline_aggregates():
    # The pipeline calls it inside group_by().agg(). A group whose plays all lack EPA was 0.0
    # (weights stayed in the denominator) and is now 0/0 = NaN, the missing value the QBR
    # booster routes down its own branch; _fill_missing's fill_null leaves NaN alone.
    df = pl.DataFrame({"qb": ["a", "a", "b", "b"], "x": [None, None, 2.0, None], "w": [1.0, 0.9, 0.6, 1.0]})
    got = dict(df.group_by("qb").agg(m=_qbr_weighted_mean("x", "w")).iter_rows())
    assert math.isnan(got["a"])
    assert got["b"] == 2.0
