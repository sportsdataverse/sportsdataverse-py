"""The shared rim rule (:mod:`sportsdataverse._common.shot_rim`)."""

from __future__ import annotations

import polars as pl

from sportsdataverse._common.shot_rim import RIM_FT, is_rim, legacy_distance_ft


def test_a_located_shot_is_at_the_rim_under_4_ft_whatever_its_type() -> None:
    shots = pl.DataFrame(
        {
            "x_legacy": [0, 39, 40, 25, -37, 200, None, None, None, None, None],
            "y_legacy": [0, 0, 0, 25, 10, 0, None, None, None, None, None],
            "sub_type": [
                "Jump Shot", "Jump Shot", "Driving Layup Shot", "Hook Shot", "Dunk", "Tip Layup Shot",
                "Putback Dunk", "Tip In", "Hook Shot", "Pullup Jump shot", None,
            ],
            "paint": [False, False, False, False, False, False, False, False, True, True, True],
        }
    )  # fmt: skip
    got = shots.select(is_rim(legacy_distance_ft(), pl.col("sub_type"), pl.col("paint")))["x_legacy"].to_list()
    # 0 ft, 3.9 ft, 4.0 ft, 3.54 ft, 3.82 ft, 20 ft; then no location: a dunk, a tip-in, a hook in the paint, a
    # jumper, and a shot with no type
    assert got == [True, True, False, True, True, False, True, True, True, False, False]
    assert RIM_FT == 4.0


def test_with_no_location_a_hook_needs_the_paint_and_no_type_is_no_rim() -> None:
    shots = pl.DataFrame({"d": [None, None], "t": ["Hook Shot", "LAYUP"]}, schema={"d": pl.Float64, "t": pl.Utf8})
    assert shots.select(is_rim(pl.col("d"), pl.col("t")))["d"].to_list() == [False, True]
    assert shots.select(is_rim(pl.col("d")))["d"].to_list() == [False, False]
