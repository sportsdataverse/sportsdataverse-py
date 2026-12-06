"""The shared rim rule (:mod:`sportsdataverse._common.shot_rim`)."""

from __future__ import annotations

import polars as pl

from sportsdataverse._common.shot_rim import RIM_FT, is_rim, legacy_distance_ft, shot_distance_ft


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


def test_the_distance_falls_back_to_the_whole_foot_column_and_skips_a_missing_source() -> None:
    shots = pl.DataFrame({"x_legacy": [36, None, None], "y_legacy": [0, None, None], "shot_distance": [4, 3, None]})
    # 3.6 ft from the coordinates (the feed's 4); 3 from the column; neither
    assert shots.select(shot_distance_ft(shots.columns))["x_legacy"].to_list() == [3.6, 3.0, None]
    assert shots.select(is_rim(shot_distance_ft(shots.columns)))["x_legacy"].to_list() == [True, True, False]
    only = shots.select("shot_distance")
    assert only.select(shot_distance_ft(only.columns))["shot_distance"].to_list() == [4.0, 3.0, None]
    assert pl.DataFrame({"a": [1]}).select(shot_distance_ft(["a"]))["literal"].to_list() == [None]


def test_a_type_column_of_nulls_or_finger_rolls() -> None:
    # an all-null type column has the Null dtype; a finger roll is at the rim without the word layup
    shots = pl.DataFrame({"d": [1.0, None, None], "t": [None, None, None]})
    assert shots.select(is_rim(pl.col("d"), pl.col("t")))["d"].to_list() == [True, False, False]
    rolls = pl.DataFrame(
        {"d": [None, None], "t": ["Driving Finger Roll Shot", "Fingerroll"]}, schema_overrides={"d": pl.Float64}
    )
    assert rolls.select(is_rim(pl.col("d"), pl.col("t")))["d"].to_list() == [True, True]
