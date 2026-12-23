"""The shared rim rule (:mod:`sportsdataverse._common.shot_rim`)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.shot_rim import (
    RIM_FT,
    is_placeholder,
    is_rim,
    is_unlocated,
    legacy_distance_ft,
    rim_distance_ft,
    shot_distance_ft,
)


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


def test_the_rim_reads_the_whole_foot_distance_where_it_settles_the_cut() -> None:
    shots = pl.DataFrame(
        {
            # a bad coordinate (8 ft behind) at a whole-foot 0; a 4 decided by the coordinates either way; a 5 at an
            # ESPN grid point 3.6 ft out; a 3 at a grid point 4.1 ft out; no whole-foot value
            "x_legacy": [0, 36, 41, 30, 20, 39],
            "y_legacy": [-80, 0, 0, 20, 40, 0],
            "shot_distance": [0, 4, 4, 5, 3, None],
        }
    )
    got = shots.select(is_rim(rim_distance_ft(shots.columns)).alias("rim"))["rim"].to_list()
    assert got == [True, True, False, False, True, True]
    no_coords = shots.select("shot_distance")
    assert no_coords.select(is_rim(rim_distance_ft(no_coords.columns)).alias("rim"))["rim"].to_list() == [
        True, False, False, False, True, False
    ]  # fmt: skip


def test_a_nan_coordinate_is_no_location() -> None:
    shots = pl.DataFrame({"x_legacy": [float("nan")], "y_legacy": [10.0], "shot_distance": [2]})
    assert shots.select(shot_distance_ft(shots.columns))["x_legacy"].to_list() == [2.0]


FIX = Path(__file__).resolve().parents[1] / "fixtures"


@pytest.mark.parametrize(("name", "placeholders"), [("nba_stats_shots_2010", 1543), ("wnba_stats_shots_2010", 944)])
def test_the_old_seasons_zero_zero_is_no_location(name: str, placeholders: int) -> None:
    """2009-10 NBA and 2010 WNBA games (the README of ``bb_shot_zones``): (0, 0) is a placeholder there."""
    shots = pl.read_parquet(FIX / "bb_shot_zones" / f"{name}.parquet")
    origin = shots.filter((pl.col("x_legacy") == 0) & (pl.col("y_legacy") == 0))
    marked = shots.filter(is_placeholder(shots.columns))
    assert marked.height == origin.height == placeholders
    # the whole-foot column reads 0 on every one, so it cannot tell them from a shot at the basket
    assert marked["shot_distance"].unique().to_list() == [0]
    # a rim type keeps 0 ft and stays a rim shot; the others have no distance and are not at the rim
    got = marked.select(
        "sub_type",
        unlocated=is_unlocated(marked.columns),
        ft=shot_distance_ft(marked.columns),
        rim_ft=rim_distance_ft(marked.columns),
        rim=is_rim(rim_distance_ft(marked.columns), pl.col("sub_type")),
    )
    other = got.filter(pl.col("sub_type").str.contains("(?i)dunk|layup|tip").not_())
    assert other.height == got["unlocated"].sum() == 1  # observed on each fixture
    assert other.select("ft", "rim_ft").null_count().row(0) == (1, 1)
    assert other["rim"].to_list() == [False]
    located = got.filter(pl.col("unlocated").not_())
    assert located["rim"].all() and located["ft"].unique().to_list() == [0.0]
    # every other attempt keeps the distance it had
    rest = shots.filter(is_placeholder(shots.columns).not_())
    assert rest.select(shot_distance_ft(rest.columns)).to_series().equals(rest.select(legacy_distance_ft()).to_series())


@pytest.mark.parametrize("name", ["nba_stats_shots_2010", "wnba_stats_shots_2010"])
def test_without_the_shot_type_a_placeholder_stays_at_the_rim(name: str) -> None:
    """95% or more of a season's placeholders are rim shots, so dropping them all would lose half the rim attempts."""
    shots = pl.read_parquet(FIX / "bb_shot_zones" / f"{name}.parquet").drop("sub_type")
    assert shots.select(is_unlocated(shots.columns).sum()).item() == 0
    three = shots.filter(is_placeholder(shots.columns)).with_columns(shot_value=pl.lit(3))
    assert three.select(is_unlocated(three.columns).all()).item()


def test_the_placeholder_seasons_are_read_from_the_stats_game_id() -> None:
    ids = {
        "0029600001": True,  # NBA 1996-97, the first
        "0020900001": True,  # NBA 2009-10, the last
        "0040900401": True,  # its playoffs
        "0021000001": False,  # NBA 2010-11: (0, 0) is a real spot
        "0022400001": False,
        "1029700001": True,  # WNBA 1997
        "1021000001": True,  # WNBA 2010, the last
        "1021100001": False,
        "2020900001": False,  # the G League was not measured
        "400585684": False,  # an ESPN game id
    }
    shots = pl.DataFrame({"game_id": list(ids), "x_legacy": [0] * len(ids), "y_legacy": [0] * len(ids)})
    want = list(ids.values())
    assert shots.select(is_placeholder(shots.columns)).to_series().to_list() == want
    number = shots.with_columns(pl.col("game_id").cast(pl.Int64))  # leading zeros lost
    assert number.select(is_placeholder(number.columns)).to_series().to_list() == want
    moved = shots.with_columns(x_legacy=pl.lit(1))
    assert not moved.select(is_placeholder(moved.columns)).to_series().any()
    assert shots.drop("game_id").select(is_placeholder(["x_legacy", "y_legacy"])).item() is False


def test_a_three_at_the_placeholder_is_not_at_the_rim() -> None:
    row = {"game_id": ["0020500001"], "x_legacy": [0], "y_legacy": [0], "shot_distance": [0], "sub_type": ["Tip Shot"]}
    two, three = (pl.DataFrame({**row, "shot_value": [v]}) for v in (2, 3))
    assert two.select(shot_distance_ft(two.columns)).item() == 0.0
    assert three.select(shot_distance_ft(three.columns)).item() is None


def test_the_distance_expressions_keep_one_output_name() -> None:
    shots = pl.DataFrame({"x_legacy": [30], "y_legacy": [40], "shot_distance": [5]})
    assert shots.select(shot_distance_ft(shots.columns)).columns == ["x_legacy"]
