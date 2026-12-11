import polars as pl

from sportsdataverse.mlb.mlb_fielding_oaa import bip_trajectory_features, catch_prob_surface, mlb_fielding_oaa


def _bip():
    return pl.DataFrame(
        {
            "hc_x": [125.42, 125.42],
            "hc_y": [100.0, 100.0],
            "hit_distance_sc": [330.0, 330.0],
            "launch_angle": [25.0, 25.0],
            "launch_speed": [95.0, 95.0],
            "hit_location": [8, 8],
            "events": ["field_out", "single"],
            "player_name": ["x", "y"],
            "fielder_8": [10, 10],
        }
    )


def test_spray_center_zero_and_surface_rate():
    f = bip_trajectory_features(_bip())
    assert abs(f["spray_angle"][0]) < 1e-6
    s = catch_prob_surface(_bip(), alpha=2.0)
    assert s.height == 1
    row = s.row(0, named=True)
    assert abs(row["p_catch"] - 0.5) < 1e-9


def test_surface_empty_input():
    s = catch_prob_surface(pl.DataFrame(schema={"hc_x": pl.Float64}))
    assert s.height == 0
    assert set(s.columns) == {"position", "dist_b", "spray_b", "la_bin", "p_catch", "n"}


def _oaa_frame():
    # position 8, one bin: fielder 10 converts all 4 into outs (above the
    # bin's shared 50% baseline); fielder 20 converts none (below it).
    n = 4
    return pl.DataFrame(
        {
            "hc_x": [125.42] * (n * 2),
            "hc_y": [100.0] * (n * 2),
            "hit_distance_sc": [330.0] * (n * 2),
            "launch_angle": [25.0] * (n * 2),
            "launch_speed": [95.0] * (n * 2),
            "hit_location": [8] * (n * 2),
            "events": (["field_out"] * n) + (["single"] * n),
            "fielder_8": ([10] * n) + ([20] * n),
            "game_type": ["R"] * (n * 2),
        }
    )


def test_oaa_ordering_and_schema():
    out = mlb_fielding_oaa(_oaa_frame())
    assert out.schema["fielder_id"] == pl.Utf8
    assert set(out.columns) == {"fielder_id", "position", "opportunities", "oaa"}
    f10 = out.filter(pl.col("fielder_id") == "10").row(0, named=True)
    f20 = out.filter(pl.col("fielder_id") == "20").row(0, named=True)
    assert f10["opportunities"] == 4 and f20["opportunities"] == 4
    assert f10["oaa"] > 0 > f20["oaa"]


def test_oaa_empty_input_returns_schema():
    out = mlb_fielding_oaa(pl.DataFrame(schema={"hc_x": pl.Float64}))
    assert out.height == 0
    assert set(out.columns) == {"fielder_id", "position", "opportunities", "oaa"}


def test_oaa_return_as_pandas():
    import pandas as pd

    out = mlb_fielding_oaa(_oaa_frame(), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)


def test_by_direction_splits_partition_the_undirected_oaa():
    """The in/back/lateral split re-groups the SAME scored balls in play and
    never re-fits, so each fielder-position's three rows must sum exactly to
    its undirected OAA (and opportunities). A split that re-fit per direction
    — the tempting implementation — would not satisfy this."""
    import numpy as np

    rng = np.random.default_rng(0)
    n = 400
    bip = pl.DataFrame(
        {
            "hc_x": rng.normal(125, 40, n),
            "hc_y": rng.normal(120, 40, n),
            "hit_distance_sc": rng.normal(300, 60, n),
            "launch_angle": rng.normal(25, 12, n),
            "launch_speed": rng.normal(90, 12, n),
            "hit_location": rng.choice([7, 8, 9], n),
            "events": rng.choice(["field_out", "single"], n),
            "fielder_7": rng.integers(1, 6, n),
            "fielder_8": rng.integers(1, 6, n),
            "fielder_9": rng.integers(1, 6, n),
            "game_type": ["R"] * n,
        }
    )
    plain = mlb_fielding_oaa(bip)
    split = mlb_fielding_oaa(bip, by_direction=True)

    assert set(split["direction"].unique().to_list()) <= {"in", "back", "lateral"}
    joined = (
        split.group_by(["fielder_id", "position"])
        .agg(pl.col("oaa").sum().alias("split_oaa"), pl.col("opportunities").sum().alias("split_opps"))
        .join(plain, on=["fielder_id", "position"], how="inner")
    )
    assert joined.height == plain.height  # every fielder-position survives the split
    assert float((joined["split_oaa"] - joined["oaa"]).abs().max()) < 1e-9
    assert int((joined["split_opps"] - joined["opportunities"]).abs().max()) == 0
