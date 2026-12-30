"""Tests for per-pitcher GMM pitch reclassification (model ⑤)."""

from __future__ import annotations

import numpy as np
import polars as pl

from sportsdataverse.mlb.mlb_pitch_classify import mlb_pitch_classify
from sportsdataverse.mlb.mlb_pitch_features import pitch_features

#: Task 6.2 gate: observed agreement on the real held-out 2024 population
#: (37,242 of 38,874 pitches at reclass_confidence >= 0.8): 0.924. Includes
#: low-volume-pitcher and null-feature passthrough rows (which trivially
#: agree with the original Savant label by construction) alongside genuinely
#: clustered rows -- documented, not hidden; floor kept at the plan's 0.85.
AGREEMENT_FLOOR = 0.85


def test_reclassification_agreement_on_real_fixture():
    fixture = pl.read_parquet("tests/fixtures/mlb_pitching/pitcher_holdout_season_2024.parquet")
    feats = pitch_features(fixture)
    out = mlb_pitch_classify(feats, seed=0)
    confident = out.filter(pl.col("reclass_confidence") >= 0.8)
    assert confident.height > 0
    agreement = (confident["pitch_type_reclass"] == confident["pitch_type"]).mean()
    assert agreement >= AGREEMENT_FLOOR


def test_two_clusters_split():
    rng = np.random.default_rng(0)
    n = 60
    velo_z = np.r_[rng.normal(2, 0.2, n), rng.normal(-2, 0.2, n)]
    spin_z = np.r_[rng.normal(2, 0.2, n), rng.normal(-2, 0.2, n)]
    pfx_x_z = np.r_[np.full(n, 2.0), np.full(n, -2.0)]
    pfx_z_z = np.r_[np.full(n, 2.0), np.full(n, -2.0)]
    df = pl.DataFrame(
        {
            "pitcher": [1] * (2 * n),
            "pitch_type": ["FF"] * (2 * n),
            "velo_z": velo_z,
            "spin_z": spin_z,
            "pfx_x_z": pfx_x_z,
            "pfx_z_z": pfx_z_z,
        }
    )
    out = mlb_pitch_classify(df, seed=0)
    assert out["pitch_type_reclass"].n_unique() == 2
    assert out.filter(pl.col("reclass_confidence") >= 0.8).height >= n


def test_low_volume_pitcher_passes_through_unchanged():
    df = pl.DataFrame(
        {
            "pitcher": [1] * 10,
            "pitch_type": ["FF"] * 5 + ["SL"] * 5,
            "velo_z": [1.0] * 5 + [-1.0] * 5,
            "spin_z": [1.0] * 5 + [-1.0] * 5,
            "pfx_x_z": [1.0] * 5 + [-1.0] * 5,
            "pfx_z_z": [1.0] * 5 + [-1.0] * 5,
        }
    )
    out = mlb_pitch_classify(df, seed=0)
    assert out["pitch_type_reclass"].to_list() == out["pitch_type"].to_list()
    assert (out["reclass_confidence"] == 1.0).all()


def test_empty_input():
    out = mlb_pitch_classify(pl.DataFrame())
    assert out.height == 0
    assert "pitch_type_reclass" in out.columns


def test_reproducible_with_fixed_seed():
    rng = np.random.default_rng(1)
    n = 40
    df = pl.DataFrame(
        {
            "pitcher": [2] * (2 * n),
            "pitch_type": ["FF"] * (2 * n),
            "velo_z": np.r_[rng.normal(2, 0.2, n), rng.normal(-2, 0.2, n)],
            "spin_z": np.r_[rng.normal(2, 0.2, n), rng.normal(-2, 0.2, n)],
            "pfx_x_z": np.r_[np.full(n, 2.0), np.full(n, -2.0)],
            "pfx_z_z": np.r_[np.full(n, 2.0), np.full(n, -2.0)],
        }
    )
    out1 = mlb_pitch_classify(df, seed=0)
    out2 = mlb_pitch_classify(df, seed=0)
    assert out1["pitch_type_reclass"].to_list() == out2["pitch_type_reclass"].to_list()


def test_nonfinite_features_and_unknown_pitchers_preserve_rows():
    source = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet")
    group = pitch_features(source).filter(pl.col("pitcher") == 607074)
    assert group.height >= 30
    partial = group.with_columns(
        pl.when(pl.int_range(pl.len()) < 2).then(float("nan")).otherwise(pl.col("spin_z")).alias("spin_z")
    )
    unknown = group.with_columns(pl.lit(None, dtype=group.schema["pitcher"]).alias("pitcher"))
    classified = mlb_pitch_classify(pl.concat([partial, unknown]))
    assert classified.height == 2 * group.height
    assert classified.tail(group.height)["pitch_type_reclass"].equals(group["pitch_type"])
    assert classified.tail(group.height)["reclass_confidence"].min() == 1
    for missing in (float("nan"), float("inf")):
        bad_id = group.with_columns(pl.lit(missing).alias("pitcher"))
        kept = mlb_pitch_classify(bad_id)
        assert kept["pitch_type_reclass"].equals(group["pitch_type"])
        assert kept["reclass_confidence"].min() == 1
