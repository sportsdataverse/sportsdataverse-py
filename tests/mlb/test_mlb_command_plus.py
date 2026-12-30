"""Tests for Command+/Location+ (model ②) — bundled xgboost location-value model."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mlb.mlb_command_plus import COMMAND_FEATURES, mlb_command_plus
from sportsdataverse.mlb.mlb_pitch_features import pitch_features


def test_command_features_has_no_raw_physics():
    for banned in ("release_speed", "release_spin_rate", "pfx_x", "pfx_z", "velo_z", "spin_z"):
        assert banned not in COMMAND_FEATURES
    assert "plate_z_norm" in COMMAND_FEATURES


def test_mlb_command_plus_on_real_fixture_schema():
    fixture = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet")
    feats = pitch_features(fixture)
    out = mlb_command_plus(feats, level="pitch")
    assert set(["pitcher", "pitch_type", "location_rv_hat", "command_plus"]).issubset(out.columns)
    assert out.height > 0


def test_mlb_command_plus_pitcher_level():
    fixture = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet").head(500)
    feats = pitch_features(fixture)
    out = mlb_command_plus(feats, level="pitcher")
    assert set(["pitcher", "location_rv_hat", "command_plus"]).issubset(out.columns)
    assert out["pitcher"].n_unique() == out.height


def test_mlb_command_plus_return_as_pandas():
    fixture = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet").head(200)
    feats = pitch_features(fixture)
    out = mlb_command_plus(feats, return_as_pandas=True)
    assert type(out).__name__ == "DataFrame"


def test_mlb_command_plus_empty_input():
    empty = mlb_command_plus(pl.DataFrame())
    assert empty.height == 0
    assert "command_plus" in empty.columns


def test_mlb_command_plus_empty_pitcher_level():
    empty = mlb_command_plus(pl.DataFrame(), level="pitcher")
    assert empty.height == 0
    assert "command_plus" in empty.columns
    assert "pitch_type" not in empty.columns


def test_command_loader_checks_the_model_before_scoring(tmp_path):
    from xgboost import Booster, DMatrix

    from sportsdataverse.mlb.mlb_command_plus import (
        COMMAND_PLUS_ARTIFACT,
        _encode_categoricals,
        _load_command_booster,
        _model_feature_names,
    )

    pitches = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet")
    features = _encode_categoricals(pitch_features(pitches))
    names = _model_feature_names()
    matrix = DMatrix(features.select(names).drop_nulls().to_numpy(), feature_names=names)
    bundled = _load_command_booster()
    explicit = _load_command_booster(str(Path("sportsdataverse/mlb/models")))
    np.testing.assert_array_equal(explicit.predict(matrix), bundled.predict(matrix))

    # Keep all trained coefficients, but label the recorded features in the wrong order.
    mislabeled = Booster(model_file=Path("sportsdataverse/mlb/models") / COMMAND_PLUS_ARTIFACT)
    mislabeled.feature_names = names[::-1]
    mislabeled.save_model(tmp_path / COMMAND_PLUS_ARTIFACT)
    with pytest.raises(ValueError, match="features"):
        _load_command_booster(str(tmp_path))


def test_command_codes_are_invariant_to_source_row_order():
    from sportsdataverse.mlb.mlb_command_plus import _encode_categoricals

    pitches = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet").select(
        "pitch_type", "stand", "p_throws"
    )
    encoded = _encode_categoricals(pitches)
    assert encoded.height == 4145
    assert _encode_categoricals(pitches.reverse()).reverse().equals(encoded)
    assert _encode_categoricals(pitches.select("stand")).equals(encoded.select("stand", "stand_code"))
