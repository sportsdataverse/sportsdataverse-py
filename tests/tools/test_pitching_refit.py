"""Exercise local out-of-season fits and model-card evidence on real Statcast captures."""

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
import xgboost as xgb

from tools.models.mlb_pitching import refit

DATA = Path(__file__).resolve().parents[1] / "fixtures/mlb_pitching"


@pytest.fixture(scope="module")
def seasons():
    return {
        year: refit.prepare(pl.read_parquet(DATA / file, columns=refit.RAW), year)
        for year, file in [(2023, "pitcher_season_pitches_2023_sample.parquet"), (2024, "pitches_2024-06-15.parquet")]
    }


@pytest.mark.parametrize("model", refit.FEATURES)
def test_season_split(seasons, model, tmp_path):
    card = refit.fit(model, seasons, [2023], [2024], tmp_path)
    artifact = tmp_path / f"{model}.ubj"
    assert refit.digest(artifact) == card["sha256"]
    booster = xgb.Booster({"nthread": 2})
    booster.load_model(artifact)
    assert booster.feature_names == refit.FEATURES[model]
    assert booster.num_boosted_rounds() == 400
    sample = refit.complete(seasons[2024], booster.feature_names)
    predicted = booster.inplace_predict(sample.select(booster.feature_names).to_numpy())
    mae = np.mean(abs(predicted - sample["run_value"].to_numpy()))
    assert card["holdout_metrics"][2024]["mae"] == pytest.approx(mae)
    # Removing held-out games must not change the fitted model or centering.
    alt = tmp_path / "subset"
    alt.mkdir()
    subset = refit.fit(model, {**seasons, 2024: seasons[2024].head(1000)}, [2023], [2024], alt)
    assert subset["sha256"] == card["sha256"]
    assert subset["training_prediction_mean"] == card["training_prediction_mean"]
    assert subset["holdout_metrics"] != card["holdout_metrics"]


def test_wrong_season_and_duplicate_rejected(seasons, tmp_path):
    raw = pl.read_parquet(DATA / "pitches_2024-06-15.parquet", columns=refit.RAW)
    with pytest.raises(ValueError, match="season"):
        refit.prepare(raw, 2023)
    with pytest.raises(ValueError, match="duplicate"):
        refit.prepare(pl.concat([raw, raw.head(1)]), 2024)
    with pytest.raises(ValueError, match="chronological"):
        refit.fit("mlb_stuff_plus", seasons, [2023, 2024], [2024], tmp_path)


@pytest.mark.parametrize("model", refit.FEATURES)
def test_candidate_record(model):
    d = refit.PARTITION.parent / "candidates"
    card = json.loads((d / f"{model}.card.json").read_bytes())
    assert card["partition_sha256"] == refit.partition_digest()
    assert card["features"] == refit.FEATURES[model]
    assert card["training_seasons"] == list(range(2015, 2025))
    assert card["holdout_seasons"] == [2025, 2026]
    assert card["params"] == refit.PARAMS
    assert set(card["coverage"]) == set(json.loads(refit.PARTITION.read_bytes()))
    assert set(card["holdout_metrics"]) == {"2025", "2026"}
    for metrics in card["holdout_metrics"].values():
        assert 0 < metrics["mae"] <= metrics["rmse"] < metrics["training_mean_rmse"]
