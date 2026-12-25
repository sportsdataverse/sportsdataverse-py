"""Exercise local out-of-season fits and model-card evidence on real Statcast captures."""

import hashlib
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
import xgboost as xgb

from tools.models.mlb_pitching import evaluate, refit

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
    # Replay a real fit through both scoring paths and verify the signed
    # reference against the public packaged scorer on the captured season.
    (tmp_path / f"{model}.card.json").write_text(json.dumps(card))
    raw = pl.read_parquet(DATA / "pitcher_holdout_season_2024.parquet")
    savant = pl.read_parquet(DATA / "savant_pitch_arsenal_stats_2024.parquet")
    comparison = evaluate.oracle(raw, savant, model, tmp_path)
    assert comparison["arsenals"] == 42
    for side in evaluate.SIDES:
        row = comparison[side]
        assert row["pitcher_rho"] == -row["legacy_negated_rho"]
        assert row["passes_signed_floor"] == (row["pitcher_rho"] >= evaluate.FLOORS[model])
    scored = evaluate.score(sample, model, tmp_path)
    np.testing.assert_array_equal(scored["candidate_rv"].to_numpy(), predicted)
    np.testing.assert_allclose(
        scored["candidate"].to_numpy(),
        100 - 10 * (predicted.astype(float) - card["training_prediction_mean"]) / card["training_prediction_sd"],
    )
    summary = evaluate.pitchers(scored, model)
    assert summary["n"].sum() == sample.height
    assert evaluate.movement(summary)["pitchers"] == sample["pitcher"].n_unique()
    # Fingerprints cover the exact training sequence used by the booster.
    ordered = refit.complete(seasons[2023], booster.feature_names).sort(refit.KEY)
    evidence = card["ordered_inputs_sha256"][2023]
    for name, cols, dtype in (
        ("events", refit.KEY, "<i8"),
        ("features", booster.feature_names, "<f4"),
        ("target", ["run_value"], "<f4"),
    ):
        matrix = ordered.select(cols).to_numpy().astype(dtype)
        assert evidence[name] == hashlib.sha256(matrix.tobytes(order="C")).hexdigest()
    # Reordering training rows and removing held-out games must not change
    # model bytes or centering. Only the held-out input hashes should change.
    alt = tmp_path / "subset"
    alt.mkdir()
    subset = refit.fit(model, {2024: seasons[2024].head(1000), 2023: seasons[2023].reverse()}, [2023], [2024], alt)
    (alt / f"{model}.card.json").write_text(json.dumps(subset))
    with pytest.raises(ValueError, match="differing 2024 events"):
        refit.verify_repeat(model, tmp_path, alt)
    repeat = tmp_path / "repeat"
    repeat.mkdir()
    replica = refit.fit(model, {year: frame.reverse() for year, frame in seasons.items()}, [2023], [2024], repeat)
    (repeat / f"{model}.card.json").write_text(json.dumps(replica))
    refit.verify_repeat(model, tmp_path, repeat)
    assert subset["ordered_inputs_sha256"][2023] == evidence
    assert subset["ordered_inputs_sha256"][2024] != card["ordered_inputs_sha256"][2024]
    assert subset["sha256"] == card["sha256"]
    assert subset["training_prediction_mean"] == card["training_prediction_mean"]
    assert subset["holdout_metrics"] != card["holdout_metrics"]


def test_wrong_season_and_duplicate_rejected(seasons, tmp_path):
    raw = pl.read_parquet(DATA / "pitches_2024-06-15.parquet", columns=refit.RAW)
    with pytest.raises(ValueError, match="season"):
        refit.prepare(raw, 2023)
    with pytest.raises(ValueError, match="duplicate"):
        refit.prepare(pl.concat([raw, raw.head(1)]), 2024)
    repeated = pl.concat([seasons[2023], seasons[2023].head(1)])
    with pytest.raises(ValueError, match="duplicate prepared"):
        refit.fit("mlb_stuff_plus", {**seasons, 2023: repeated}, [2023], [2024], tmp_path)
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


def test_savant_pitcher_value_opposes_batting_delta():
    raw = pl.read_parquet(DATA / "pitcher_holdout_season_2024.parquet")
    savant = pl.read_parquet(DATA / "savant_pitch_arsenal_stats_2024.parquet")
    observed = evaluate.orientation(raw, savant)
    assert observed["arsenals"] == 42
    assert observed["batting_rho"] < -0.99
    assert observed["event_means"]["strikeout"] < 0 < observed["event_means"]["home_run"]


def test_repeat_requires_distinct_existing_inputs_before_any_writes(tmp_path, capsys):
    output = tmp_path / "new_fit"
    for alias in (output, tmp_path / "other" / ".." / output.name):
        with pytest.raises(SystemExit, match="2"):
            refit.main([str(DATA), str(output), "--verify-against", str(alias)])
        assert "separate fit directories" in capsys.readouterr().err
        assert not output.exists()
    with pytest.raises(SystemExit, match="2"):
        refit.main([str(DATA), str(output), "--verify-against", str(tmp_path)])
    assert "Incomplete first fit" in capsys.readouterr().err
    assert not output.exists()
