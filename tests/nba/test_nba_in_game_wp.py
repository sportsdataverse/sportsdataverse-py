"""Tests for the native in-game win-probability model (Phase 3, model ④).

Gate scope note: the plan's gate (b) "MAE vs native winprobabilitypbp" is
UNOBTAINABLE -- that stats.nba.com endpoint is dead (HTTP 500; hoopR's own
nba_winprobabilitypbp() is deprecate_stop()-ed). This model is gated ONLY on
gate (a): per-probability-decile realized-outcome calibration. See the fixtures
README + SDD ledger for the retirement record.

Gate rule (binding): never lower a gate to make it pass -- debug the model.
Floors are the observed value at gate time rounded to the safe side.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_game_predict import in_game_features, nba_in_game_win_prob
from sportsdataverse.nba.nba_prediction_constants import calibration_table

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "nba_prediction"


def _synthetic_pbp() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "start_game_seconds_remaining": [2880.0, 1440.0, 30.0],
            "home_score": [0, 40, 100],
            "away_score": [0, 42, 84],
            "team_id": ["A", "B", "A"],
            "home_team_id": ["A", "A", "A"],
        }
    )


def test_in_game_features_shape_and_math() -> None:
    feats = in_game_features(_synthetic_pbp(), 0.6)
    assert feats.columns == [
        "score_diff",
        "sec_left",
        "sqrt_sec_left",
        "pregame_logit",
        "home_has_ball",
        "margin_per_sqrt_sec",
        "sqrt_sec_left_60",
    ]
    assert feats["margin_per_sqrt_sec"].to_list() == [0.0, -2.0 / math.sqrt(1441.0), 16.0 / math.sqrt(31.0)]
    assert feats["sqrt_sec_left_60"].to_list() == [math.sqrt(2880.0), math.sqrt(1440.0), math.sqrt(60.0)]
    assert feats["score_diff"].to_list() == [0.0, -2.0, 16.0]
    # sec_left strictly decreasing across the three plays
    assert feats["sec_left"].to_list() == [2880.0, 1440.0, 30.0]
    assert abs(feats["sqrt_sec_left"][2] - math.sqrt(30.0)) < 1e-9
    assert abs(feats["pregame_logit"][0] - math.log(0.6 / 0.4)) < 1e-9
    assert feats["home_has_ball"].to_list() == [1, 0, 1]


def test_in_game_features_overtime_clips_negative_seconds() -> None:
    pbp = pl.DataFrame(
        {
            "start_game_seconds_remaining": [-45.0],
            "home_score": [110],
            "away_score": [108],
            "team_id": ["A"],
            "home_team_id": ["A"],
        }
    )
    feats = in_game_features(pbp, 0.5)
    assert feats["sec_left"][0] == 0.0
    assert feats["sqrt_sec_left"][0] == 0.0


def test_scorer_large_late_home_lead_near_one() -> None:
    pbp = pl.DataFrame(
        {
            "start_game_seconds_remaining": [15.0],
            "home_score": [120],
            "away_score": [100],
            "team_id": ["A"],
            "home_team_id": ["A"],
        }
    )
    wp = nba_in_game_win_prob(pbp, 0.5)
    assert wp["home_win_prob"][0] > 0.9


def test_scorer_monotonic_in_score_diff_at_fixed_time() -> None:
    pbp = pl.DataFrame(
        {
            "start_game_seconds_remaining": [600.0, 600.0, 600.0],
            "home_score": [90, 100, 110],
            "away_score": [100, 100, 100],  # score_diff -10, 0, +10
            "team_id": ["A", "A", "A"],
            "home_team_id": ["A", "A", "A"],
        }
    )
    wp = nba_in_game_win_prob(pbp, 0.5)["home_win_prob"].to_list()
    assert wp[0] < wp[1] < wp[2]


def test_scorer_return_as_pandas() -> None:
    out = nba_in_game_win_prob(_synthetic_pbp(), 0.5, return_as_pandas=True)
    assert type(out).__name__ == "DataFrame"
    assert "home_win_prob" in out.columns


def _season_calibration(model: Any = None) -> tuple[float, float]:
    """Largest decile gap and calibration slope over every play of 2024; ``model`` stands in for the packaged one."""
    preds, labels = [], []
    season = pl.read_parquet(FIXTURE_DIR / "nba_calibration_2024.parquet")
    assert (season["game_id"].n_unique(), season.height) == (1320, 614447)
    for g in season.partition_by("game_id", maintain_order=True):
        pregame = float(g["pregame_home_prob"][0])
        if model is None:
            preds.append(nba_in_game_win_prob(g, pregame)["home_win_prob"].to_numpy())
        else:
            preds.append(model.inplace_predict(in_game_features(g, pregame).select(model.feature_names).to_numpy()))
        labels.append(g["home_win"].to_numpy().astype(float))
    tbl = calibration_table(np.concatenate(labels), np.concatenate(preds), n_bins=10)
    assert (tbl.height, tbl["n"].min() > 30_000) == (10, True)  # every tenth is well filled for either model
    slope = float(np.polyfit(tbl["mean_pred"].to_numpy(), tbl["mean_actual"].to_numpy(), 1)[0])
    return float((tbl["mean_pred"] - tbl["mean_actual"]).abs().max()), slope


def test_in_game_wp_calibration_gate_2024() -> None:
    """Gate (a): predicted against realized win rate, by tenth, on every play of all 1,320 games of 2023-24.

    2024 is in no NBA fit. Observed 2026-12-28: largest gap 0.0364, slope 1.012.

    Until then this read 399 games (~6,400 plays), started from as-of team ratings, under the same 0.05 limit, where the clock formula's largest gap
    was 0.056 and the old booster's 0.030. A sample that size cannot hold the limit: chance alone takes it over
    0.05 most of the time (``calibration`` in in_game_wp_nba_design.json). The owner moved the check to the whole season, limit unchanged, after that miss
    (tools/models/nba_prediction/in_game_wp_design.py).
    """
    max_gap, slope = _season_calibration()
    assert max_gap <= 0.05, f"in-game WP calibration max bucket gap {max_gap:.3f} above 0.05"
    assert 0.85 <= slope <= 1.15, f"in-game WP calibration slope {slope:.3f} outside [0.85, 1.15]"


def test_the_replaced_booster_fails_the_season_calibration_gate() -> None:
    """The check can fail: the booster the formula replaced is 0.0591 off in one tenth (observed 2026-12-28)."""
    xgb = pytest.importorskip("xgboost")
    booster = xgb.Booster()
    booster.load_model(FIXTURE_DIR / "baseline_in_game_wp" / "nba_in_game_wp_27f962545e.ubj")
    assert _season_calibration(booster)[0] > 0.05


def test_gleague_in_game_missing_artifact_friendly_error() -> None:
    """G-League ('20') ships no in-game artifact -> a friendly FileNotFoundError, not a raw one."""
    from sportsdataverse.nba.nba_game_predict import _load_in_game_artifact

    _load_in_game_artifact.cache_clear()
    with pytest.raises(FileNotFoundError, match="param-only"):
        _load_in_game_artifact("20")


def test_nba_play_with_no_score_has_no_probability() -> None:
    """The formula cannot place a play with no score, so it answers null, never NaN (which json cannot carry)."""
    out = nba_in_game_win_prob(_synthetic_pbp().with_columns(home_score=pl.lit(None, dtype=pl.Int64)), 0.5)
    assert out["home_win_prob"].null_count() == out.height
    assert out["home_win_prob"].is_nan().sum() == 0


def test_design_scores_one_loss_per_game_in_feature_order():
    from tools.models.nba_prediction import in_game_wp_design as design

    model = design.fit.load_model(design.fit.MODELS_DIR / design.fit.LEAGUES["00"]["artifact"])
    games = pl.read_parquet(FIXTURE_DIR / "nba_calibration_2024.parquet").head(3000).partition_by("game_id")
    inputs, expected = [], {}
    for game in games[:-1]:
        start = float(game["pregame_home_prob"][0])
        frame = in_game_features(game, start)
        inputs.append(frame.with_columns(game["game_id"], game["home_win"], pl.lit(2024).alias("season")))
        p = nba_in_game_win_prob(game, start)["home_win_prob"].clip(1e-6, 1 - 1e-6)
        expected[game["game_id"][0]] = -sum(
            math.log(q if y else 1 - q) for q, y in zip(p, game["home_win"], strict=True)
        ) / len(p)
    assert len({len(g) for g in inputs}) > 1
    plays = pl.concat(inputs).reverse()
    scores = design.predict(model, plays.select(reversed(plays.columns)))
    losses = design.game_log_loss(plays, scores)
    np.testing.assert_allclose(losses, [expected[k] for k in sorted(expected)], atol=1e-12, rtol=0)
    with pytest.raises(ValueError, match="one win probability"):
        design.game_log_loss(plays, scores[:, None])
