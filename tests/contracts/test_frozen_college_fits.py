"""End-to-end reproduction of the historical July 7 player-value fits.

Exercise the actual trainers against the original archive, without replacing
a public artifact or changing today's public archetype eligibility.
"""

from __future__ import annotations

import importlib
import json
import runpy
import sys
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.special import expit

from sportsdataverse.mbb import mbb_player_value_constants as constants

FIX = Path(__file__).resolve().parents[1] / "fixtures"


def _inputs(monkeypatch, prefix):
    fixture = FIX / f"{prefix}_player_value"

    def source(name):
        def load(seasons, **kwargs):
            return pl.concat(
                [pl.read_parquet(fixture / f"{name}_{year}.parquet") for year in seasons], how="diagonal_relaxed"
            )

        return load

    monkeypatch.setenv("PRED_LEAGUE", "mens" if prefix == "mbb" else "womens")
    for module_name in ("mbb_box_bpm", "mbb_archetypes", "mbb_team_ratings", "mbb_player_value_constants"):
        module = importlib.import_module(f"sportsdataverse.mbb.{module_name}")
        if hasattr(module, "aggregate_player_seasons"):
            monkeypatch.setattr(module, "aggregate_player_seasons", source("player_seasons"))
        if hasattr(module, "mbb_team_ratings"):
            monkeypatch.setattr(module, "mbb_team_ratings", source("team_ratings"))
    loaders = importlib.import_module(f"sportsdataverse.{prefix}.{prefix}_loaders")
    monkeypatch.setattr(loaders, f"load_{prefix}_player_boxscore", source("player_box"))

    # Draft training assigned the six fixed centers to its whole 150-minute
    # universe. The current public role table withholds sub-300 rows. Replay
    # that historical input only in this test, using the same centers.
    if prefix == "mbb":
        roles = importlib.import_module("sportsdataverse.mbb.mbb_archetypes")

        def historical(name):
            art = constants.load_artifact(name)
            assert name == "mbb_archetypes" and art["min_minutes"] == 300
            return {**art, "min_minutes": constants.load_artifact("mbb_draft")["min_minutes"]}

        monkeypatch.setattr(roles, "load_artifact", historical)


def _design(monkeypatch):
    """Observe the exact original training matrices, including every LOSO fold."""
    matrices = {"ridge_fit": [], "logistic_fit": []}

    def capture(name):
        original = getattr(constants, name)

        def observed(X, y, lam):
            matrices[name].append(X)
            return original(X, y, lam)

        return observed

    for name in matrices:
        monkeypatch.setattr(constants, name, capture(name))
    return matrices


def _moments(payload, key):
    row = payload[key]
    return [row[c] for c in payload["feature_cols"]] if isinstance(row, dict) else row


def _compare(matrix, fit, stored, head):
    def predict(coef):
        linear = coef[0] + matrix @ np.asarray(coef[1:])
        return expit(linear) if head == "prob_coef" else linear

    return np.max(np.abs(predict(fit[head]) - predict(stored[head])))


@pytest.mark.parametrize("prefix,game_rows,players,drafted", [("mbb", 22996, 7356, 98), ("wbb", 21736, 7241, 65)])
def test_frozen_fits(monkeypatch, tmp_path, prefix, game_rows, players, drafted):
    _inputs(monkeypatch, prefix)
    matrices = _design(monkeypatch)
    for model in ("box_bpm", "draft"):
        name = f"{prefix}_{model}"
        monkeypatch.setattr(sys, "argv", [name, str(tmp_path)])
        runpy.run_module(f"tools.models.mbb_player_value.fit_{model}", run_name="__main__")
        fit = json.loads((tmp_path / f"{name}.json").read_bytes())
        stored = constants.load_artifact(name)
        assert fit["train_seasons"] == stored["train_seasons"] == [2025, 2026]
        assert fit["feature_cols"] == stored["feature_cols"]
        assert fit["min_minutes"] == stored["min_minutes"] == 150
        assert {k: v for k, v in fit.items() if k.startswith("lambda_")} == {
            k: v for k, v in stored.items() if k.startswith("lambda_")
        }
        for key in ("feature_mean", "feature_sd"):
            np.testing.assert_allclose(_moments(fit, key), _moments(stored, key), atol=1e-11, rtol=0)
        if model == "box_bpm":
            design = matrices["ridge_fit"][-1]
            assert len(design) == game_rows
            for head in ("obpm_coef", "dbpm_coef"):
                error = _compare(design, fit, stored, head)
                print(name, head, error)
                assert error < 1e-8
        else:
            full = matrices["logistic_fit"][-1]
            selected = matrices["ridge_fit"][-1]
            assert len(full) == players and len(selected) == drafted
            assert fit["archetype_labels"] == stored["archetype_labels"]
            # The preceding LOSO fits exclude one year each. This frozen
            # artifact is the final two-year refit, not either one-year fold.
            assert [len(x) for x in matrices["ridge_fit"][-5:-1:2]] == ([52, 46] if prefix == "mbb" else [32, 33])
            assert fit["pick_log_target"] is stored["pick_log_target"] is True
            for head in ("prob_coef", "pick_coef"):
                error = _compare(full, fit, stored, head)
                print(name, head, error)
                assert error < (1e-5 if head == "prob_coef" else 1e-8)
