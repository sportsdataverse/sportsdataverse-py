"""Offline check of the pooling in ``tools/fit_nhl_special_teams_rates.py`` (the fit itself needs the network)."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
import pytest

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("fit_st", _ROOT / "tools" / "fit_nhl_special_teams_rates.py")
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)


def test_pp_rate_pools_only_special_teams_stints_from_the_pp_side():
    stints = pl.DataFrame(
        {
            "strength_state": ["5v4", "4v5", "5v5", "5v4", None],
            "duration": [600, 1200, 3600, 0, 60],
            "xgf_home": [1.0, 0.1, 9.0, 5.0, 5.0],  # 4v5: the AWAY side is on the power play
            "xgf_away": [0.2, 2.0, 9.0, 5.0, 5.0],
        }
    )
    rate, secs = fit.pp_rate(stints)
    assert secs == 1800  # the 5v5, zero-length and unparseable stints are dropped
    assert rate == pytest.approx((1.0 + 2.0) * 3600.0 / 1800)


def test_a_season_without_power_play_time_fails_the_fit(monkeypatch, capsys):
    empty = pl.DataFrame(
        schema={"strength_state": pl.Utf8, "duration": pl.Int64, "xgf_home": pl.Float64, "xgf_away": pl.Float64}
    )
    monkeypatch.setattr(fit, "load_nhl_shifts", lambda seasons: pl.DataFrame())
    monkeypatch.setattr(fit, "load_nhl_pbp_full", lambda seasons: pl.DataFrame())
    monkeypatch.setattr(fit, "score_shots", lambda pbp, **kw: pbp)
    monkeypatch.setattr(fit, "build_stints", lambda shifts, scored: empty)
    assert fit.main(["--seasons", "2025"]) == 1
    assert "2025: no power-play stints" in capsys.readouterr().err


@pytest.mark.parametrize("model", ["v1", "v2"])
def test_the_fit_scores_with_the_model_it_is_asked_for(monkeypatch, capsys, model):
    stints = pl.DataFrame({"strength_state": ["5v4"], "duration": [3600], "xgf_home": [5.0], "xgf_away": [1.0]})
    asked, rosters = [], pl.DataFrame({"player_id": [1]})
    monkeypatch.setattr(fit, "load_nhl_shifts", lambda seasons: pl.DataFrame())
    monkeypatch.setattr(fit, "load_nhl_pbp_full", lambda seasons: pl.DataFrame())
    monkeypatch.setattr(fit, "load_nhl_rosters", lambda seasons: rosters)
    monkeypatch.setattr(fit, "score_shots", lambda pbp, **kw: asked.append(kw) or pbp)
    monkeypatch.setattr(fit, "build_stints", lambda shifts, scored: stints)
    assert fit.main(["--seasons", "2025", "--xg-model", model, "--model-dir", "here"]) == 0
    assert asked == [
        {
            "xg_scored": False,
            "xg_model": model,
            "players": rosters if model == "v2" else None,
            "model_dir": "here",
            "league": "nhl",
        }
    ]
    assert "mean = 5.000" in capsys.readouterr().out
