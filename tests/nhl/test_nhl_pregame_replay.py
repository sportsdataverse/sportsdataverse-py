"""Recheck the as-of pregame diagnosis without network access or a model update."""

import json

import numpy as np
import polars as pl
import pytest
from scipy.stats import norm

from tools.models.nhl_prediction.replay_pregame import replay


def test_two_pass_pregame_replay(tmp_path):
    replay(tmp_path)
    report = json.loads((tmp_path / "fit.json").read_bytes())
    assert round(report["avg_total_goals"], 2) == 6.19
    assert report["avg_xgf"] == pytest.approx(2.0403994752875145, abs=1e-12)
    first, second = report["passes"]
    assert first["seed"] == {"hfa": 0.0298, "margin_sd": 0.5109, "avg_xgf": 2.0, "shrink_k": 15.0}
    assert second["seed"] == {
        "hfa": round(first["fit"]["hfa"], 4),
        "margin_sd": round(first["fit"]["margin_sd"], 4),
        "avg_xgf": 2.04,
        "shrink_k": 15.0,
    }

    for number, run in enumerate((first, second), start=1):
        trace = pl.read_parquet(tmp_path / f"pass_{number}.parquet")
        assert trace.height == trace["game_id"].n_unique() == 1174
        assert trace["game_id"][0] == "2022020139"
        # Recompute the objective from the emitted rates and settled outcomes,
        # independently of the seed HFA stripped out inside the fitter.
        home = (trace["home_adj_for"] + trace["away_adj_against"]) / 2
        away = (trace["away_adj_for"] + trace["home_adj_against"]) / 2
        fit = run["fit"]
        probs = norm.cdf(((home - away + fit["hfa"]) / fit["margin_sd"]).to_numpy())
        brier = np.mean((probs - (trace["actual_margin"] > 0).to_numpy()) ** 2)
        assert fit["brier"] == pytest.approx(brier, abs=1e-14)
        slope = np.polyfit((home + away).to_numpy(), trace["actual_total"].to_numpy(), 1)[0]
        assert fit["total_scale"] == pytest.approx(slope, abs=1e-12)

    # Current opponent adjustment, distinct from the pre-merge #2125 solver.
    assert second["fit"]["total_scale"] == pytest.approx(2.694659591911298, abs=1e-10)
    assert second["fit"]["brier"] == pytest.approx(0.2322026661163279, abs=1e-9)
