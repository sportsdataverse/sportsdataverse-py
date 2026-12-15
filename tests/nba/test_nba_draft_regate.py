"""The pre-registered level and interval re-gate of the NBA pick curves (``REGATE_PREREGISTRATION.md``).

``tools/models/nba_draft/regate_pick_curves.py`` scored the 2016-2019 holdout once and wrote
``regate_results.json``. These tests recompute every point number in that file from the real corpus, so the
recorded verdict cannot drift from the script, and they pin the outcome: both models FAIL the level gate,
so neither ships the change (the bundled artifacts keep their curves and carry no ``value_4y`` or interval).
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_draft_model import _load_artifact
from sportsdataverse.nba.nba_rookie_projection import _load_rookie_artifact
from tools.models.nba_draft import regate_pick_curves as rg
from tools.models.nba_draft.fit_pick_curve import apply_curve

RESULTS = json.loads(Path("tools/models/nba_draft/regate_results.json").read_text(encoding="utf-8"))
LABELS = ["value_4y", "rookie_value", "soph_value", "rookie_min"]


@pytest.fixture(scope="module")
def corpus() -> pl.DataFrame:
    c = pl.read_parquet(rg.CORPUS)
    assert c.schema["player_id"] == pl.Utf8 and c.schema["value_4y"] == pl.Float64
    return c


def test_value_4y_is_a_four_season_slice_of_the_career(corpus: pl.DataFrame) -> None:
    # never-played picks are 0 on both; a fixed window cannot exceed a career by more than the later seasons add
    never = corpus.filter(pl.col("career_value") == 0)
    assert (never["value_4y"] == 0).all()
    assert corpus.filter(pl.col("draft_year") <= 2015)["value_4y"].mean() < corpus["career_value"].mean()


@pytest.mark.parametrize("label", LABELS)
def test_recorded_design_curve_and_interval_reproduce(corpus: pl.DataFrame, label: str) -> None:
    rec = RESULTS["labels"][label]
    sel = rg.select_design(corpus, label)
    assert sel == {k: rec[k] for k in ("selected", "pseudo_holdout_relative_bias")}
    train = rg._between(corpus, rg.TRAIN)
    curve = rg.fit_design(train, label, rec["selected"], (2011, 2015))
    assert curve["intercept"] == pytest.approx(rec["curve"]["intercept"], abs=1e-9)
    assert curve["coef"] == pytest.approx(rec["curve"]["coef"], abs=1e-9)
    assert np.allclose(rg.residual_quantiles(curve, train, label), rec["interval_q"], rtol=0, atol=1e-5)


@pytest.mark.parametrize("label", LABELS)
def test_recorded_holdout_point_metrics_reproduce(corpus: pl.DataFrame, label: str) -> None:
    rec = RESULTS["labels"][label]
    train, hold = rg._between(corpus, rg.TRAIN), rg._between(corpus, rg.HOLDOUT)
    assert hold.height == rec["holdout"]["n"] == 240
    pick, y = hold["overall_pick"].to_numpy(), hold[label].to_numpy()
    pred = apply_curve(rec["curve"], pick)
    base = rg.pick_mean_baseline(train, label, pick)
    lo, hi = rg.interval(rec["curve"], rec["interval_q"], pick)
    m = rec["holdout"]
    assert (pred - y).mean() / y.mean() == pytest.approx(m["relative_bias"], abs=1e-4)
    assert np.abs(pred - y).mean() / np.abs(base - y).mean() == pytest.approx(m["mae_ratio"], abs=1e-4)
    assert ((y >= lo) & (y <= hi)).mean() == pytest.approx(m["coverage80"], abs=1e-4)
    assert rg.holdout_verdict(m) == rec["holdout_gates"]


def test_both_models_fail_the_level_gate_and_ship_nothing() -> None:
    """Pinned outcome of the pre-registered run: rank, accuracy and coverage pass, level fails everywhere.

    Never relax LEVEL_BAND to flip this; a new design needs a new pre-registration.
    """
    assert rg.LEVEL_BAND == 0.15 and rg.MAE_MARGIN == 1.02 and rg.COVERAGE_BAND == (0.75, 0.85)
    for label in ("value_4y", "rookie_value", "soph_value"):
        g = RESULTS["labels"][label]["holdout_gates"]
        assert g == {"rank": True, "level": False, "accuracy": True, "coverage": True}, label
        assert RESULTS["labels"][label]["holdout"]["relative_bias"] < -rg.LEVEL_BAND  # the curve sits low
    assert RESULTS["models"]["draft_value"]["holdout_pass"] is False
    assert RESULTS["models"]["rookie_projection"] == {"holdout_pass": False, "reserve": "not reached"}
    # the ship rule: failing models keep their artifacts as they were
    assert set(_load_artifact()["curves"]) == {"career_value"}
    assert set(_load_rookie_artifact()["curves"]) == {"rookie_value", "soph_value", "rookie_min"}
    for art in (_load_artifact(), _load_rookie_artifact()):
        assert "interval_q" not in json.dumps(art)


def test_reserve_refuses_after_a_holdout_failure() -> None:
    with pytest.raises(SystemExit, match="reserve stays unscored"):
        rg.reserve(json.loads(json.dumps(RESULTS)))
    assert not (rg.FIXTURES / "post_2024_2025.parquet").exists(), "the reserve was captured despite the failure"
