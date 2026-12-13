"""The bundled two-point model ships only with a passing gate record, and is not near-constant.

The record is written by cfbfastR-cfb-data's ``two_pt_gate`` (sdv-py #457). It scores the
retrained model leave-one-season-out against the base rate and against the model it
replaced, as served, on every offensive touchdown whose try was a two-point attempt.
Pinning the bundle's sha256 to the record means a model that failed, or was never
gated, cannot be copied in without this test going red.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from xgboost import DMatrix

from sportsdataverse.cfb import cfb_two_point
from sportsdataverse.cfb.model_cards import load_model_card

MODELS = Path(cfb_two_point.__file__).parent / "models"
pytestmark = pytest.mark.skipif(not cfb_two_point.TWO_PT_MODEL_AVAILABLE, reason="two_pt_model not bundled")

# The model this one replaced where it was served: the sdv-py 0.2.0 bundle and the cfb_model_artifacts
# asset (the 2026-12-01 fit). The record must say it beat THIS model, not one picked for the occasion.
# The #457 refit (503c8f17, 3,349 rows) was bundled on main only, never released or published; the
# #1634 refit that replaced it ties it on the same season folds (see the PR). At the next swap, set this
# to the outgoing released model's sha256.
REPLACED_BUNDLE_SHA256 = "5558e431b1e6e467a0a54740062f3d1c76d3764db9e369d3d6c8be10c5fd99d9"


def _record() -> dict:
    return json.loads((MODELS / "two_pt_model.gate.json").read_text(encoding="utf-8"))


def _grid() -> np.ndarray:
    """Where the decision is faced: spread -21..21, team total 16-40, margin after the touchdown -10..10."""
    return np.array(
        [(sp, tt, sd) for sp in range(-21, 22, 3) for tt in range(16, 41, 2) for sd in range(-10, 11, 2)], float
    )


def test_the_bundled_two_pt_model_is_the_gated_candidate():
    """Re-derive the pass from the record's numbers; never loosen these to ship a model."""
    rec = _record()
    ubj = hashlib.sha256((MODELS / "two_pt_model.ubj").read_bytes()).hexdigest()
    assert rec["passed"] is True
    assert rec["candidate_sha256"] == ubj, "two_pt_model.ubj is not the model the gate passed"
    assert rec["incumbent_sha256"] == REPLACED_BUNDLE_SHA256, "gated against the wrong incumbent"
    new = rec["arms"]["new"]
    assert rec["paired"]["new-base"]["hi"] < 0, "does not beat the base rate out of season"
    assert rec["paired"]["new-incumbent_served"]["hi"] < 0, "does not beat the model it replaces"
    assert 0.9 <= new["slope"] <= 1.1
    assert abs(new["mean_pred"] - new["observed"]) <= 0.01
    card = load_model_card("two_pt_model")
    assert rec["features"] == card["features"]
    assert rec["n_training_rows"] == card["n_training_rows"] == new["n"]


def _surface_failures(booster, features: list[str], observed: float) -> list[str]:
    """Why a booster's decision surface is unfit to ship; empty when it is fit.

    Bounds from the shipped surface (sd 0.028, range 0.155, mean 0.422 against 0.425
    observed) with room to refit; the replaced one read 0.513. Never loosen them to ship.
    """
    p = booster.predict(DMatrix(_grid(), feature_names=features))
    out = []
    if p.std() < 0.01 or np.ptp(p) < 0.05:
        out.append(f"near-constant: sd {p.std():.4f}, range {np.ptp(p):.4f}")
    if abs(p.mean() - observed) > 0.04:
        out.append(f"level {p.mean():.4f} is off the observed {observed:.4f}")
    unused = set(features) - set(booster.get_score(importance_type="weight"))
    if unused:
        out.append(f"never split on: {sorted(unused)}")
    return out


def test_the_decision_surface_moves_and_sits_at_the_observed_rate():
    """The #457 failure class: a surface flat where it is used, or off the real conversion rate.

    The replaced booster averaged 0.513 over this grid against an observed 0.429 and never
    split on ``era``, so it fails here; a constant model fails on the spread.
    """
    observed = _record()["arms"]["new"]["observed"]
    assert _surface_failures(cfb_two_point.two_pt_model, cfb_two_point.TWO_PT_FEATURES, observed) == []


def test_a_constant_model_fails_the_surface_check():
    """The check can fail: a booster that ignores its inputs is caught."""
    import xgboost as xgb

    X = _grid()
    flat = xgb.train(
        {"objective": "binary:logistic", "base_score": 0.43, "max_depth": 1},
        xgb.DMatrix(X, label=np.full(len(X), 0.43), feature_names=cfb_two_point.TWO_PT_FEATURES),
        num_boost_round=1,
    )
    assert any("near-constant" in f for f in _surface_failures(flat, cfb_two_point.TWO_PT_FEATURES, 0.43))


def test_the_calculator_reads_a_touchdown_rows_margin_after_the_touchdown():
    """A pbp touchdown row's pos_score_diff_start is the margin BEFORE the score; the model was fit after it.

    A pbp frame also carries pos_score_diff, the scoreboard after the play with the try's
    points in it: it must not be read, and must come back unchanged (other calculators read
    it). A defensive touchdown's row is not moved, nor is any row without the touchdown columns.
    """
    from sportsdataverse.cfb import calculate_two_point_probability

    # margins -6, 0 and 2 score 0.422, 0.407 and 0.415 here, so each misreading shows
    base = {"posteam_spread": [-3.0] * 2, "posteam_total": [24.0] * 2}
    hand = calculate_two_point_probability(pl.DataFrame({**base, "pos_score_diff": [0.0, -6.0]}))
    assert hand["two_pt_prob"][0] != hand["two_pt_prob"][1]
    frame = pl.DataFrame(
        {
            **base,
            "pos_score_diff_start": [-6.0, -6.0],
            "pos_score_diff": [2.0, 2.0],  # after the play, the two points included
            "pass_td": [True, True],
            "rush_td": [False, False],
            "offense_score_play": [True, False],  # the second is a pick-six
        }
    )
    pbp = calculate_two_point_probability(frame)
    assert pbp["two_pt_prob"].to_list() == hand["two_pt_prob"].to_list()
    assert pbp.drop("two_pt_prob").equals(frame), "the caller's columns must come back unchanged"
    bare = calculate_two_point_probability(pl.DataFrame({**base, "pos_score_diff_start": [-6.0, -6.0]}))
    assert bare["two_pt_prob"].to_list() == [hand["two_pt_prob"][1]] * 2
    assert "pos_score_diff" not in bare.columns
