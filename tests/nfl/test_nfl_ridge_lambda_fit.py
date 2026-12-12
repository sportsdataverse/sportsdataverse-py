"""Offline checks on ``tools/models/nfl_prediction/fit_ridge_lambda.py``: the shipped ``ridge_lambda`` is its output."""

import hashlib
import importlib.util
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "models" / "nfl_prediction" / "fit_ridge_lambda.py"
JSON = SCRIPT.with_name("ridge_lambda_constants.json")


@pytest.fixture(scope="module")
def fr():
    spec = importlib.util.spec_from_file_location("fit_ridge_lambda", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def fit():
    text = JSON.read_bytes()
    assert hashlib.sha256(text).hexdigest() == JSON.with_name(JSON.name + ".sha256").read_text().split()[0]
    return json.loads(text)


def test_reproduces_the_lost_fit_from_committed_fixtures(fr, fit):
    """The lost 2023 criterion, refit offline: its argmax is the shipped value, and the surface is the json's."""
    rep = fr.reproduce()
    shipped = RatingsConfig().ridge_lambda
    assert rep["argmax_lost_grid"] == shipped
    assert rep["argmax_grid"] == shipped  # 5 and 10, below the lost grid's edge, do not beat it
    # the values the lost script's comment recorded: 0.3297 at the argmax, a 0.3204-0.3297 surface
    lost = {k: round(v, 4) for k, v in rep["surface"].items() if float(k) in fr.LOST_GRID}
    assert lost["25"] == 0.3297
    assert (min(lost.values()), max(lost.values())) == (0.3204, 0.3297)
    assert {k: round(v, 4) for k, v in rep["surface"].items()} == fit["lost_2023_fit_reproduced"]["surface"]


def test_shipped_value_is_the_committed_run(fr, fit):
    """The json scored the shipped ``ridge_lambda``, from this exact script, with no gate failed.

    The json pins the script's hash, so any byte change to fit_ridge_lambda.py fails here until ``run`` is repeated.
    A recommendation that is not adopted must stay documented as such beside the constant.
    """
    import inspect

    from sportsdataverse.nfl import nfl_prediction_constants

    shipped = RatingsConfig().ridge_lambda
    assert fit["shipped"] == shipped
    rec = fit["recommendation"]
    assert rec["change"] is (rec["ridge_lambda"] != shipped)
    if rec["change"]:
        src = inspect.getsource(nfl_prediction_constants)
        assert f"rule recommends {rec['ridge_lambda']:g}. NOT ADOPTED" in src
    assert fit["gates"]["failed"] == []
    assert fit["gates"]["limits"] == {k: list(v) for k, v in fr.GATES.items()}
    assert not fit["provenance"]["script_modified_vs_head"]
    assert fit["provenance"]["script_sha256_12"] == fr.CODE_TAG
    assert fit["grid"] == list(fr.GRID)


def test_walk_forward_choice_never_sees_its_test_season(fr):
    crit = pl.DataFrame(
        {
            "season": [2010, 2010, 2011, 2011, 2012, 2012],
            "week": [6] * 6,
            "lam": [25.0, 50.0] * 3,
            # 50 wins 2010 and 2011, 25 wins 2012 by far: only a leak lets 2012 pick 25 for itself
            "rho": [0.30, 0.31, 0.30, 0.31, 0.90, 0.10],
        }
    )
    assert fr.walk_forward_choice(crit, [2011, 2012], 2010) == {2011: 50.0, 2012: 50.0}
    assert fr.choose(crit, [2010, 2011, 2012]) == 25.0  # pooled over all three, 25 wins
    with pytest.raises(ValueError, match="no earlier season"):
        fr.walk_forward_choice(crit, [2010], 2010)


@pytest.mark.parametrize("production", [True, False])
def test_asof_ratings_never_read_the_week_they_rate(fr, production):
    """Ratings as of week 8 ignore any change to week 8 and later plays, and move with a change to week 7."""
    pbp = pl.read_parquet(fr.fp.FIXTURES / "pbp_2023_sample.parquet").filter(pl.col("week") <= 18)
    cfg = RatingsConfig()
    base = fr.asof_ratings(pbp, 8, cfg, production=production).sort("team_id")
    later = pbp.with_columns(
        pl.when(pl.col("week") >= 8).then(pl.col("epa") + 3.0).otherwise(pl.col("epa")).alias("epa")
    )
    assert fr.asof_ratings(later, 8, cfg, production=production).sort("team_id").equals(base)
    earlier = pbp.with_columns(
        pl.when(pl.col("week") == 7).then(pl.col("epa") + 3.0).otherwise(pl.col("epa")).alias("epa")
    )
    assert not fr.asof_ratings(earlier, 8, cfg, production=production).sort("team_id").equals(base)


def test_committed_recommendation_follows_the_rule(fr, fit):
    """The json's recommendation is ``recommend`` applied to the json's own numbers."""
    rec = fr.recommend(
        fit["shipped"], fit["criterion_argmax_full_window"], fit["walk_forward"]["choice_vs_shipped_mae"]
    )
    assert rec == fit["recommendation"]


def test_gates_catch_a_flipped_spread_and_a_bad_calibration(fr):
    ok = {
        "mae_market": 10.0,
        "mae_hfa_only_market_games": 11.3,
        "dmae_vs_hfa_only_ci95": [-0.9, -0.5],
        "cal_slope": 1.0,
    }
    assert fr.check_gates({"shipped": ok, "walk_forward_choice": ok}) == []
    flipped = ok | {"mae_market": 12.0}
    timid = ok | {"cal_slope": 1.5}
    fails = fr.check_gates({"shipped": flipped, "walk_forward_choice": timid})
    assert len(fails) == 2
    assert fails[0].startswith("shipped: market MAE")
    assert fails[1].startswith("walk_forward_choice: calibration slope")


def test_argmax_tie_goes_to_the_smaller_penalty(fr):
    assert fr._argmax({"25": 0.3, "50": 0.3, "10": 0.2}) == 25.0


@pytest.mark.parametrize(("ci", "change"), [([-0.05, -0.01], True), ([-0.05, 0.01], False), ([0.01, 0.05], False)])
def test_recommendation_moves_only_on_a_ci_below_zero(fr, ci, change):
    r = fr.recommend(25.0, 50.0, {"ci95": ci})
    assert r["change"] is change
    assert r["ridge_lambda"] == (50.0 if change else 25.0)
