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
    assert rep["argmax_grid"] == shipped  # no GRID value outside the lost grid (5, 10, 1600, 3200) beats it either
    # the values the lost script's comment recorded: 0.3297 at the argmax, a 0.3204-0.3297 surface
    lost = {k: round(v, 4) for k, v in rep["surface"].items() if float(k) in fr.LOST_GRID}
    assert lost["25"] == 0.3297
    assert (min(lost.values()), max(lost.values())) == (0.3204, 0.3297)
    assert {k: round(v, 4) for k, v in rep["surface"].items()} == fit["lost_2023_fit_reproduced"]["surface"]
    # the production fit (nfl_ratings' tapered home-field prior) on the same fixtures: pins the ratings engine, its
    # config and NFL_SEASON_HFA by behavior, so a change that moves adj_net fails here offline until `run` is repeated
    assert {k: round(v, 4) for k, v in rep["production_surface"].items()} == fit["lost_2023_fit_reproduced"][
        "production_surface"
    ]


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
        assert f"recommends {rec['ridge_lambda']:g}. NOT ADOPTED" in src
    assert fit["gates"]["failed"] == []
    assert fit["gates"]["limits"] == {k: list(v) for k, v in fr.GATES.items()}
    assert not fit["provenance"]["script_modified_vs_head"]
    assert fit["provenance"]["script_sha256_12"] == fr.CODE_TAG
    assert fit["grid"] == list(fr.GRID)
    assert fit["preset_grid"] == list(fr.PRESET_GRID)
    assert fit["provenance"]["config_sha256_12"] == fr.config_hash()
    assert fit["amendments"] == fr.AMENDMENTS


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
    assert rec == {k: v for k, v in fit["recommendation"].items() if not k.startswith("noop_corr")}
    # the reported no-op flag: the recommended value's mean last-week correlation (as recorded) against the threshold
    by = {r["ridge_lambda"]: r for r in fit["walk_forward"]["by_value"]}
    corr = fit["recommendation"]["noop_corr"]
    assert corr == by[rec["ridge_lambda"]]["mean_adj_vs_raw_net"]["week_last"]["corr"]
    assert fit["recommendation"]["noop_corr_flag"] is (corr >= fr.NOOP_CORR)
    # and every replay of the rule (estimator x grid) follows it on its own numbers
    for name, s in fit["amendment_sensitivity"].items():
        expect = fr.recommend(fit["shipped"], s["criterion_argmax_full_window"], s["choice_vs_shipped_mae"])
        assert s["recommends"] == expect["ridge_lambda"], name
    assert fit["amendment_sensitivity"]["production/grid"]["recommends"] == rec["ridge_lambda"]


def test_gates_catch_a_flipped_spread_and_a_bad_calibration(fr):
    ok = {
        "mae_market": 10.0,
        "mae_hfa_only_market_games": 11.3,
        "dmae_vs_hfa_only_ci95": [-0.9, -0.5],
        "cal_slope": 1.0,
    }
    assert fr.check_gates({"shipped": ok, "walk_forward_choice": ok, "recommended": ok}) == []
    flipped = ok | {"mae_market": 12.0}
    timid = ok | {"cal_slope": 1.5}
    noise = ok | {"dmae_vs_hfa_only_ci95": [-0.2, 0.1]}
    fails = fr.check_gates({"shipped": flipped, "walk_forward_choice": timid, "recommended": noise})
    assert len(fails) == 3
    assert fails[0].startswith("shipped: market MAE")
    assert fails[1].startswith("walk_forward_choice: calibration slope")
    assert fails[2].startswith("recommended: no better than HFA-only")
    # the out-of-sample season is checked under its own names, and only reported
    assert fr.check_gates({"shipped": ok, "criterion_argmax": timid}, ("shipped", "criterion_argmax")) == [
        fails[1].replace("walk_forward_choice", "criterion_argmax")
    ]


def test_argmax_tie_goes_to_the_smaller_penalty(fr):
    assert fr._argmax({"25": 0.3, "50": 0.3, "10": 0.2}) == 25.0


@pytest.mark.parametrize(("ci", "change"), [([-0.05, -0.01], True), ([-0.05, 0.01], False), ([0.01, 0.05], False)])
def test_recommendation_moves_only_on_a_ci_below_zero(fr, ci, change):
    # paired_mae sets ci_below_zero at full precision; the json's ci95 is rounded, so the rule reads the boolean
    r = fr.recommend(25.0, 50.0, {"ci95": ci, "ci_below_zero": ci[1] < 0})
    assert r["change"] is change
    assert r["ridge_lambda"] == (50.0 if change else 25.0)


def _wf(preds: list[float], seasons: list[int], margins: list[float]) -> pl.DataFrame:
    n = len(preds)
    return pl.DataFrame(
        {
            "game_id": [f"g{i}" for i in range(n)],
            "season": seasons,
            "week": [1 + i % 2 for i in range(n)],
            "margin": margins,
            "pred_margin": preds,
        }
    )


def test_paired_helpers_refuse_mismatched_games(fr):
    a = _wf([1.0, 2.0, 3.0], [2020, 2020, 2021], [3.0, 3.0, 3.0])
    with pytest.raises(RuntimeError, match="disagree on games"):
        fr._paired(a, a.head(2), ["pred_margin"])
    with pytest.raises(TypeError, match="game_id"):
        fr._paired(a, a.with_columns(pl.col("game_id").cast(pl.Categorical)), ["pred_margin"])


def test_paired_mae_and_by_season_signs(fr):
    """``a`` is exact in 2020 and 2022 and worse in 2021: by_season counts two seasons in its favor."""
    seasons = [2020] * 4 + [2021] * 4 + [2022] * 4
    margins = [7.0, -3.0, 10.0, 0.0] * 3
    b = _wf([m + 2.0 for m in margins], seasons, margins)  # always 2 points off
    a = _wf([m if s != 2021 else m + 5.0 for m, s in zip(margins, seasons, strict=True)], seasons, margins)
    res = fr.by_season(a, b)
    assert res["seasons"] == 3 and res["favor_a"] == 2
    assert res["dmae_by_season"] == {"2020": -2.0, "2021": 3.0, "2022": -2.0}
    assert res["mean_of_season_means"] == pytest.approx(-1 / 3)
    lo, hi = res["t_ci95_approx"]
    assert lo < res["mean_of_season_means"] < hi
    assert fr.paired_mae(a, b)["dmae"] == pytest.approx(-1 / 3)
    assert fr.paired_mae(b, b)["dmae"] == 0.0


def _comment_claims(fit: dict) -> list[str]:
    """Every number the ``ridge_lambda`` comment states, formatted from the json the way the comment writes it."""
    wf, oos, sens = fit["walk_forward"], fit["out_of_sample"], fit["amendment_sensitivity"]
    by = {r["ridge_lambda"]: r for r in wf["by_value"]}

    def gain(d: dict, key: str = "dmae") -> str:  # an improvement, stated as a positive number
        return f"{-d[key]:.3f} (95% CI {-d['ci95'][1]:.3f}-{-d['ci95'][0]:.3f}"

    def scale(lam: float, week: str) -> str:
        return f"{by[lam]['mean_adj_vs_raw_net'][week]['slope']:.2f}"

    choice, ship, rec = wf["walk_forward_choice"], wf["shipped"], wf["recommended"]
    flat = [by[v]["wf_mae"] for v in (400.0, 800.0, 1600.0, 3200.0)]
    pre = sens["free/preset_grid"]
    o_s, o_r = oos["shipped"], oos["criterion_argmax"]
    return [
        f"by {gain(wf['choice_vs_shipped_mae'])}, {wf['choice_vs_shipped_mae']['games']:,} games",
        f"{wf['choice_vs_shipped_by_season']['favor_a']} of {wf['choice_vs_shipped_by_season']['seasons']} seasons",
        f"log loss by {gain(wf['choice_vs_shipped_log_loss'], 'dlog_loss')}, "
        f"{wf['choice_vs_shipped_log_loss']['games']:,} decided games",
        f"ECE {choice['ece']:.4f} against {ship['ece']:.4f}",
        f"winner accuracy {choice['winner_accuracy']:.4f} against {ship['winner_accuracy']:.4f}",
        f"is {scale(25.0, 'week_6')} before week 6 and {scale(25.0, 'week_last')} before the last week at 25",
        f"{scale(1600.0, 'week_6')} and {scale(1600.0, 'week_last')} at 1600",
        f"falls to {gain(wf['choice_vs_shipped_mae_slope_by_games'])}",
        f"flat from 400 to 3200 ({min(flat):.2f}-{max(flat):.2f} against {by[25.0]['wf_mae']:.2f} at 25",
        f"2026 to date ({oos['games']} games)",
        f"MAE {oos['argmax_vs_shipped_mae']['dmae']:+.2f}, CI {oos['argmax_vs_shipped_mae']['ci95'][0]:.2f} to "
        f"{oos['argmax_vs_shipped_mae']['ci95'][1]:.2f}",
        f"log loss {oos['argmax_vs_shipped_log_loss']['dlog_loss']:+.3f}, CI "
        f"{oos['argmax_vs_shipped_log_loss']['ci95'][0]:.3f} to {oos['argmax_vs_shipped_log_loss']['ci95'][1]:.3f}",
        f"Brier {o_r['brier']:.4f} against {o_s['brier']:.4f}",
        f"calibration slopes there ({o_s['cal_slope']:.2f} at 25, {o_r['cal_slope']:.2f} at 1600)",
        f"pre-set grid and estimator ({pre['recommends']:g}; {gain(pre['choice_vs_shipped_mae'])})",
        f"made it {sens['production/preset_grid']['recommends']:g} on the pre-set grid and "
        f"{sens['production/grid']['recommends']:g} on the extended one",
        f"recommends {fit['recommendation']['ridge_lambda']:g}. NOT ADOPTED",
        f"to {scale(1600.0, 'week_6')}x (week 6) and {scale(1600.0, 'week_last')}x (season end)",
        f"ECE {rec['ece']:.4f}",
    ]


def test_the_ridge_lambda_comment_states_the_json(fit):
    """Each number in the comment above ``ridge_lambda`` is the committed json's, so a rerun cannot leave it stale."""
    import inspect
    import re

    src = inspect.getsource(RatingsConfig)
    comment = " ".join(re.sub(r"^\s*#\s?", "", line) for line in src.splitlines() if line.strip().startswith("#"))
    missing = [c for c in _comment_claims(fit) if c not in comment]
    assert not missing, missing


def test_by_season_gives_no_interval_from_one_season(fr):
    margins = [7.0, -3.0, 10.0, 0.0]
    b = _wf([m + 2.0 for m in margins], [2025] * 4, margins)
    res = fr.by_season(_wf(margins, [2025] * 4, margins), b)
    assert res["seasons"] == 1 and res["mean_of_season_means"] == -2.0
    assert res["t_ci95_approx"] is None  # NaN would not be valid JSON


def test_only_the_canonical_run_writes_the_committed_json(fr, tmp_path, monkeypatch):
    """Every other window, and a run with no scored out-of-sample season, goes to the dry-run file."""
    ok = {
        "mae_market": 10.0,
        "mae_hfa_only_market_games": 11.3,
        "dmae_vs_hfa_only_ci95": [-0.9, -0.5],
        "cal_slope": 1.0,
    }
    scored = {
        "walk_forward": dict.fromkeys(("shipped", "walk_forward_choice", "recommended"), ok),
        "recommendation": {},
    }
    written: list[str] = []
    monkeypatch.setattr(fr, "reproduce", dict)
    monkeypatch.setattr(fr, "provenance", dict)
    monkeypatch.setattr(fr, "write_pair", written.append)
    dry = tmp_path / "ridge_lambda_constants.dryrun.json"

    monkeypatch.setattr(fr, "run", lambda args: scored)
    assert fr.main(["run", "--oos", "0", "--no-plots", "--work", str(tmp_path)]) == 0
    assert fr.main(["run", "--no-plots", "--work", str(tmp_path)]) == 0  # canonical window, no OOS games
    assert written == [] and dry.exists()

    monkeypatch.setattr(fr, "run", lambda args: scored | {"out_of_sample": {"games": 130}})
    assert fr.main(["run", "--first", "2007", "--no-plots", "--work", str(tmp_path)]) == 0
    assert written == []
    assert fr.main(["run", "--no-plots", "--work", str(tmp_path)]) == 0
    assert len(written) == 1
