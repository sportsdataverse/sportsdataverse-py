"""Backtest driver fixture over the committed 2023 NHL oracle corpus.

Per-model asserts are added in later phases (Task 2.3, 3.4, 4.2); this
module owns the shared ``oracle_corpus`` fixture + basic shape/dtype
sanity so every later phase can rely on a validated load.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.stats import poisson

from sportsdataverse.nhl.nhl_market import expected_goals, predict_total, win_prob_from_margin
from sportsdataverse.nhl.nhl_prediction_constants import (
    as_of_ratings_split,
    brier_score,
    calibration_table,
    get_constants,
)
from sportsdataverse.nhl.nhl_team_ratings import adjust_rate_opponent

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "nhl_prediction"


@pytest.fixture(scope="module")
def oracle_corpus() -> dict[str, pl.DataFrame]:
    return {
        "results": pl.read_parquet(FIXTURES_DIR / "results_2023.parquet"),
        "moneypuck_teams": pl.read_parquet(FIXTURES_DIR / "moneypuck_teams_2023.parquet"),
        "espn_power": pl.read_parquet(FIXTURES_DIR / "espn_power_2023.parquet"),
        "espn_predictor": pl.read_parquet(FIXTURES_DIR / "espn_predictor_sample.parquet"),
        "espn_odds": pl.read_parquet(FIXTURES_DIR / "espn_odds_sample.parquet"),
        "espn_propbets": pl.read_parquet(FIXTURES_DIR / "espn_propbets_sample.parquet"),
        "pbp_sample": pl.read_parquet(FIXTURES_DIR / "pbp_sample_2023.parquet"),
    }


def test_results_nonempty_and_typed(oracle_corpus):
    results = oracle_corpus["results"]
    assert results.height > 0
    assert results.schema["game_id"] == pl.Utf8
    assert results.schema["home_team"] == pl.Utf8
    assert results.schema["away_team"] == pl.Utf8


def test_moneypuck_teams_is_32_rows(oracle_corpus):
    mp = oracle_corpus["moneypuck_teams"]
    assert mp.height == 32
    assert mp.schema["team"] == pl.Utf8


def test_pbp_sample_nonempty(oracle_corpus):
    assert oracle_corpus["pbp_sample"].height > 0


def test_documented_empty_oracles_have_expected_schema(oracle_corpus):
    # ESPN power-index + predictor are genuinely unavailable for NHL at the
    # API level (see tests/fixtures/nhl_prediction/README.md); the fixtures
    # are committed empty with the documented schema, not fabricated.
    assert oracle_corpus["espn_power"].columns == ["team", "power_index", "rank"]
    assert oracle_corpus["espn_predictor"].columns == [
        "game_id",
        "home_team",
        "away_team",
        "home_win_prob",
    ]


# --- Task 2.3: pregame market gate (as-of walk-forward over the 2023 corpus) ------
#
# ESPN's game predictor is confirmed permanently unsupported for the NHL league
# at the API level (HTTP 400 "Predictor is not supported for [hockey/nhl]" --
# see the fixtures README), so the plan's "Brier <= ESPN-predictor Brier + tol"
# gate is adapted to a naive p=0.5 baseline (the only oracle actually available).
# MAE floors are against the real ESPN closing puck-line/total sample.
#
# Observed at gate-authoring time (2026-07-08; margin-sign + calibration fixes
# re-derived 2026-07-08 fresh run), 1174 as-of-evaluated games (dates[20:]
# onward, so every team has >= a handful of games before its first as-of rating):
#   naive Brier (p=0.5)                                     = 0.2500
#   model Brier                                             = 0.2350
#   pregame WP calibration max |mean_pred-mean_actual|,
#       adequately-sampled buckets (n>=30)                  = 0.0882
#   favorite-side agreement vs ESPN puck line, n=12         = 10/12 (0.833)
#   MAE(exp_total, closing total), n=12 matched games       = 0.4873
#       (1.3591 before the 2026-11-11 total-centering fix; see TOTAL_BIAS_FLOOR)
# Re-observed 2026-11-13 on the retrained xG (team_xg_2023 rebuilt) with the refitted constants:
#   model Brier 0.2321, calibration 0.0878, favorite agreement 11/12 (0.917),
#   total MAE 0.5208, total bias -0.4237. Floors unchanged.
# Re-observed 2026-12-26 on shot model v2 (team_xg_2023 rebuilt) with the refitted constants:
#   model Brier 0.2322, calibration 0.0569, favorite agreement 11/12, total bias -0.1743,
#   P(over the closing total) Brier 0.2384. Floors unchanged.
# Floors below are these values rounded to the safe side; never loosen without
# a fresh observed run + a comment explaining why (binding gate rule).
#
# NOTE on the spread gate: `exp_margin` is positive-when-home-favored, but ESPN
# `close_puck_line_home` is negative-when-home-favored, so a raw MAE compares
# opposite sign conventions AND an NHL puck line is a near-constant +-1.5 (the
# moneyline, not the line, carries the real favorite) -- a margin MAE against it
# is near-meaningless. Replaced with a favorite-side AGREEMENT check (stronger):
# does sign(exp_margin) agree with the market's favored side (home favored iff
# close_puck_line_home < 0)? Floor from the observed 10/12.
NAIVE_BRIER = 0.25
MODEL_BRIER_FLOOR = 0.245  # must beat the naive p=0.5 baseline with margin
# small-sample buckets (n<30) are excluded: at ~1174 total games the extreme
# deciles hold n=7-8 and are pure sampling noise, not miscalibration.
PREGAME_WP_CALIBRATION_FLOOR = 0.10  # observed 0.0882 on n>=30 buckets
MIN_CALIBRATION_BUCKET_N = 30
FAVORITE_AGREEMENT_FLOOR = 0.80  # observed 10/12 = 0.833
MATCHED_ODDS_MIN = 12  # documented matched-odds count; a silent join drop must fail
# Closing total, scored as the over/under side it is (reworked 2026-11-25). The gate used to be
# MAE(exp_total, close_total) <= 0.55, a distance from a mean to a half-goal number: 0.5208 with the
# 6.05 seed, 0.6222 with the fitted 6.19. A 5.5 line says "under 6 or over 5", not "5.5 goals", so
# a total that runs low can sit closer to it and still be on the wrong side. The check now scores
# P(over the closing line), from a Poisson around exp_total, against whether the game went over:
# Brier must beat the line's own implied 50/50 (0.25; the ESPN feed carries no over price, so even
# odds is the only implied probability). Observed on the 12 games: 0.2380 with the fitted 6.19,
# 0.2402 with the 6.05 seed; the model's side matches the result in 7 / 12 under either seed.
# A gross-error sanity guard, not a level gate: on 12 games both seeds pass (0.2402 / 0.2380), so
# it cannot tell 6.05 from 6.19. TOTAL_BIAS_FLOOR below is the level check.
TOTAL_OVER_BRIER_FLOOR = 0.25
# Mean exp_total - actual_total over the 1174 games: -2.2389 with the old centering on
# avg_total_goals, -0.4239 after centering on 2 * avg_xgf (2026-11-11), both against labels that
# counted every scoring shootout attempt. Against settled scores (a shootout is one goal):
# -0.3139 with the 6.05 seed, -0.1740 with the fitted 6.19 (2026-11-25). The floor sits between the
# fitted -0.174 and the seed's -0.314: 0.076 of headroom, 0.064 of kill margin, each about one
# clustered SE on 1174 games (the fixture is fixed, so it cannot flake). 2022-23 is outside the
# 2023-24 .. 2025-26 seasons the 6.19 mean is fitted on. The bias is about avg_total_goals - 6.364
# (2022-23's settled mean), so the gate passes avg_total_goals in roughly 6.11 .. 6.61 and is
# one-sided in practice: it catches a drop of about 0.08 goals, a rise only past about 0.42.
# A correct refit that lands outside that window moves the gate to the newest season left out of
# the fit, with the floor re-derived there; never loosen it to pass.
TOTAL_BIAS_FLOOR = 0.25


@pytest.fixture(scope="module")
def pregame_backtest(oracle_corpus) -> pl.DataFrame:
    rates = pl.read_parquet(FIXTURES_DIR / "team_xg_2023.parquet")
    results = oracle_corpus["results"]
    const = get_constants("nhl")

    dates = sorted(rates["date"].unique().to_list())
    eval_dates = dates[20:]

    records = []
    for d in eval_dates:
        as_of = as_of_ratings_split(rates, d)
        if as_of.is_empty():
            continue
        xg_adj = adjust_rate_opponent(
            as_of, for_col="xgf", against_col="xga", hfa=const.hfa, avg=const.avg_xgf, shrink_k=const.shrink_k
        )
        home_map = dict(
            zip(xg_adj["team"].to_list(), zip(xg_adj["adj_for"].to_list(), xg_adj["adj_against"].to_list()))
        )
        today = results.filter(pl.col("date") == d)
        for row in today.iter_rows(named=True):
            h = home_map.get(row["home_team"])
            a = home_map.get(row["away_team"])
            if h is None or a is None:
                continue
            eg_home, eg_away = expected_goals(h[0], h[1], a[0], a[1], False, league="nhl")
            exp_margin = eg_home - eg_away
            records.append(
                {
                    "game_id": row["game_id"],
                    "exp_margin": exp_margin,
                    "home_win_prob": win_prob_from_margin(exp_margin, league="nhl"),
                    "exp_total": predict_total(h[0], h[1], a[0], a[1], False, league="nhl"),
                    "home_win": 1 if row["home_goals"] > row["away_goals"] else 0,
                    "actual_total": row["home_goals"] + row["away_goals"],
                }
            )
    return pl.DataFrame(records)


def test_pregame_win_prob_beats_naive_baseline(pregame_backtest):
    y = pregame_backtest["home_win"].to_numpy()
    p = pregame_backtest["home_win_prob"].to_numpy()
    model_brier = brier_score(y, p)
    naive_brier = brier_score(y, np.full(len(y), 0.5))
    assert abs(naive_brier - NAIVE_BRIER) < 0.01  # sanity-check the documented baseline
    assert model_brier <= MODEL_BRIER_FLOOR, f"model Brier {model_brier:.4f} above floor {MODEL_BRIER_FLOOR}"
    assert model_brier < naive_brier


def test_pregame_win_prob_calibration(pregame_backtest):
    # Mirror the in-game calibration gate: bucket by predicted decile, compare
    # mean_pred vs realized rate. Restrict to adequately-sampled buckets (n>=30)
    # -- with ~1174 total games the extreme deciles hold single-digit n and are
    # sampling noise, not miscalibration (documented in the floor comment).
    cal = calibration_table(
        pregame_backtest["home_win"].to_numpy(), pregame_backtest["home_win_prob"].to_numpy(), n_bins=10
    )
    cal = cal.filter(pl.col("n") >= MIN_CALIBRATION_BUCKET_N)
    assert cal.height >= 4  # enough populated buckets to be a real calibration check
    dev = (cal["mean_pred"] - cal["mean_actual"]).abs()
    assert dev.max() <= PREGAME_WP_CALIBRATION_FLOOR, (
        f"pregame WP max per-bucket deviation {dev.max():.4f} above floor {PREGAME_WP_CALIBRATION_FLOOR}"
    )


def test_pregame_total_is_unbiased_against_realized_goals(pregame_backtest):
    # The 12-game closing-total MAE gate below could not see a level shift: it was set
    # while every total ran ~1.8 goals low. Check the mean against all 1174 real finals.
    bias = float((pregame_backtest["exp_total"] - pregame_backtest["actual_total"]).mean())
    assert abs(bias) <= TOTAL_BIAS_FLOOR, f"mean exp_total - actual_total {bias:+.4f} beyond {TOTAL_BIAS_FLOOR}"


def test_pregame_favorite_agreement_and_total_side_vs_espn_odds(pregame_backtest, oracle_corpus):
    odds = oracle_corpus["espn_odds"]
    assert pregame_backtest.schema["game_id"] == odds.schema["game_id"]
    m = pregame_backtest.join(odds, on="game_id", how="inner")
    # A silent join degradation (dtype drift, id-format change) must fail, not pass
    # vacuously -- assert the documented matched count, not just > 0.
    assert m.height >= MATCHED_ODDS_MIN, f"matched odds {m.height} < documented {MATCHED_ODDS_MIN}"

    # Favorite-side agreement: home is model-favored iff exp_margin > 0, and
    # market-favored iff close_puck_line_home < 0 (ESPN sign convention).
    mm = m.filter(pl.col("close_puck_line_home").is_not_null())
    assert mm.height >= MATCHED_ODDS_MIN
    agree = ((mm["exp_margin"] > 0) == (mm["close_puck_line_home"] < 0)).sum()
    agreement_rate = agree / mm.height
    assert agreement_rate >= FAVORITE_AGREEMENT_FLOOR, (
        f"favorite-side agreement {agree}/{mm.height} = {agreement_rate:.3f} below floor {FAVORITE_AGREEMENT_FLOOR}"
    )

    # Closing total as an over/under side: P(over the line) under a Poisson around exp_total, scored
    # against whether the game went over (see TOTAL_OVER_BRIER_FLOOR). A gross-error sanity guard on
    # 12 games; the level check is test_pregame_total_is_unbiased_against_realized_goals.
    mt = m.filter(pl.col("close_total").is_not_null())
    assert mt.height >= MATCHED_ODDS_MIN
    line = mt["close_total"].to_numpy()
    p_over = poisson.sf(np.floor(line), mt["exp_total"].to_numpy())
    went_over = (mt["actual_total"].to_numpy() > line).astype(float)
    over_brier = brier_score(went_over, p_over)
    assert over_brier < TOTAL_OVER_BRIER_FLOOR, (
        f"P(over the closing total) Brier {over_brier:.4f} does not beat the line's even odds {TOTAL_OVER_BRIER_FLOOR}"
    )


# --- In-game WP holdout gates (fit on 2011-2024, 15,956 games; held out 2025-2026) ---
#
# Written by tools/models/nhl_prediction/train_in_game_wp.py (2026-12-11, from the released
# nhl_pbp_full): every play of the 2025 and 2026 seasons (2026 complete, playoffs included)
# scored through nhl_in_game_win_prob with each game's pregame prior two ways -- the constant
# home-ice prior the published pbp columns use, and an as-of prior from the games before it --
# next to the 2026-11-13 model on the same plays. The decile table is the fixture; the scalar
# metrics are the report next to the trainer. Floors are the observed values rounded up
# (2026-11-13's floors: 0.075 overall, 0.03 pulled goalie); the overall-level floor is 0.002 above
# the worse observed level, so a refit that slips the level further fails (0.012 from the first
# 2026-12-11 fit's 0.0099, tightened to 0.008 from this fit's 0.0057). Never lower a floor to pass:
# re-derive it from a new run and say why here. Observed, constant / as-of prior:
#   worst decile |mean_pred - mean_actual|: 0.0323 / 0.0342. Rows per decile at least 2,039 /
#     47,619. Under the constant prior every game starts at 0.523, so the fixed 0.1-wide bins next
#     to it are thin and swing with the fit: this fit's 0.4-0.5 and 0.6-0.7 bins hold 2,039 and
#     5,644 rows (its intercept and overtime coefficient moved the tied overtime rows into 0.5-0.6),
#     and the 2026-11-13 model's thinnest held 56. The as-of prior keeps the 10,000-row check;
#     the constant prior's is 2,000 (owner sign-off 2026-12-11, NM-0316), and every bin keeps the floor
#   ECE by phase, P1-P3: at most 0.0158 / 0.0182; OT/SO (tied rows carry only the prior,
#     so the wins there are close to a coin flip): 0.0415 / 0.0372
#   pulled-goalie plays (n = 27,264 / 24,596; shootout attempts no longer read as pulls):
#     |mean_pred - mean_actual| 0.0103 / 0.0109 (the 2026-11-13 model: 0.0075 / 0.0094)
#   home up one in the last minute (n = 2,983 / 2,684): 0.0006 / 0.0029
#   every play, |mean_pred - mean_actual|: 0.0048 / 0.0057 (the refit under-predicts home wins;
#     the 2026-11-13 model: 0.0012 / 0.0000)
# The as-of prior run is a NEAR-holdout: the pbp `xg` it is built from comes from the xG model
# trained on 2010-2026, and `avg_xgf` was fit on 2022-23 .. 2025-26. The constant prior uses only
# `hfa`, fit on 2022-23, so no holdout outcome enters that run (the ledger's primary metric);
# the coefficients still came from training rows whose priors used those constants.
#
# These numbers are the report's, which the trainer wrote after scoring its own model file, so
# `wp_holdout` refuses a report whose model block is not the shipped artifact, and
# test_nhl_in_game_wp_reproduces_the_golden_holdout_plays pins the shipped scorer's output on
# 30 of the scored plays: a changed model file fails both, a changed scorer (the finished-game
# rule, the design) fails the golden test. The partition test holds the report's game counts to
# tools/models/nhl_prediction/in_game_wp_nhl_partition.parquet.
OVERALL_DECILE_FLOOR = 0.035
REGULATION_PHASE_ECE_FLOOR = 0.025
OT_PHASE_ECE_FLOOR = 0.05
PULLED_GOALIE_CALIBRATION_FLOOR = 0.02
LATE_LEAD_CALIBRATION_FLOOR = 0.005
OVERALL_LEVEL_FLOOR = 0.008
DECILE_MIN_ROWS = {"constant_prior": 2_000, "asof_prior": 10_000}
WP_PRIORS = ("constant_prior", "asof_prior")
WP_REPORT = FIXTURES_DIR.parents[2] / "tools" / "models" / "nhl_prediction" / "in_game_wp_nhl_holdout.json"


def _shipped_in_game_wp_model() -> dict:
    """The model file ``nhl_in_game_win_prob`` scores with, read as the scorer reads it."""
    from sportsdataverse.nhl import nhl_market

    nhl_market._load_in_game_wp_artifact.cache_clear()
    return nhl_market._load_in_game_wp_artifact(get_constants("nhl").in_game_wp_artifact)


@pytest.fixture(scope="module")
def wp_holdout() -> dict:
    report = json.loads(WP_REPORT.read_text(encoding="utf-8"))
    # the gates below read the report: hold it to the model file the package ships
    assert report["model"] == _shipped_in_game_wp_model(), (
        "nhl_in_game_wp.json is not the model in_game_wp_nhl_holdout.json scored: rerun train_in_game_wp.py"
    )
    return report["holdout"]


def test_in_game_wp_report_scored_the_shipped_model(wp_holdout):
    assert set(wp_holdout) == set(WP_PRIORS)


def test_in_game_wp_report_compared_with_the_pinned_baseline():
    # "previous" is the 2026-11-13 model the trainer reads from this fixture, not whatever file it overwrites
    report = json.loads(WP_REPORT.read_text(encoding="utf-8"))
    baseline = json.loads((FIXTURES_DIR / "in_game_wp_baseline_2026_11_13.json").read_text(encoding="utf-8"))
    assert report["previous_model"] == baseline


def test_nhl_in_game_wp_reproduces_the_golden_holdout_plays():
    from sportsdataverse.nhl.nhl_market import nhl_in_game_win_prob

    _shipped_in_game_wp_model()  # a fresh read of the model file
    golden = pl.read_parquet(FIXTURES_DIR / "in_game_wp_golden_plays.parquet")
    assert golden.height == 30 and golden["case"].n_unique() == 15
    for prior in golden["pregame_home_prob"].unique().to_list():
        rows = golden.filter(pl.col("pregame_home_prob") == prior)
        got = nhl_in_game_win_prob(rows, prior)["home_win_prob"].to_numpy()
        np.testing.assert_allclose(got, rows["home_win_prob"].to_numpy(), rtol=0, atol=1e-12)


def test_in_game_wp_partition_matches_the_fit(wp_holdout):
    part = pl.read_parquet(WP_REPORT.parent / "in_game_wp_nhl_partition.parquet")
    train, holdout = part.filter(pl.col("split") == "train"), part.filter(pl.col("split") == "holdout")
    assert part.height == part["game_id"].n_unique()  # no game in both splits
    assert train.height == _shipped_in_game_wp_model()["n_games"]
    assert holdout.height == wp_holdout["constant_prior"]["games"]
    assert holdout["has_asof_prior"].sum() == wp_holdout["asof_prior"]["games"]
    assert train["season"].max() < holdout["season"].min()


@pytest.mark.parametrize("prior", WP_PRIORS)
def test_in_game_wp_overall_level(prior, wp_holdout):
    refit = wp_holdout[prior]["refit"]
    dev = abs(refit["mean_pred"] - refit["mean_actual"])
    assert dev <= OVERALL_LEVEL_FLOOR, f"overall |mean_pred - mean_actual| {dev:.4f} above floor"


@pytest.mark.parametrize("prior", WP_PRIORS)
def test_in_game_wp_calibration_by_predicted_decile(prior, wp_holdout):
    cal = pl.read_parquet(FIXTURES_DIR / "in_game_wp_holdout_calibration.parquet").filter(
        (pl.col("prior") == prior) & (pl.col("model") == "refit") & (pl.col("slice") == "all")
    )
    assert cal.height == 10
    assert cal["n"].min() > DECILE_MIN_ROWS[prior]
    dev = (cal["mean_pred"] - cal["mean_actual"]).abs()
    assert dev.max() <= OVERALL_DECILE_FLOOR, f"max per-decile deviation {dev.max():.4f} above floor"


@pytest.mark.parametrize("prior", WP_PRIORS)
def test_in_game_wp_calibration_by_phase(prior, wp_holdout):
    phases = wp_holdout[prior]["refit"]["by_phase"]
    assert set(phases) == {"P1", "P2", "P3 to 5:00", "P3 last 5:00", "OT/SO"}
    for name, m in phases.items():
        floor = OT_PHASE_ECE_FLOOR if name == "OT/SO" else REGULATION_PHASE_ECE_FLOOR
        assert m["n"] > 10_000
        assert m["ece"] <= floor, f"{name} ECE {m['ece']:.4f} above floor {floor}"


@pytest.mark.parametrize("prior", WP_PRIORS)
def test_in_game_wp_calibration_pulled_goalie_and_late_lead(prior, wp_holdout):
    refit = wp_holdout[prior]["refit"]
    pulled, lead = refit["pulled_goalie"], refit["home_up_one_last_minute"]
    assert pulled["n"] > 10_000 and lead["n"] > 1_000
    dev = abs(pulled["mean_pred"] - pulled["mean_actual"])
    assert dev <= PULLED_GOALIE_CALIBRATION_FLOOR, f"pulled-goalie deviation {dev:.4f} above floor"
    dev = abs(lead["mean_pred"] - lead["mean_actual"])
    assert dev <= LATE_LEAD_CALIBRATION_FLOOR, f"home-up-one-late deviation {dev:.4f} above floor"


@pytest.mark.parametrize("prior", WP_PRIORS)
def test_in_game_wp_refit_beats_the_previous_model(prior, wp_holdout):
    h = wp_holdout[prior]
    assert h["n_rows_unscored"] == 0
    # game-clustered bootstrap 95% CI of refit minus previous: wholly below zero
    for metric in ("brier", "log_loss"):
        lo, hi = h["refit_minus_previous_ci95"][metric]
        assert lo < hi < 0, f"{metric} CI [{lo:.5f}, {hi:.5f}] does not exclude no improvement"
        assert h["refit"][metric] < h["previous"][metric]


# --- Task 4.2: player-props backtest gate (2024 season) ---------------------------
#
# Built by tools/models/nhl_prediction/build_player_props_backtest_fixture.py:
# nhl_player_props(2024, stats=("shots","points")) is joined back to the
# realized load_nhl_skater_boxscores values for the SAME player-game.
# Leakage scope (see nhl_player_props's module docstring): the per-player USAGE
# rate IS strictly as-of (expanding mean over strictly-prior games), but the
# opponent matchup / game-script MULTIPLIERS read a single FULL-SEASON ratings
# snapshot here (as_of_date=None) -- a documented second-order approximation on
# the dominant usage term, NOT a per-projected-game as-of rating. So this gate
# validates the projection's realized accuracy, not a fully-leakproof forecast.
# 2024 is used (not 2023) because load_nhl_skater_boxscores only publishes
# seasons >= 2024 -- documented in the fixtures README.
#
# ESPN propbets lines are confirmed unavailable for every NHL game tried
# (see the fixtures README), so the plan's "MAE vs propbets_line where
# available" check has no matching player and is skipped (documented, not
# fabricated); p_over calibration instead uses a synthetic fixed line (the
# stat's own realized median + 0.5, avoiding integer ties) as a substitute.
#
# Observed at gate-authoring time (2026-07-08), n=50389 matched player-games
# per stat:
#   MAE(proj_mean, realized shots)  = 1.0676
#   MAE(proj_mean, realized points) = 0.5308
#   max |mean_pred - mean_actual| (p_over calibration, either stat) = 0.0599
# A Gaussian p_over (Phi((line-mean)/sd)) was tried first and found
# systematically overconfident (worst-bucket deviation ~0.17); switching to
# a Poisson survival function (count data is non-negative and right-skewed,
# not Gaussian) cut that to 0.0599 -- a genuine model fix, not a tuned floor.
SHOTS_MAE_FLOOR = 1.10
POINTS_MAE_FLOOR = 0.55
PROPS_CALIBRATION_FLOOR = 0.065


def test_player_props_shots_mae():
    mae_df = pl.read_parquet(FIXTURES_DIR / "player_props_mae_2024.parquet")
    row = mae_df.filter(pl.col("stat") == "shots").row(0, named=True)
    assert row["n"] > 10000
    assert row["mae"] <= SHOTS_MAE_FLOOR, f"shots MAE {row['mae']:.4f} above floor {SHOTS_MAE_FLOOR}"


def test_player_props_points_mae():
    mae_df = pl.read_parquet(FIXTURES_DIR / "player_props_mae_2024.parquet")
    row = mae_df.filter(pl.col("stat") == "points").row(0, named=True)
    assert row["n"] > 10000
    assert row["mae"] <= POINTS_MAE_FLOOR, f"points MAE {row['mae']:.4f} above floor {POINTS_MAE_FLOOR}"


def test_player_props_p_over_calibration():
    cal = pl.read_parquet(FIXTURES_DIR / "player_props_p_over_calibration_2024.parquet")
    assert cal.height > 0
    dev = (cal["mean_pred"] - cal["mean_actual"]).abs()
    assert dev.max() <= PROPS_CALIBRATION_FLOOR, f"max p_over calibration deviation {dev.max():.4f} above floor"


def test_nhl_game_total_matches_nhl_predict_games_exp_total():
    # DRY guard (Task 4.2 interface): nhl_game_total is a thin re-export of
    # nhl_predict_games's exp_total for the same input -- one implementation.
    from sportsdataverse.nhl.nhl_market import nhl_predict_games
    from sportsdataverse.nhl.nhl_player_props import nhl_game_total

    games = pl.DataFrame(
        {
            "game_id": ["1", "2"],
            "home_team": ["TOR", "BOS"],
            "away_team": ["BOS", "TOR"],
            "neutral_site": [False, False],
        }
    )
    ratings = pl.DataFrame(
        {
            "team": ["TOR", "BOS"],
            "adj_xgf": [2.9, 2.6],
            "adj_xga": [2.3, 2.4],
        }
    )
    predict_out = nhl_predict_games(games, ratings)
    total_out = nhl_game_total(games, ratings)
    assert total_out.columns == ["game_id", "exp_total"]
    merged = predict_out.join(total_out, on="game_id", suffix="_re")
    assert (merged["exp_total"] - merged["exp_total_re"]).abs().max() < 1e-9
