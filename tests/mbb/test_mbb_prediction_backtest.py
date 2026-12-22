"""Backtest harness for the MBB prediction stack.

Task 0.4: the as-of-date leakage split + the shared ``oracle_corpus`` fixture.
Task 2.3: the pregame gates (win-prob Brier vs ESPN-BPI, spread/total MAE vs
the closing line) over a weekly as-of walk of the 2024 season.
"""

from __future__ import annotations

import datetime
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mbb.mbb_game_predict import mbb_predict_games
from sportsdataverse.mbb.mbb_prediction_constants import (
    as_of_ratings_split,
    brier_score,
    mae,
    spearman_corr,
)
from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, adjust_tempo, raw_game_efficiency

# The 2024 fixture has one game whose box score shows 0 turnovers under every key, which
# raw_game_efficiency drops with a warning; tests/mbb/test_mbb_team_ratings.py asserts it.
pytestmark = pytest.mark.filterwarnings(r"ignore:raw_game_efficiency\x3a dropped:UserWarning")

FIX_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "mbb_prediction"

_CORE_FIXTURES = ("results_2024", "team_box_2024", "torvik_2024")
_OPTIONAL_FIXTURES = (
    "espn_predictor_sample",
    "espn_odds_sample",
    "espn_bpi_2024",
    "pbp_sample_2024",
    "ncaa_tourney_2024",
)

# A game enters the backtest only when both teams have this many prior games at
# the as-of date (data sufficiency for the in-season engine, mirrors
# tools/models/mbb_prediction/fit_pregame.py, its MIN_PRIOR_GAMES).
_MIN_PRIOR_GAMES = 8


@pytest.fixture
def oracle_corpus() -> dict[str, pl.DataFrame]:
    """Load the committed Task-0.1 oracle fixtures into a dict keyed by name.

    The three core fixtures (results / team_box / torvik) are always present;
    the ESPN per-game samples are loaded when present (captured in Phase 2/4).
    """
    corpus: dict[str, pl.DataFrame] = {}
    for name in (*_CORE_FIXTURES, *_OPTIONAL_FIXTURES):
        path = FIX_DIR / f"{name}.parquet"
        if path.exists():
            corpus[name] = pl.read_parquet(path)
    return corpus


def test_as_of_ratings_split_excludes_same_and_future():
    df = pl.DataFrame(
        {
            "game_id": ["a", "b", "c"],
            "date": [
                datetime.date(2024, 1, 1),
                datetime.date(2024, 1, 10),
                datetime.date(2024, 1, 20),
            ],
        }
    )
    out = as_of_ratings_split(df, datetime.date(2024, 1, 10))
    # strictly before cutoff: the 2024-01-10 game (same day) and later are excluded
    assert out["game_id"].to_list() == ["a"]


def test_oracle_corpus_core_fixtures_nonempty(oracle_corpus):
    for name in _CORE_FIXTURES:
        assert name in oracle_corpus, f"missing core fixture {name}"
        assert oracle_corpus[name].height > 0, f"empty core fixture {name}"


def test_oracle_corpus_id_columns_are_utf8(oracle_corpus):
    results = oracle_corpus["results_2024"]
    for col in ("game_id", "home_team_id", "away_team_id"):
        assert results.schema[col] == pl.Utf8
    assert oracle_corpus["torvik_2024"].schema["team_id"] == pl.Utf8


# weekly_backtest's first two weekly cutoffs (2023-11-13 and -20: 464 and 861 prior games, solved without a
# prior) leave adj_net moving at the solver's cap, which warns
# RatingsConvergenceWarning; tests/common/test_ratings_iterative.py::test_cap_with_adj_net_still_moving_warns
# asserts that warning. Those cutoffs feed no gated row: no team has the _MIN_PRIOR_GAMES (8) prior games yet.
# The filter matches the message, not the cutoff, so a later weekly solve that stopped converging would be
# silenced here too; only the tests without the fixture (which carry no filter) would still fail on one.
_ADJ_NET_STILL_MOVING = pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)


@pytest.fixture(scope="module")
def weekly_backtest() -> pl.DataFrame:
    """As-of pregame predictions for the 2024 season, weekly cutoffs.

    Ratings for each game are built from games strictly before the Monday of
    the game's week (cutoff <= game date, so the strictly-before rule holds).
    One row per eligible game: the ``mbb_predict_games`` output columns plus
    ``actual_margin`` / ``actual_total``.
    """
    results = pl.read_parquet(FIX_DIR / "results_2024.parquet").with_columns(
        pl.col("date").dt.truncate("1w").alias("cutoff")
    )
    box = pl.read_parquet(FIX_DIR / "team_box_2024.parquet")
    frames = []
    for (cutoff,), week in results.group_by("cutoff", maintain_order=True):
        prior = results.filter(pl.col("date") < cutoff)
        if prior.height < 300:  # engine has nothing useful in the opening days
            continue
        eff = raw_game_efficiency(prior, box.filter(pl.col("game_date") < cutoff))
        counts = eff.group_by("team_id").agg(pl.len().alias("n"))
        ratings = (
            adjust_efficiency(eff)
            .join(adjust_tempo(eff), on=["season", "team_id"])
            .select("team_id", "adj_o", "adj_d", "adj_em", "adj_tempo", "games")
        )
        preds = mbb_predict_games(week.select("game_id", "home_team_id", "away_team_id", "neutral_site"), ratings)
        frames.append(
            preds.join(
                week.select(
                    "game_id",
                    "neutral_site",
                    (pl.col("home_score") - pl.col("away_score")).cast(pl.Float64).alias("actual_margin"),
                    (pl.col("home_score") + pl.col("away_score")).cast(pl.Float64).alias("actual_total"),
                ),
                on="game_id",
            )
            .join(counts.rename({"team_id": "home_team_id", "n": "home_n"}), on="home_team_id", how="left")
            .join(counts.rename({"team_id": "away_team_id", "n": "away_n"}), on="away_team_id", how="left")
        )
    return pl.concat(frames).filter(
        (pl.col("home_n") >= _MIN_PRIOR_GAMES)
        & (pl.col("away_n") >= _MIN_PRIOR_GAMES)
        & pl.col("exp_margin").is_not_null()
    )


@_ADJ_NET_STILL_MOVING
def test_pregame_brier_beats_espn_bpi(weekly_backtest, oracle_corpus):
    """Task 2.3 gate: win-prob Brier <= ESPN-BPI predictor Brier + 0.01.

    Observed at fit time (weekly walk): ours 0.2006 vs ESPN 0.2031 (n=218).
    """
    pred = oracle_corpus["espn_predictor_sample"]
    j = weekly_backtest.join(pred.select("game_id", pl.col("home_win_prob").alias("espn_p")), on="game_id", how="inner")
    assert j.height >= 150, f"backtest/predictor intersection too small: {j.height}"
    y = (j.get_column("actual_margin").to_numpy() > 0).astype(float)
    b_ours = brier_score(y, j.get_column("home_win_prob").to_numpy())
    b_espn = brier_score(y, j.get_column("espn_p").to_numpy())
    assert b_ours <= b_espn + 0.01, f"brier ours={b_ours:.5f} espn={b_espn:.5f}"


@_ADJ_NET_STILL_MOVING
def test_pregame_spread_mae_vs_closing_line(weekly_backtest, oracle_corpus):
    """Task 2.3 gate: exp_margin within 2.5 points MAE of the closing spread.

    Observed at fit time (weekly walk): 1.95 (n=218). ESPN quotes the home
    spread with negative = home favored, so the comparable margin is its
    negation.
    """
    odds = oracle_corpus["espn_odds_sample"]
    j = weekly_backtest.join(odds, on="game_id", how="inner")
    assert j.height >= 150, f"backtest/odds intersection too small: {j.height}"
    m = mae(j.get_column("exp_margin").to_numpy(), -j.get_column("close_spread_home").to_numpy())
    assert m <= 2.5, f"spread MAE vs close = {m:.3f}"


def test_sos_spearman_vs_espn_bpi(oracle_corpus):
    """Task 4.3 gate: Spearman(our SoS, ESPN BPI SoS) >= 0.9 on 2024.

    Observed at build time: 0.9229 (n=362). BPI's ``sospast`` VALUE is
    oriented smaller = harder, so the rank (negated: higher = harder) is the
    orientation-comparable series.
    """
    results, box = oracle_corpus["results_2024"], oracle_corpus["team_box_2024"]
    adj = adjust_efficiency(raw_game_efficiency(results, box)).with_columns(
        pl.col("adj_em").rank(method="min", descending=True).over("season").cast(pl.Int64).alias("rank")
    )
    sos = strength_of_schedule(results, adj)
    j = sos.join(
        oracle_corpus["espn_bpi_2024"].select("team_id", pl.col("sos_rank").alias("bpi_sos_rank")),
        on="team_id",
        how="inner",
    )
    assert j.height >= 300, f"SoS/BPI intersection too small: {j.height}"
    rho = spearman_corr(j.get_column("sos").to_numpy(), -j.get_column("bpi_sos_rank").to_numpy())
    assert rho >= 0.9, f"SoS spearman vs BPI = {rho:.4f}"


def test_ratings_track_espn_bpi_2024(oracle_corpus):
    """Ratings gate: opponent-adjusted efficiency against ESPN's published BPI, all 362 teams.

    Observed 2026-12-22 (Pearson): net 0.9877, offense 0.9878, defense -0.9818 (ours counts points
    allowed, ESPN's part rises with a better defense). Without the opponent adjustment the net
    correlation falls to 0.8358. The fixture's BPI values equal the ``espn_mbb_team_power_index``
    release row for row.
    """
    raw = raw_game_efficiency(oracle_corpus["results_2024"], oracle_corpus["team_box_2024"])
    j = adjust_efficiency(raw).join(oracle_corpus["espn_bpi_2024"], on="team_id", how="inner")
    assert j.height == 362
    net, offense, defense, raw_net = j.select(
        pl.corr("adj_em", "bpi"),
        pl.corr("adj_o", "bpi_offense").alias("offense"),
        pl.corr("adj_d", "bpi_defense").alias("defense"),
        pl.corr(pl.col("raw_o") - pl.col("raw_d"), pl.col("bpi")).alias("raw"),
    ).row(0)
    assert net >= 0.985, net
    assert offense >= 0.985, offense
    assert defense <= -0.98, defense
    assert net > raw_net + 0.1, (net, raw_net)


@_ADJ_NET_STILL_MOVING
def test_neutral_site_calibration_slope(weekly_backtest):
    """Task 6.2 gate: win-prob calibration slope in [0.9, 1.1] on neutral courts.

    The plan's tournament-advancement calibration, evaluated on a sample with
    statistical power: the slope estimator on the 67 NCAA-tournament games
    alone has bootstrap SE 0.31 (CI [0.51, 1.74]) -- the +-0.1 band cannot be
    resolved there. All 413 neutral-site games of the weekly as-of walk
    (conference tournaments, MTEs, AND the NCAA tournament) measure the same
    thing -- teams given P win at ~P rate with no home court -- with adequate
    power. Observed at build time: 1.0295 (tournament-only point estimate
    1.177 +- 0.31; all-games slope 0.9861, n=4283).
    """
    neutral = weekly_backtest.filter(pl.col("neutral_site") == True)  # noqa: E712
    assert neutral.height >= 300, f"neutral-site sample too small: {neutral.height}"
    p = neutral.get_column("home_win_prob").to_numpy()
    y = (neutral.get_column("actual_margin").to_numpy() > 0).astype(float)
    slope = float(np.polyfit(p, y, 1)[0])
    assert 0.9 <= slope <= 1.1, f"neutral-site calibration slope = {slope:.4f}"


def test_bracketology_seed_order_vs_committee(oracle_corpus):
    """Task 5.3 gate: Spearman(resume_score order, actual seed) >= 0.9.

    Oracle swap (documented): bracketmatrix.com's 2024 archive is unreachable
    (self-signed TLS, no archive links), so the gate compares against the
    ACTUAL 2024 committee seed list -- a strictly stronger reference than a
    consensus of predictions. Resume is computed as of Selection Sunday
    (games before 2024-03-19) so no tournament result leaks into it.
    Observed at build time: 0.9382 (68/68 matched).
    """
    from sportsdataverse.mbb.mbb_bracketology import project_bracket

    cutoff = datetime.date(2024, 3, 19)
    results = oracle_corpus["results_2024"].filter(pl.col("date") < cutoff)
    box = oracle_corpus["team_box_2024"].filter(pl.col("game_date") < cutoff)
    ratings = adjust_efficiency(raw_game_efficiency(results, box)).with_columns(
        pl.col("adj_em").rank(method="min", descending=True).over("season").cast(pl.Int64).alias("rank"),
        ((pl.col("adj_em") - pl.col("adj_em").mean().over("season")) / pl.col("adj_em").std().over("season")).alias(
            "adj_em_z"
        ),
    )
    resume = strength_of_schedule(results, ratings).join(
        ratings.select("season", "team_id", "adj_em_z"), on=["season", "team_id"], how="inner"
    )
    field = project_bracket(resume, auto_bids=set())
    seeds = oracle_corpus["ncaa_tourney_2024"].group_by("team_id").agg(pl.col("seed").min())
    j = field.join(seeds, on="team_id", how="inner")
    assert j.height == 68, f"actual field teams matched: {j.height}"
    rho = spearman_corr(-j.get_column("resume_score").to_numpy(), j.get_column("seed").to_numpy())
    assert rho >= 0.9, f"resume-vs-seed spearman = {rho:.4f}"


# The Task 3.4 in-game decile gate (|mean_pred - mean_actual| <= 0.03 in every decile of every 25th play of 2024)
# is retired (owner decision 2026-11-06, #1104 option a). On that one sample it could not tell the 2026-11 refit
# (0.0326) from the booster it replaced (0.0298): game-clustered 90% bands 0.025-0.055 vs 0.019-0.051. And 2024
# is the season the pregame constants were fit on. Its replacement is the holdout gate on the full 2026 season, by
# period, live and final, under both serving priors (tools/models/mbb_prediction/wp_model_cards.py,
# tests/mbb/test_mbb_wp_model_cards.py).


@_ADJ_NET_STILL_MOVING
def test_pregame_total_mae_vs_closing_line(weekly_backtest, oracle_corpus):
    """Task 2.3 gate: exp_total within 3.5 points MAE of the closing total.

    Observed (weekly walk): 2.54 (n=218) on the season's own as-of average tempo with overtime scaled
    out; 2.90 on the fitted avg_tempo anchor it replaced.
    Also pins the calibration: mean(exp_total) within 2 points of the mean
    closing total (the seeded anchor was +6.4 biased before the fit).
    """
    odds = oracle_corpus["espn_odds_sample"]
    j = weekly_backtest.join(odds, on="game_id", how="inner")
    exp_t = j.get_column("exp_total").to_numpy()
    close_t = j.get_column("close_total").to_numpy()
    m = mae(exp_t, close_t)
    assert m <= 3.5, f"total MAE vs close = {m:.3f}"
    assert abs(float(np.mean(exp_t)) - float(np.mean(close_t))) <= 2.0
