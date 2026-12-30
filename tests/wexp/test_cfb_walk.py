"""Cross-check the CFB walk on the archived 2015 and 2024 quote and schedule samples."""

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.wexp.backtest import elo_predictor, run_backtest
from sportsdataverse.wexp.engines import response_ridge_vintages, ridge_margin_vintages
from sportsdataverse.wexp.features import sos_sor_vintages
from sportsdataverse.wexp.oracle_market import cfb_market_oracle_from_lines
from sportsdataverse.wexp.scoring import score_probs

_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "wexp"


@pytest.fixture(scope="module")
def cfb_oracle() -> pl.DataFrame:
    return cfb_market_oracle_from_lines(
        pl.read_parquet(_FIXTURES / "cfb_line_odds_sample.parquet"),
        pl.read_parquet(_FIXTURES / "cfb_schedule_sample.parquet"),
    )


def test_withholding_current_and_future_results_preserves_cfb_cutoff(cfb_oracle):
    # Ridge keys on the team columns. Use the ESPN IDs that the schedule joins expect.
    games = cfb_oracle.filter(pl.col("week") <= 4).with_columns(home_team="home_team_id", away_team="away_team_id")
    cutoff = (pl.col("season") == 2024) & (pl.col("week") >= 3)
    withheld = games.with_columns(
        pl.when(~cutoff).then(pl.col(name)).alias(name) for name in ("home_margin", "home_win")
    )
    assert withheld["home_margin"].null_count() > 0

    def through_week_three(frame):
        # A nine-season lookback reaches the other captured year. Week one must
        # therefore have a fit even before any 2024 game has been played.
        ratings = ridge_margin_vintages(frame, lam=10.0, history_seasons=9, season_decay=0.9)
        ratings = ratings.filter((pl.col("season") == 2024) & (pl.col("as_of_week") <= 3))
        strength = sos_sor_vintages(frame, ratings.with_columns(rating=pl.col("off_coef") - pl.col("def_coef")))
        return ratings.sort("as_of_week", "team_id"), strength.sort("as_of_week", "team_id")

    ratings, strength = through_week_three(games)
    unseen_ratings, unseen_strength = through_week_three(withheld)
    assert set(ratings["as_of_week"]) == {1, 2, 3}
    assert set(strength["as_of_week"]) == {2, 3}
    # Game 401628350 is Wisconsin's only remaining game in this slice at
    # week three. The Alabama rating for that week must be included.
    week_three = pl.col("as_of_week") == 3
    alabama = ratings.filter(week_three & (pl.col("team_id") == "333"))
    wisconsin = strength.filter(week_three & (pl.col("team_id") == "275"))
    assert wisconsin["sos_remaining"].item() == alabama.select(pl.col("off_coef") - pl.col("def_coef")).item()
    assert_frame_equal(ratings, unseen_ratings, check_exact=True)
    assert_frame_equal(strength, unseen_strength)


def test_cfb_backtest_scores_both_schedule_and_market_samples(cfb_oracle):
    probs, rows = run_backtest(cfb_oracle, elo_predictor(), model_id="elo")
    assert_frame_equal(probs.drop("p_home"), cfb_oracle, check_exact=True)
    lined = probs.drop_nulls("p_close")
    assert (probs.height, lined.height) == (799, 783)
    # Each slice owns its season and pooled denominators. The 16 unlined games
    # stay in the all-game scores but can never enter the market comparison.
    expected = [
        score_probs(
            sample,
            "p_home",
            league="cfb",
            model_id="elo",
            variant_hash="none",
            vintage_policy="observed",
            week_slice=label,
        )
        for label, sample in (("all", probs), ("lined", lined))
    ]
    assert_frame_equal(rows, pl.concat(expected), check_exact=True)


@pytest.mark.parametrize("limit", [None, 7.0])
def test_response_ratings_keep_the_calendar_when_a_week_has_no_rows(cfb_oracle, limit):
    # Replay each side's observed scoring margin. Withholding week four must preserve
    # its vintage and leave it identical to week five when no intervening response exists.
    games = cfb_oracle.filter((pl.col("season") == 2024) & (pl.col("week") <= 5))
    prior = games.filter(pl.col("week") < 4)
    responses = pl.concat(
        [
            prior.select(
                "game_id",
                off_team_id=pl.col(off),
                def_team_id=pl.col(defense),
                margin=pl.col("home_margin") * sign,
            )
            for off, defense, sign in (("home_team_id", "away_team_id", 1), ("away_team_id", "home_team_id", -1))
        ]
    )
    ratings = response_ridge_vintages(responses, games, lam=1.0, resp_col="margin", close_filter=limit)
    week4 = ratings.filter(as_of_week=4).drop("as_of_week").sort("team_id")
    week5 = ratings.filter(as_of_week=5).drop("as_of_week").sort("team_id")
    assert not week4.is_empty()
    assert_frame_equal(week4, week5, check_exact=True)
    if limit is not None:
        expected = response_ridge_vintages(
            responses.filter(pl.col("margin").abs() <= limit), games, lam=1.0, resp_col="margin"
        )
        assert_frame_equal(ratings.drop("close_filter"), expected.drop("close_filter"))
