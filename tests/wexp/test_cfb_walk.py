"""Cross-check the CFB walk on the archived 2015 and 2024 quote and schedule samples."""

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.wexp.backtest import elo_predictor, run_backtest
from sportsdataverse.wexp.baselines import baseline_probs, score_baselines
from sportsdataverse.wexp.elo import elo_ratings
from sportsdataverse.wexp.engines import response_ridge_vintages, ridge_margin_vintages
from sportsdataverse.wexp.features import carry_forward_weights, sos_sor_vintages
from sportsdataverse.wexp.market import fair_win_probs, moneyline_pair_prob, prob_from_american
from sportsdataverse.wexp.oracle_market import cfb_market_oracle_from_lines
from sportsdataverse.wexp.scoring import score_probs
from sportsdataverse.wexp.store import VintageStore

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


def test_later_schedule_rows_cannot_change_walk(cfb_oracle):
    early = (pl.col("season") == 2015) | (pl.col("week") <= 3)
    full, _ = run_backtest(cfb_oracle, elo_predictor(), model_id="elo")
    prefix, _ = run_backtest(cfb_oracle.filter(early), elo_predictor(), model_id="elo")
    assert 0 < prefix.height < full.height
    assert_frame_equal(prefix, full.filter(early), check_exact=True)


def test_elo_pregame_never_uses_the_current_result(cfb_oracle):
    games = cfb_oracle.sort("season", "week", maintain_order=True)
    prefix = games.filter((pl.col("season") == 2015) | (pl.col("week") <= 4))
    cutoff = prefix["game_id"][-1]
    withheld = prefix.with_columns(home_margin=pl.when(pl.col("game_id") != cutoff).then(pl.col("home_margin")))
    cols = ["game_id", "home_elo_pre", "away_elo_pre", "p_home"]
    assert_frame_equal(
        elo_ratings(withheld).select(cols), elo_ratings(games).head(prefix.height).select(cols), check_exact=True
    )


def test_home_and_market_baselines_keep_their_own_membership(cfb_oracle):
    probs = baseline_probs(cfb_oracle)
    briers = score_baselines(probs).filter((pl.col("metric") == "brier") & (pl.col("season") == -1))
    for model, source, n in (
        ("home_rule", "game_id", 799),
        ("market_close", "p_close", 783),
        ("market_open", "spread_open", 660),
    ):
        column = f"p_{model}"
        expected = set(cfb_oracle.drop_nulls(source)["game_id"])
        assert set(probs.drop_nulls(column)["game_id"]) == expected
        assert len(expected) == n
        for label in ("all", "lined"):
            sample = probs if label == "all" else probs.drop_nulls("p_close")
            values = sample.drop_nulls(column).select((pl.col(column) - pl.col("home_win")) ** 2).to_series()
            row = briers.filter((pl.col("model_id") == model) & (pl.col("week_slice") == label))
            assert row["n"].item() == len(values)
            assert row["value"].item() == pytest.approx(values.mean())


def test_scoring_ignores_missing_quotes_and_outcomes_in_each_season(cfb_oracle):
    # The same missing close can come back as NaN after a pandas round trip.
    incomplete = cfb_oracle.with_columns(
        p_close=pl.col("p_close").fill_null(float("nan")),
        home_win=pl.when(pl.col("game_id") != "400756903").then(pl.col("home_win")),
    )
    rows = score_probs(
        incomplete, "p_close", league="cfb", model_id="close", variant_hash="test", vintage_policy="observed"
    )
    assert rows["value"].is_finite().all()
    known = cfb_oracle.drop_nulls("p_close").filter(pl.col("game_id") != "400756903")
    for season in (-1, 2015, 2024):
        sample = known if season == -1 else known.filter(pl.col("season") == season)
        assert rows.filter(pl.col("season") == season)["n"].to_list() == [sample.height] * 4


def test_two_sided_moneylines_need_finite_quotes(cfb_oracle):
    pair = cfb_oracle.filter(pl.col("game_id") == "400756903").row(0, named=True)
    home, away = pair["ml_home_close"], pair["ml_away_close"]
    assert (home, away) == (-37500, 12500)
    raw = [37500 / 37600, 100 / 12600]
    probs, reason = fair_win_probs(prob_from_american(home), prob_from_american(away))
    assert reason is None
    assert probs == pytest.approx([value / sum(raw) for value in raw])
    assert moneyline_pair_prob(home, away) == pytest.approx(pair["p_close_ml"])
    assert fair_win_probs(raw[0], None)[0] is None
    for invalid in (float("inf"), float("-inf"), float("nan")):
        with pytest.raises(ValueError, match="finite"):
            moneyline_pair_prob(home, invalid)


def test_many_books_share_one_schedule_row(cfb_oracle):
    lines = pl.read_parquet(_FIXTURES / "cfb_line_odds_sample.parquet")
    schedule = pl.read_parquet(_FIXTURES / "cfb_schedule_sample.parquet")
    assert cfb_oracle.height == cfb_oracle["game_id"].n_unique() == schedule.height
    keys = cfb_oracle.select("game_id", "home_team_id", "away_team_id")
    raw = schedule.select("game_id", "home_id", "away_id").cast(pl.String)
    assert set(keys.rows()) == set(raw.rows())
    quotes = lines.filter((pl.col("game_id") == 400757072) & (pl.col("market_type") == "money_line"))
    assert quotes["book"].n_unique() == 17
    game = cfb_oracle.filter(pl.col("game_id") == "400757072")
    assert game.select("home_team", "away_team").rows() == [("Oregon", "California")]
    for side, team in (("home", "ORE"), ("away", "CAL")):
        assert game[f"ml_{side}_close"].item() == quotes.filter(pl.col("abbr") == team)["odds"].median()

    # Withhold only Oregon's moneyline. The other side and the spread
    # remain usable observations, but there is no longer a two-way pair.
    missing = (pl.col("game_id") == 400757072) & (pl.col("market_type") == "money_line") & (pl.col("abbr") == "ORE")
    partial = cfb_market_oracle_from_lines(
        lines.with_columns(odds=pl.when(missing).then(float("nan")).otherwise(pl.col("odds"))),
        schedule.filter(pl.col("game_id") == 400757072),
    )
    assert partial["ml_home_close"].item() is None
    assert partial["ml_away_close"].item() == game["ml_away_close"].item()
    assert partial["p_close_ml"].item() is None
    assert partial["p_close"].item() == pytest.approx(game["p_close_spread"].item())


def test_returning_weight_keys_and_fade_match_capture():
    returning = pl.read_parquet(_FIXTURES / "cfb_returning_sample.parquet")
    talent = pl.read_parquet(_FIXTURES / "cfb_talent_sample.parquet")
    keys = ["season", "team_id"]
    assert returning.join(talent, on=keys, validate="1:1").height == 422
    weights = carry_forward_weights(returning)
    assert weights.height == 5 * returning.height
    assert weights.select(*keys, "week").is_duplicated().sum() == 0
    observed = {(year, str(team)): value for year, team, value in returning.select(*keys, "overall_returning").rows()}
    for season, team, week, value in weights.iter_rows():
        assert value == pytest.approx((0.5 + 0.35 * observed[season, team]) * (5 - week) / 4)
    with pytest.raises(ValueError, match="duplicate"):
        carry_forward_weights(pl.concat([returning, returning.head(1)]))


def test_store_protects_registered_cutoffs_and_entities():
    ratings = pl.read_parquet(_FIXTURES / "cfb_ratings_weekly_sample.parquet")
    store = VintageStore()
    store.register("weekly", ratings, entity_key="team_id", week_semantics="through")
    first = ratings.filter(pl.col("through_week") == 1).select("season", "team_id", "through_week", "adj_net")
    games = first.rename({"through_week": "week"}).drop("adj_net")
    snapshots = ratings.drop("through_week").with_columns(as_of_week=ratings["through_week"] + 1)
    store.register("snapshots", snapshots, entity_key="team_id")
    snapshots.drop_in_place("adj_net")
    store.table("weekly").drop_in_place("adj_net")
    for name in ("weekly", "snapshots"):
        on = {"team_id": "team_id"}
        early = store.join_asof(games, name, on=on)
        assert early["as_of_week"].null_count() == games.height > 0
        served = store.join_asof(games.with_columns(week=pl.col("week") + 1), name, on=on)
        assert served["as_of_week"].to_list() == [2] * games.height
        assert served["adj_net"].equals(first["adj_net"])
    with pytest.raises(ValueError, match="null vintage"):
        store.register("missing", snapshots.head(1).with_columns(pl.lit(None).alias("team_id")), entity_key="team_id")
