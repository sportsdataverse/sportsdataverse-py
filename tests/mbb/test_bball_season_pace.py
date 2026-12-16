"""Tempo per regulation game and the season's own average pace (college, NBA, WNBA).

The 2024 fixtures (``mbb_prediction``, ``wbb_prediction``, ``nba_prediction``) carry ESPN's ``status_period`` and
``format_regulation_periods``; the box is the release's.
"""

from __future__ import annotations

import datetime as dt
import importlib
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.ratings import overtime_periods, season_pace
from sportsdataverse.mbb.mbb_game_predict import mbb_predict_games
from sportsdataverse.mbb.mbb_player_war import _war_stints
from sportsdataverse.nba.nba_game_predict import nba_predict_games, predict_margin

cbb = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")
pro = importlib.import_module("sportsdataverse.nba.nba_team_ratings")
FIX = Path(__file__).resolve().parents[1] / "fixtures"
#: league -> (results, box, engine module, engine kwargs, predictor).
LEAGUES = {
    "mens": ("mbb_prediction/results_2024", "mbb_prediction/team_box_2024", cbb, {"league": "mens"}, mbb_predict_games),
    "womens": (
        "wbb_prediction/results_2024",
        "wbb_prediction/team_box_2024",
        cbb,
        {"league": "womens"},
        mbb_predict_games,
    ),
    "nba": ("nba_prediction/results_2024", "nba_prediction/team_box_2024", pro, {"league_id": "00"}, nba_predict_games),
    "wnba": (
        "nba_prediction/wnba_results_2024",
        "nba_prediction/wnba_team_box_2024",
        pro,
        {"league_id": "10"},
        nba_predict_games,
    ),
}
CUTS = {
    "mens": dt.date(2024, 1, 8),
    "womens": dt.date(2024, 1, 8),
    "nba": dt.date(2024, 1, 8),
    "wnba": dt.date(2024, 7, 1),
}
#: Most points the later games' mean total may be off. NBA 2023-24 scoring fell during the season (fewer fouls called
#: from late January), so a January rating is 6.8 high there whatever the average pace.
MAX_BIAS = {"mens": 3.0, "womens": 3.0, "nba": 8.0, "wnba": 3.0}


def _eff(games: list[tuple[str, str, float, int]]) -> pl.DataFrame:
    """Both teams' rows of ``(team, opponent, possessions, overtimes)`` games."""
    rows = []
    for i, (a, b, poss, ot) in enumerate(games):
        for t, o in ((a, b), (b, a)):
            rows.append(
                {"game_id": str(i), "season": 2024, "team_id": t, "opp_team_id": o, "poss": poss, "ot_periods": ot}
            )
    return pl.DataFrame(rows)


def _tempo(eff: pl.DataFrame, **kwargs) -> dict[str, float]:
    out = cbb.adjust_tempo(eff, **kwargs)
    return dict(zip(out["team_id"], out["adj_tempo"], strict=True))


def test_overtime_is_scaled_out_of_tempo_and_pace():
    eff = _eff([("A", "B", 79.0, 1), ("A", "B", 79.0, 1)])
    assert _tempo(eff)["A"] == pytest.approx(79.0 * 40 / 45)  # 70.2, not 79
    for league_id, minutes in (("00", 48), ("10", 40)):
        pace = pro.adjust_pace(eff, league_id=league_id)
        assert pace["adj_pace"].to_list() == pytest.approx([79.0 * minutes / (minutes + 5)] * 2)
        assert pace["raw_pace"].to_list() == pytest.approx([79.0 * minutes / (minutes + 5)] * 2)


def test_tempo_does_not_depend_on_the_iteration_count_being_even():
    games = [("A", "B", 70.0, 0), ("B", "C", 66.0, 0), ("C", "A", 74.0, 2), ("C", "D", 61.0, 0), ("D", "A", 68.0, 1)]
    even, odd = _tempo(_eff(games), max_iter=200, tol=0.0), _tempo(_eff(games), max_iter=201, tol=0.0)
    assert even == pytest.approx(odd, abs=1e-9)
    paces = [
        pro.adjust_pace(_eff(games), max_iter=n, tol=0.0).sort("team_id")["adj_pace"].to_list() for n in (200, 201)
    ]
    assert paces[0] == pytest.approx(paces[1], abs=1e-9)


@pytest.mark.parametrize(
    ("period", "regulation", "overtimes"),
    [
        (2.0, 2.0, 0),
        (3.0, 2.0, 1),
        (4.0, 4.0, 0),
        (9.0, 4.0, 5),
        (0.0, 4.0, 0),
        (None, 4.0, 0),
        (4.0, None, 0),
        (float("nan"), 4.0, 0),
    ],
)
def test_overtime_periods(period, regulation, overtimes):
    # women's college changed from halves to quarters in 2015-16: four periods is 2OT before and regulation after
    sched = pl.DataFrame(
        {"status_period": [period], "format_regulation_periods": [regulation]},
        schema_overrides=dict.fromkeys(("status_period", "format_regulation_periods"), pl.Float64),
    )
    assert sched.select(overtime_periods(sched)).item() == overtimes
    assert sched.select("status_period").select(overtime_periods(sched.select("status_period"))).item() == 0


def test_season_pace_weights_by_games_and_needs_a_league():
    paces = {
        "team_id": list("ABCDEF"),
        "adj_pace": [80.0, 82.0, 78.0, 81.0, 79.0, 40.0],
        "games": [40, 40, 40, 40, 40, 1],
    }
    ratings = pl.DataFrame(paces)  # F is an exhibition team: one short game among 201
    assert season_pace(ratings, "adj_pace", 1.0) == pytest.approx((80.0 * 200 + 40.0) / 201)
    assert season_pace(ratings.drop("games"), "adj_pace", 99.9) == 99.9
    hole = ratings.with_columns(pl.when(pl.col("team_id") == "F").then(None).otherwise("adj_pace").alias("adj_pace"))
    assert season_pace(hole, "adj_pace", 1.0) == pytest.approx(80.0)
    assert season_pace(ratings.head(4), "adj_pace", 99.9) == 99.9
    unplayed = ratings.with_columns(pl.when(pl.col("team_id") == "F").then(None).otherwise("games").alias("games"))
    assert season_pace(unplayed, "adj_pace", 1.0) == pytest.approx(80.0)
    nan = pl.when(pl.col("team_id") == "F").then(float("nan")).otherwise("games").alias("games")
    assert season_pace(ratings.with_columns(nan), "adj_pace", 1.0) == pytest.approx(80.0)
    assert season_pace(ratings.with_columns(games=pl.lit(0)), "adj_pace", 99.9) == 99.9


@pytest.mark.filterwarnings("ignore:raw_game_efficiency")
@pytest.mark.parametrize("league", list(LEAGUES))
def test_real_overtime_games_reach_the_engine(league):
    results_path, box_path, engine, _, _ = LEAGUES[league]
    results, box = (pl.read_parquet(FIX / f"{p}.parquet") for p in (results_path, box_path))
    eff = engine.raw_game_efficiency(results, box)
    went_over = results.filter(pl.col("status_period") > pl.col("format_regulation_periods"))["game_id"]
    rated = set(eff["game_id"].to_list())
    over = set(eff.filter(pl.col("ot_periods") > 0)["game_id"].to_list())
    assert over == {g for g in went_over.to_list() if g in rated}
    assert len(over) >= 10


def test_player_lines_are_neutral_for_an_average_matchup(monkeypatch):
    # a WNBA of 80-possession teams: the pace factor is 1, so a line is the per-minute rate times the minutes.
    # On the fixed 95 it was 80 * 80 / 95 / 95 = 0.71.
    props = importlib.import_module("sportsdataverse.nba.nba_player_props")
    ratings = pl.DataFrame({"team_id": list("ABCDEF"), "adj_pace": [80.0] * 6, "games": [20] * 6})
    assert props.team_pace_projection("A", "B", ratings, league_id="10") == pytest.approx(80.0)
    days = [dt.date(2024, 6, d) for d in (1, 3, 5)]
    logs = pl.DataFrame(
        [
            {"game_id": f"{d}", "game_date": d, "player_id": f"{t}{i}", "team_id": t, "season_type": 2, "minutes": 40.0}
            | dict.fromkeys(("pts", "reb", "ast", "fg3m", "stl", "blk", "tov", "fgm", "ftm"), 10.0)
            for d in days
            for t in "AB"
            for i in range(5)
        ]
    ).with_columns(starter=pl.lit(True), player_name=pl.col("player_id"))
    monkeypatch.setattr(props, "_load_player_logs", lambda season, league_id: logs)
    monkeypatch.setattr(props, "_load_ratings", lambda season, league_id, as_of_date=None: ratings)
    out = props.nba_player_props(2024, "G", "A", "B", league_id="10", as_of_date=dt.date(2024, 6, 7))
    assert out.height == 10
    assert out["stat_pts_exp"].to_list() == pytest.approx([10.0] * 10)


def test_college_total_counts_the_average_overtime():
    teams = pl.DataFrame({"team_id": list("ABCDE")}).with_columns(
        adj_o=pl.lit(100.0), adj_d=pl.lit(100.0), adj_em=pl.lit(0.0), adj_tempo=pl.lit(70.0), games=pl.lit(20)
    )
    games = pl.DataFrame({"game_id": ["1"], "home_team_id": ["A"], "away_team_id": ["B"]})
    for league, length in (("mens", 1.0085), ("womens", 1.0062)):
        assert mbb_predict_games(games, teams, league=league)["exp_total"].item() == pytest.approx(140.0 * length)


def test_the_published_pace_prior_does_not_follow_avg_tempo():
    # WBB 2004-2008 win probabilities are published on 71.8212 possessions a team-game
    assert importlib.import_module("sportsdataverse.mbb.mbb_win_prob")._PACE_PRIOR_POSS == 71.8212


def _ratings(league: str, results: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    _, _, engine, kwargs, _ = LEAGUES[league]
    adjust = engine.adjust_tempo if engine is cbb else engine.adjust_pace
    eff = engine.raw_game_efficiency(results, box)
    return engine.adjust_efficiency(eff, **kwargs).join(adjust(eff, **kwargs), on=["season", "team_id"])


@pytest.mark.filterwarnings("ignore:raw_game_efficiency")  # one men's game has a 0-turnover box
@pytest.mark.parametrize("league", list(LEAGUES))
def test_totals_of_later_games_are_level_and_read_no_later_game(league):
    results_path, box_path, _, kwargs, predict = LEAGUES[league]
    results, box = (pl.read_parquet(FIX / f"{p}.parquet") for p in (results_path, box_path))
    cut = CUTS[league]
    before, after = results.filter(pl.col("date") < cut), results.filter(pl.col("date") >= cut)
    ratings = _ratings(league, before, box)
    preds = predict(after.select("game_id", "home_team_id", "away_team_id", "neutral_site"), ratings, **kwargs)
    scored = preds.join(after, on="game_id").drop_nulls("exp_total")
    assert scored.height > 0.5 * after.height
    bias = scored.select((pl.col("exp_total") - pl.col("home_score") - pl.col("away_score")).mean()).item()
    # WNBA 2024 was 24 points low on the fixed 95-possession average
    assert abs(bias) < MAX_BIAS[league]

    # every later game's box doubled: the ratings, the season's average and the totals must not move
    later = after.get_column("game_id").to_list()
    count = ("field_goals_attempted", "free_throws_attempted", "turnovers", "team_score")
    is_later = pl.col("game_id").cast(pl.Utf8).is_in(later)
    doubled = box.with_columns(pl.when(is_later).then(pl.col(c) * 2).otherwise(pl.col(c)).alias(c) for c in count)
    assert not doubled.equals(box)
    again = predict(
        after.select("game_id", "home_team_id", "away_team_id", "neutral_site"),
        _ratings(league, before, doubled),
        **kwargs,
    )
    assert again.equals(preds)


def test_margin_keeps_its_own_divisor():
    # the season's average moves the total, not the margin or the win probability
    ratings = pl.DataFrame(
        {
            "team_id": list("ABCDE"),
            "adj_off_rtg": [105.0, 100.0, 100.0, 100.0, 100.0],
            "adj_def_rtg": [95.0, 100.0, 100.0, 100.0, 100.0],
            "adj_net_rtg": [10.0, 0.0, 0.0, 0.0, 0.0],
            "adj_pace": [80.0, 80.0, 80.0, 80.0, 80.0],
        }
    )
    games = pl.DataFrame({"game_id": ["1"], "home_team_id": ["A"], "away_team_id": ["B"], "neutral_site": [True]})
    out = nba_predict_games(games, ratings, league_id="10").row(0, named=True)
    assert out["exp_margin"] == pytest.approx(10.0 * 80.0 * 80.0 / 95.0 / 100.0)
    margin = predict_margin(10.0, 0.0, home_pace=80.0, away_pace=80.0, neutral=True, league_id="10")
    assert out["exp_margin"] == pytest.approx(margin)


def test_total_is_level_whatever_the_league_pace():
    # a league at 80 possessions and one at 95: both average matchups total the same points per possession
    def total(pace: float) -> float:
        ratings = pl.DataFrame({"team_id": list("ABCDE")}).with_columns(
            adj_off_rtg=pl.lit(100.0),
            adj_def_rtg=pl.lit(100.0),
            adj_net_rtg=pl.lit(0.0),
            adj_pace=pl.lit(pace),
            games=pl.lit(40),
        )
        games = pl.DataFrame({"game_id": ["1"], "home_team_id": ["A"], "away_team_id": ["B"]})
        return nba_predict_games(games, ratings, league_id="10")["exp_total"].item() / pace

    assert total(80.0) == pytest.approx(total(95.0))
    assert total(80.0) == pytest.approx(2 * 1.007)


def test_player_war_possessions_of_an_overtime_team_count_overtime_once():
    # two one-overtime games of 79 possessions, five players on the floor for all 45 minutes of each
    ratings = cbb.adjust_tempo(_eff([("1", "2", 79.0, 1), ("1", "2", 79.0, 1)])).with_columns(
        adj_em=pl.lit(0.0), games=pl.lit(10)
    )
    box_bpm = pl.DataFrame(
        {
            "season": [2024] * 5,
            "team_id": ["1"] * 5,
            "player_id": [str(i) for i in range(5)],
            "player": [str(i) for i in range(5)],
            "min": [90.0] * 5,
            "box_bpm": [0.0] * 5,
        }
    )
    stints, _ = _war_stints(box_bpm, ratings)
    assert stints["poss"].sum() / 5 == pytest.approx(2 * 79.0)
