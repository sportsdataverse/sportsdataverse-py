"""``tools/models/simulator_margins/study.py`` on games whose answer is known."""

import json

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_simulations import _sample_margins
from tools.models.simulator_margins import study as s


def test_todays_curve_is_the_one_the_simulator_draws_from() -> None:
    chance = s.grid(np.array([6.5]), np.array([16.0]))[0]
    n = 400_000
    drawn = _sample_margins(np.full(n, 6.5), np.full(n, 16.0), np.zeros(n, dtype=bool), np.random.default_rng(1))
    real = np.bincount((np.clip(drawn, -s.LIMIT, s.LIMIT) + s.LIMIT).astype(int), minlength=len(s.MARGINS)) / n
    assert chance.sum() == pytest.approx(1)
    assert chance[s.LIMIT] == 0
    assert np.abs(real - chance).max() < 0.001


def test_heavy_tails_keep_the_spread() -> None:
    chance = s.grid(np.array([0.0]), np.array([12.0]), tail=6)[0]
    edge = s.MARGINS - np.sign(s.MARGINS) / 2  # the middle of what was rounded away from zero
    assert np.sqrt((chance * edge**2).sum()) == pytest.approx(12, rel=0.01)


def test_a_rating_never_sees_the_day_it_predicts() -> None:
    games = s.Games(
        season=np.array([2004, 2004, 2004, 2005]),
        date=np.array([1, 1, 2, 400]),
        home=np.array([0, 0, 0, 0]),
        away=np.array([1, 1, 1, 1]),
        neutral=np.array([False, False, True, True]),
        margin=np.array([13.0, 3.0, 5.0, 1.0]),
        week=np.array([1, 1, 1, 2]),
    )
    expected, seen = s.expected_margins(games, k=0.1, c=0.5, h=3.0)
    # Both games of day 1 expect the home edge. Their misses of 10 and 0 move each side by 1, so day 2 expects 2.
    assert expected[:3].tolist() == [3.0, 3.0, 2.0]
    # Day 2 missed by 3, so the gap is 2.6 at the end of the season and half of that at the start of the next.
    assert expected[3] == pytest.approx(1.3)
    assert seen.tolist() == [0, 0, 2, 0]


def _league(lumpy: bool, seed: int = 3) -> s.Games:
    """Twelve teams of fixed strength for every season, with or without games that love to end by 3 and 7."""
    rng = np.random.default_rng(seed)
    strength = rng.normal(0, 6, 12)
    rows = []
    for season in s.SEASONS:
        for day in range(0, 150):
            order = rng.permutation(12)
            rows += [(season, season * 365 + day, a, b) for a, b in order.reshape(6, 2)]
    season, date, home, away = (np.array(x) for x in zip(*rows, strict=True))
    chance = s.grid(strength[home] - strength[away] + 2.5, np.full(len(home), 13.0))
    if lumpy:
        weight = np.ones(s.SIZE_CAP + 1)
        weight[[3, 7]] = 2.5
        chance = s.weighted(chance, weight)
    draw = (rng.random((len(home), 1)) < chance.cumsum(axis=1)).argmax(axis=1) - s.LIMIT
    neutral = np.zeros(len(home), dtype=bool)
    return s.Games(season, date, home, away, neutral, draw.astype(float), season * 1000 + date // 7 % 1000)


def test_lumps_are_found_when_there_and_not_otherwise() -> None:
    out = s.study(_league(lumpy=True))
    assert out["chosen"] == "lumpy"
    assert out["rule"]["better_margins"] and out["rule"]["winner_no_worse"]
    three = out["share_decided_by"]["3"]
    assert three["chosen"] == pytest.approx(three["real"], abs=0.02) and three["today"] < three["real"] * 0.7
    assert out["ratings"]["h"] == pytest.approx(2.5, abs=0.5)
    plain = s.study(_league(lumpy=False))
    assert not plain["rule"]["better_margins"] and not plain["rule"]["pass"]


def test_college_football_keeps_top_division_games_and_basketball_drops_visitors() -> None:
    cfb = pl.DataFrame(
        {
            "game_id": [1, 2, 3],
            "season": [2025] * 3,
            "completed": [True, True, False],
            "start_date": ["2025-09-06T19:30:00.000Z"] * 3,
            "home_id": [10, 10, 10],
            "away_id": [11, 12, 11],
            "home_division": ["fbs"] * 3,
            "away_division": ["fbs", "fcs", "fbs"],
            "neutral_site": [None, False, False],
            "home_points": [21, 50, None],
            "away_points": [24, 0, None],
        }
    )
    assert s.games_of("cfb", cfb).select("game_id", "margin", "neutral").rows() == [(1, -3, False)]
    rows = [{"home_id": 1, "away_id": 2} for _ in range(10)] + [{"home_id": 1, "away_id": 3}]
    nba = pl.DataFrame(rows).with_columns(
        pl.int_range(pl.len()).alias("game_id"),
        pl.lit(2025).alias("season"),
        pl.lit(True).alias("status_type_completed"),
        pl.date(2025, 1, 1).alias("game_date"),
        pl.lit(False).alias("neutral_site"),
        pl.Series("home_score", [100] * 11),
        pl.Series("away_score", [90] * 9 + [100, 90]),
    )
    kept = s.games_of("nba", nba)
    assert kept.height == 0  # the level score goes first, which leaves team 2 with nine games


def test_the_committed_result_follows_its_rule() -> None:
    result = json.loads((s.HERE / "result.json").read_text())
    assert set(result["leagues"]) == set(s.ASSETS)
    for league in result["leagues"].values():
        assert league["chosen"] == min(league["choose_margin_log_loss"], key=league["choose_margin_log_loss"].get)
        best = league["test"][league["chosen"]]
        rule = s.judge(
            best["margin_minus_today"], best["winner_minus_today"], best["home_win_moves_by"], league["chosen"]
        )
        assert rule == league["rule"]
        assert league["test_seasons"] == list(s.TEST)
