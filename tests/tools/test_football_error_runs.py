"""``tools/models/football_error_runs/measure.py`` on series whose answer is known."""

import numpy as np
import polars as pl
import pytest

from tools.models.football_error_runs import measure as m


def _plays(carry: float, games: int = 400, plays: int = 60) -> pl.DataFrame:
    """Expected points added that keep ``carry`` of the last play, and win probabilities at one half."""
    rng = np.random.default_rng(2)
    e = rng.normal(size=(games, plays + 1))
    n = games * plays
    return pl.DataFrame(
        {
            "season": np.repeat(np.arange(games) % 10 + 2016, plays),
            "game": np.repeat(np.arange(games), plays).astype(str),
            "drive": np.tile(np.arange(plays) // 6, games).astype(float),
            "epa": (e[:, 1:] + carry * e[:, :-1]).ravel(),
            "wp_home": np.full(n, 0.5),
            "wp_spread_home": np.full(n, 0.5),
            "home_result": np.repeat(rng.integers(0, 2, games), plays).astype(float),
        }
    )


@pytest.mark.parametrize("carry", [0.0, 0.3, -0.3])
def test_correlation_matches_the_series_it_was_built_from(carry: float) -> None:
    plays = _plays(carry)
    lag1 = m.correlation(plays, "epa", 1)
    assert lag1["r"] == pytest.approx(carry / (1 + carry**2), abs=0.02)
    assert m.correlation(plays, "epa", 2)["r"] == pytest.approx(0, abs=0.02)
    by_season = {y: m.correlation(plays.filter(pl.col("season") == y), "epa", 1)["r"] for y in m.SEASONS}
    assert m.verdict(lag1, by_season)["runs_together"] == (carry != 0)


def test_pairs_never_cross_a_game_and_can_be_split_by_drive() -> None:
    plays = pl.DataFrame(
        {"game": ["a", "a", "a", "b", "b"], "drive": [1.0, 1.0, 2.0, 1.0, 1.0], "x": [1.0, 2.0, 3.0, 4, 5]}
    )
    pairs = [(1, 2), (2, 3), (4, 5)]
    want = sum(a * b for a, b in pairs) / sum((a * a + b * b) / 2 for a, b in pairs)
    assert m.correlation(plays, "x", 1)["r"] == pytest.approx(want)
    assert m.correlation(plays, "x", 1, same_drive=False)["r"] == pytest.approx(6 / 6.5)


def test_changes_run_to_the_next_play_of_the_same_game() -> None:
    plays = pl.DataFrame({"game": ["a", "a", "b"], "wp_home": [0.5, 0.7, 0.1], "wp_spread_home": [0.5, 0.4, 0.1]})
    out = m.with_changes(plays)
    assert out["wp"].to_list() == [pytest.approx(0.2), None, None]
    assert out["wp_spread"].to_list() == [pytest.approx(-0.1), None, None]


def test_design_effect_is_the_game_size_when_a_game_shares_one_value() -> None:
    plays = _plays(0.0)
    assert m.design_effect(plays, pl.col("epa")) == pytest.approx(1, abs=0.2)
    assert m.design_effect(plays, pl.col("home_result")) == pytest.approx(60)


def test_verdict_needs_size_range_and_seasons() -> None:
    nine = {y: 0.1 if y > 2016 else -0.1 for y in m.SEASONS}
    seven = {y: 0.1 if y > 2018 else -0.1 for y in m.SEASONS}
    assert m.verdict({"r": 0.06, "low": 0.05, "high": 0.07}, nine)["runs_together"]
    assert not m.verdict({"r": 0.04, "low": 0.03, "high": 0.05}, nine)["runs_together"]
    assert not m.verdict({"r": 0.06, "low": -0.01, "high": 0.13}, nine)["runs_together"]
    assert not m.verdict({"r": 0.06, "low": 0.05, "high": 0.07}, seven)["runs_together"]
