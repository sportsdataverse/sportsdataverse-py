"""``tools/models/smoother_win_prob/study.py`` on series whose answer is known."""

import json

import numpy as np
import polars as pl
import pytest

from tools.models.smoother_win_prob import study as s


def test_a_carried_value_looks_back_and_never_across_games() -> None:
    plays = pl.DataFrame({"game": ["a", "a", "a", "b"], "today": [1.0, 2.0, 4.0, 9.0]})
    out = plays.select(s.carried(plays, "today", 0.5)).to_series().to_list()
    assert out == [1.0, 1.5, 2.75, 9.0]


def test_stiffer_keeps_the_total_step() -> None:
    settings, rounds = s.stiffer({"eta": 0.2, "min_child_weight": 1}, 65)
    assert settings["eta"] * rounds == pytest.approx(0.2 * 65)
    assert settings["min_child_weight"] == s.STIFF_WEIGHT


def _games(seed: int = 5, games: int = 300, plays: int = 60) -> pl.DataFrame:
    """A walk that keeps its promises, and the same walk with a little noise on every play."""
    rng = np.random.default_rng(seed)
    walk = np.clip(0.5 + np.cumsum(rng.normal(0, 0.02, (games, plays)), axis=1), 0.02, 0.98)
    won = (rng.random(games) < walk[:, -1]).astype(float)
    return pl.DataFrame(
        {
            "season": np.full(games * plays, 2013),
            "game": np.repeat(np.arange(games), plays).astype(str),
            "home_result": np.repeat(won, plays),
            "true": walk.ravel(),
            "today": np.clip(walk + rng.normal(0, 0.01, walk.shape), 0.01, 0.99).ravel(),
        }
    )


def test_noise_on_every_play_shows_up_as_moves_given_back() -> None:
    games = s.by_game(_games(), ["true", "today"])
    out = s.readings(games, ["true", "today"])
    # Changes are a step of variance 0.0004 plus noise of variance 0.0001 taken twice: -0.0001 / 0.0006.
    assert out["true"]["lag1"] == pytest.approx(0, abs=0.02)
    assert out["today"]["lag1"] == pytest.approx(-1 / 6, abs=0.02)
    verdict = s.judge(games.rename({c: c.replace("true", "averaged") for c in games.columns}), "averaged")
    assert verdict["pass"] and verdict["smaller_by"]["value"] == pytest.approx(1 / 6, abs=0.03)


def test_log_loss_and_correlation_by_hand() -> None:
    plays = pl.DataFrame(
        {
            "season": [2013] * 4,
            "game": ["a"] * 4,
            "home_result": [1.0] * 4,
            "today": [0.5, 0.6, 0.4, 0.7],
        }
    )
    out = s.readings(s.by_game(plays, ["today"]), ["today"])["today"]
    a, b, c = 0.1, -0.2, 0.3
    assert out["lag1"] == pytest.approx((a * b + b * c) / ((a * a + b * b + b * b + c * c) / 2))
    assert out["log_loss"] == pytest.approx(-np.log([0.5, 0.6, 0.4, 0.7]).mean())


def test_choosing_today_fails_and_a_bad_score_rules_a_contender_out() -> None:
    on_choice = {
        "today": {"log_loss": 0.45, "lag1": -0.06},
        "averaged": {"log_loss": 0.4504, "lag1": -0.03},
        "carried 0.6": {"log_loss": 0.4506, "lag1": 0.0},
    }
    assert s.choose(on_choice) == "averaged"
    assert not s.judge(s.by_game(_games(), ["today"]), "today")["pass"]


@pytest.mark.parametrize("league", ["nfl", "cfb"])
def test_the_recorded_choice_and_verdict_follow_the_rule(league: str) -> None:
    result = json.loads((s.HERE / f"result_{league}.json").read_text(encoding="utf-8"))
    for model in result["models"].values():
        verdict, test = model["verdict"], model["test_seasons"]
        chosen = verdict["chosen"]
        assert chosen == s.choose(model["choice_seasons"])
        assert verdict["smaller_by"]["value"] == pytest.approx(abs(test["today"]["lag1"]) - abs(test[chosen]["lag1"]))
        assert verdict["log_loss_change"]["value"] == pytest.approx(
            test[chosen]["log_loss"] - test["today"]["log_loss"]
        )
        assert verdict["checks"] == {
            "misses_less_in_runs": verdict["smaller_by"]["range"][0] > 0,
            "scores_no_worse": verdict["log_loss_change"]["range"][1] <= s.MAX_WORSE,
        }
        assert verdict["pass"] is all(verdict["checks"].values())


def test_the_second_look_keeps_the_choice_and_the_seasons_without_tries() -> None:
    first = json.loads((s.HERE / "result_cfb.json").read_text(encoding="utf-8"))["models"]
    again = json.loads((s.HERE / "result_cfb_without_tries.json").read_text(encoding="utf-8"))
    assert again["rows_dropped"] == 6132
    for name, model in again["models"].items():
        chosen = first[name]["verdict"]["chosen"]
        assert model["verdict"]["chosen"] == chosen
        for season in ("2014", "2015", "2026"):
            for label in ("today", chosen):
                before = first[name]["test_by_season"][season][label]
                assert model["by_season"][season][label] == pytest.approx(before, abs=1e-6)
