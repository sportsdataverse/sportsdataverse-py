"""``tools/models/cfb_fourth_down_range/study.py`` on leads whose answer is known, and its committed result."""

import json

import numpy as np
import pytest

from sportsdataverse.cfb import cfb_fourth_down
from tools.models.cfb_fourth_down_range import study as s


def test_the_study_model_takes_the_shipped_models_inputs_in_order() -> None:
    assert s.SHIPPED_NAMES == cfb_fourth_down.WP_SPREAD_FEATURES
    assert len(s.SHIPPED_NAMES) == len(s.CFB_FEATURES)


def test_halves_share_no_game_and_bags_stay_in_the_first_half() -> None:
    games = np.arange(1000, 1201)
    a, b = (set(s.game_weights(games, s.Job(3, role, 2024))) for role in "ab")
    assert not a & b
    assert a | b == set(games.tolist())
    bag = s.game_weights(games, s.Job(3, "bag", 2024, 1))
    assert set(bag) < a
    assert sum(bag.values()) == len(a)
    assert bag != s.game_weights(games, s.Job(3, "bag", 2024, 2))
    everything = s.game_weights(games, s.Job(0, "a", 2024))
    assert set(everything) == set(games.tolist())


def test_every_job_is_a_different_model() -> None:
    assert len(set(s.jobs())) == len(s.jobs()) == 5 * (2 + s.BAGS) + 1 + s.BAGS


def test_a_replay_gives_the_same_answers_in_the_same_order() -> None:
    calls = []
    replay = s.Replay(lambda x: calls.append(x) or x * 2)
    assert [replay(1), replay(5)] == [2, 10]
    replay.at = 0
    assert [replay(1), replay(5)] == [2, 10]
    assert calls == [1, 5]


def _leads(noise: float, splits: tuple[int, ...], season: int) -> dict[s.Job, np.ndarray]:
    """Bags that spread by 0.02 around the first half's lead, and halves that really spread by ``noise``."""
    rng = np.random.default_rng(7)
    truth = rng.normal(0, 0.06, 6000)
    out = {}
    for split in splits:
        out[s.Job(split, "a", season)] = truth + rng.normal(0, noise, len(truth))
        out[s.Job(split, "b", season)] = truth + rng.normal(0, noise, len(truth))
        for i in range(1, s.BAGS + 1):
            out[s.Job(split, "bag", season, i)] = truth + rng.normal(0, 0.02, len(truth))
    return out


def test_an_honest_range_passes_and_one_too_narrow_fails() -> None:
    late = np.arange(6000) % 4 == 0
    honest = s.readings(_leads(0.02, s.TEST_SPLITS, 2024), s.TEST_SPLITS, 2024, late, 1.0)
    assert honest["pooled"]["inside"] == pytest.approx(0.80, abs=0.01)
    assert s.judge(honest["pooled"])["pass"]
    assert len(honest["by_split"]) == len(s.TEST_SPLITS)
    narrow = s.readings(_leads(0.04, s.TEST_SPLITS, 2024), s.TEST_SPLITS, 2024, late, 1.0)
    assert not s.judge(narrow["pooled"])["holds_what_it_says"]


def test_the_multiplier_repairs_bags_that_spread_too_little() -> None:
    leads = _leads(0.03, s.CHOOSE_SPLITS, s.CHOOSE_SEASON)
    m, table = s.pick_multiplier(leads, np.arange(6000) % 4 == 0)
    assert m == pytest.approx(1.5, abs=0.11)
    assert list(table.values()) == sorted(table.values())


def test_the_committed_result_follows_its_rule() -> None:
    result = json.loads((s.HERE / "result.json").read_text())
    assert result["test"]["rule"] == s.judge(result["test"]["pooled"])
    choose = result["choose"]
    nearest = min(choose["inside_by_multiplier"], key=lambda m: abs(choose["inside_by_multiplier"][m] - 0.80))
    assert choose["multiplier"] == float(nearest)
    assert result["test"]["season"] == s.TEST_SEASON
