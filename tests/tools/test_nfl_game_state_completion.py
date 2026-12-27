"""``tools/models/nfl_game_state_completion/study.py``: the passes it reads, its rivals, its rule and its two results.

The plays are whole games from nflverse's published files (``tests/fixtures/nfl_ep_wp/README.md``).
"""

import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from tools.models.nfl_game_state_completion import study as s

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_ep_wp"


def _plays() -> pl.DataFrame:
    names = ("overtime_games", "try_kickoff_games")
    return pl.concat([pl.read_parquet(FIXTURES / f"{n}.parquet", columns=s.COLUMNS) for n in names]).unique(
        ["game_id", "play_id"], maintain_order=True
    )


def test_passes_are_every_real_throw() -> None:
    plays = _plays()
    rows = s.passes(plays)
    # Every throw nflverse credits to a passer: no sacks, scrambles, spikes or two-point tries.
    thrown = plays.filter(
        (pl.col("pass_attempt") == 1) & (pl.col("sack") == 0) & (pl.col("two_point_attempt") == 0)
        & (pl.col("qb_spike") == 0) & (pl.col("play_type") == "pass")
    )  # fmt: skip
    assert rows.height == thrown.height > 900
    assert rows["y"].sum() == thrown["complete_pass"].sum()
    assert rows.select(pl.exclude("cpoe_with_depth", "passer").null_count()).sum_horizontal().item() == 0
    assert set(rows["deep"]) == set(rows["middle"]) == set(rows["qb_hit"]) == {0.0, 1.0}


def test_the_words_come_from_the_play_text() -> None:
    """The processor's own patterns, read from the text, give the same words, on caught and missed throws alike."""
    path = FIXTURES / "overtime_games.parquet"
    text = pl.read_parquet(path, columns=[*s.COLUMNS, "desc"])
    rows = s.passes(text).join(text.select("game_id", "play_id", "desc"), on=["game_id", "play_id"])
    read = rows.select(
        "y",
        "deep",
        "middle",
        pl.col("desc").str.extract(r"pass (?:incomplete )?(short|deep)", 1).alias("length"),
        pl.col("desc").str.extract(r"(?:short|deep) (left|middle|right)", 1).alias("side"),
    )
    assert read["length"].null_count() == read["side"].null_count() == 0
    assert read.filter((pl.col("length") == "deep") != (pl.col("deep") == 1)).is_empty()
    assert read.filter((pl.col("side") == "middle") != (pl.col("middle") == 1)).is_empty()
    assert read.filter(pl.col("y") == 0).height > 100


def test_a_missing_season_stops_the_study(tmp_path: Path) -> None:
    _plays().filter(pl.col("season") == 2023).write_parquet(tmp_path / "play_by_play_2023.parquet")
    rows, hashes = s.load(tmp_path, [2023])
    assert set(rows["season"]) == {2023} and list(hashes) == ["play_by_play_2023.parquet"]
    with pytest.raises(FileNotFoundError):
        s.load(tmp_path, [2023, 2024])


def test_a_season_is_scored_from_earlier_seasons_only() -> None:
    rows = s.passes(_plays())
    contender = s.PARTS["play_text"].contenders[1]
    first = s.score_tests(rows, contender, 5, [2024])
    # Turning every later outcome round must not move a single chance.
    later = pl.when(pl.col("season") >= 2024).then(1 - pl.col("y")).otherwise(pl.col("y")).alias("y")
    second = s.score_tests(rows.with_columns(later), contender, 5, [2024])
    for name in ("p", "situation", "constant", "table", "words_table"):
        assert first[name].to_list() == second[name].to_list(), name
    assert first["y"].to_list() != second["y"].to_list()
    past = rows.filter(pl.col("season") == 2023)
    assert first["constant"][0] == pytest.approx(past["y"].mean())
    cell = first.filter((pl.col("deep") == 1) & (pl.col("middle") == 0) & (pl.col("qb_hit") == 0))
    five = rows.filter(
        pl.col("season").is_between(2019, 2023), pl.col("deep") == 1, pl.col("middle") == 0, pl.col("qb_hit") == 0
    )
    assert set(cell["words_table"]) == {five["y"].mean()}


def _scored(shift: float = 0.0) -> pl.DataFrame:
    """2,400 throws in 40 games whose chances are true, then moved by ``shift``."""
    rng = np.random.default_rng(1)
    n = 2400
    p = rng.uniform(0.3, 0.9, n)
    y = (rng.uniform(size=n) < p).astype(float)
    game = np.repeat(np.arange(40), 60)
    names = ("situation", "words_table", "constant", "table")
    return pl.DataFrame(
        {
            "game_id": [f"g{g}" for g in game], "season": 2026, "passer": [f"p{i % 2}{g}" for i, g in enumerate(game)],
            "y": y, "p": np.clip(p + shift, 0.01, 0.99), "cpoe_with_depth": y - p, "down": 1.0, "period": 1.0,
            "is_home": 1.0, "yards_to_goal": 50.0, "deep": 0.0, "middle": 0.0, "qb_hit": 0.0,
            **{k: np.full(n, 0.6) for k in names},
        }
    )  # fmt: skip


def test_the_rule_passes_true_chances_and_fails_shifted_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s, "seasons_report", lambda scored: {})  # one season has no next one
    part = s.PARTS["play_text"]
    good = s.judge(_scored(), part)
    assert good["verdict"] == "pass" and good["passer_games"]["agreement_with_depth"]["cpoe"] == pytest.approx(1)
    bad = s.judge(_scored(0.03), part)
    assert bad["verdict"] == "fail" and not bad["rule"]["honest"] and not bad["rule"]["steady"]
    assert bad["chance_minus_outcome"]["overall"]["all"][0] == pytest.approx(
        good["chance_minus_outcome"]["overall"]["all"][0] + 0.03, abs=1e-6
    )


def test_auc_counts_ties_half() -> None:
    assert s.auc(np.array([1.0, 0.0, 1.0, 0.0]), np.array([0.9, 0.1, 0.5, 0.5])) == pytest.approx(3.5 / 4)


@pytest.mark.parametrize(("part", "verdict"), [("situation", "fail"), ("play_text", "pass")])
def test_the_stored_results_follow_the_rule(part: str, verdict: str) -> None:
    result: dict[str, Any] = json.loads((s.HERE / f"result_{part}.json").read_text(encoding="utf-8"))
    plan, test = s.PARTS[part], result["test"]
    assert test["verdict"] == verdict == ("pass" if all(test["rule"].values()) else "fail")
    assert set(result["sha256"]) == {f"play_by_play_{y}.parquet" for y in range(2006, max(plan.calibration) + 1)}
    earns = test["passer_games"]["cpoe_minus_completion"]
    assert test["rule"]["earns_its_place"] == (earns["low"] > 0 and earns["value"] >= plan.min_gain)
    assert test["rule"]["honest"] == (
        abs(test["worst_slice"]["gap"]) <= s.MAX_SLICE_GAP
        and abs(test["chance_minus_outcome"]["overall"]["all"][0]) <= s.MAX_OVERALL_GAP
    )
    losses = result["chosen"]["log_loss"]
    assert losses[result["chosen"]["contender"]][str(result["chosen"]["trees"])] == min(
        v for row in losses.values() for v in row.values()
    )
