"""``tools/models/nfl_game_state_completion/own_plays.py``: our throws, passer games and the recorded results.

The plays are one real game from both sources (``tests/fixtures/nfl_completion_own_plays/README.md``).
"""

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from tools.models.nfl_game_state_completion import own_plays as o
from tools.models.nfl_game_state_completion import study as s

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_completion_own_plays"


def _both() -> tuple[pl.DataFrame, pl.DataFrame]:
    ours, theirs = (pl.read_parquet(FIXTURES / f"{n}.parquet") for n in ("ours", "nflverse"))
    return s.passes(theirs), o.our_passes(ours)


def test_our_throws_are_nflverses_throws() -> None:
    theirs, ours = _both()
    both = theirs.join(ours, on=o.KEY, suffix="_ours")
    assert both.height == theirs.height == ours.height > 50
    for column in ("y", "down", "distance", "score_diff", "is_home", "period", "passing_down"):
        assert both[column].to_list() == both[f"{column}_ours"].to_list(), column


def test_a_touchdown_throw_before_a_try_is_kept_without_its_words() -> None:
    plays = pl.read_parquet(FIXTURES / "ours.parquet")
    row = plays.filter(pl.col("text").str.starts_with("Harrison Bryant Pass From Deshaun Watson"))
    assert row.select("two_point_attempt", "pass_attempt").row(0) == (True, True)
    _, ours = _both()
    wordless = ours.filter(pl.col("deep").is_null())
    assert wordless["y"].to_list() == [1.0]
    assert str(row["id"].item()).endswith(str(int(wordless["play_id"].item())))


def test_passer_games_match_on_their_shared_throws() -> None:
    theirs, ours = (d.with_columns(p=pl.lit(0.6), table=pl.lit(0.6)) for d in _both())
    box = o.match_games(theirs, ours)
    assert box.height > 0 and box["our_passer"].null_count() == 0
    assert box["attempts"].to_list() == box["attempts_ours"].to_list()
    assert box["cpoe"].to_list() == pytest.approx(box["cpoe_ours"].to_list())
    # With every one of our throws gone, a passer game is a miss, not a match.
    assert o.match_games(theirs, ours.clear())["cpoe_ours"].null_count() == box.height


@pytest.mark.parametrize(
    ("name", "failed"),
    [
        ("result_own_plays_first_run", {"same_throws", "same_facts", "same_chance", "same_passer_games"}),
        ("result_own_plays", {"same_facts", "same_chance"}),
    ],
)
def test_the_recorded_verdicts(name: str, failed: set[str]) -> None:
    result: dict[str, Any] = json.loads((s.HERE / f"{name}.json").read_text(encoding="utf-8"))
    assert {part for part, ok in result["rule"].items() if not ok} == failed
    assert result["verdict"] == "fail"
    if name == "result_own_plays":
        short = {y for y, v in result["seasons"].items() if min(v["same"].values()) < o.MIN_SAME}
        assert short == {"2023"}
