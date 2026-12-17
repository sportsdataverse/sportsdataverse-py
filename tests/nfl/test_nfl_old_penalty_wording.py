"""2002-2004 NFL penalty first downs: "5 yard penalty on Carolina." doesn't say so, the next snap does.

``fixtures/old_penalty_wording.json`` holds real rows from the play before each foul to the next snap (games parsed at
abd28b43); the pipeline tests use the committed captures.
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _nfl_first_down_from_next_snap

FIX = Path(__file__).parent / "fixtures"
CASES = json.loads((FIX / "old_penalty_wording.json").read_text(encoding="utf-8"))


def _found(rows: list[dict]) -> list[str]:
    return pl.DataFrame(rows, infer_schema_length=None).filter(_nfl_first_down_from_next_snap())["id"].to_list()


@functools.cache
def _game(game_id: int) -> tuple[pl.DataFrame, dict[int, dict], dict[int, dict]]:
    with gzip.open(next(FIX.rglob(f"summary_{game_id}*.json.gz")), "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    box = proc.run_processing_pipeline()["advBoxScore"]
    return proc.plays_frame, {r["pos_team"]: r for r in box["team"]}, {r["team_id"]: r for r in box["espn_team"]}


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["case"])
def test_the_next_snap_tells_a_penalty_first_down(case):
    assert _found(case["rows"]) == ([case["id"]] if case["want"] else [])


def test_a_foul_on_the_offense_gives_none():
    case = next(c for c in CASES if c["want"])
    rows = [{**r, "penalized_team": r["pos_team"]} for r in case["rows"]]
    assert _found(rows) == []


def test_other_wordings_are_left_alone():
    """The same three rows with the later wording, which says what the foul gave."""
    case = next(c for c in CASES if c["want"])
    text = "PENALTY on CAR-J.Peppers, Defensive Offside, 5 yards, enforced at DET 35 - No Play."
    assert _found([{**r, "text": text if r["id"] == case["id"] else r["text"]} for r in case["rows"]]) == []


def test_the_first_down_is_created_and_no_other_column_hears_of_it():
    plays, _, _ = _game(231221029)
    row = plays.filter(pl.col("id").cast(pl.String) == "2312210291903").row(0, named=True)
    assert row["text"].strip() == "5 yard penalty on Carolina." and row["first_down_created"] is True
    told = ("penalty_1st_conv", "first_down_penalty", "first_down_yards", "first_down_earned")
    assert [row[c] for c in told] == [False] * 4
