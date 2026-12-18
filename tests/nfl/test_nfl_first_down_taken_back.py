"""A foul by the offense can take back the first down its play gained; the next snap tells (real plays, offline)."""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _nfl_first_down_created

FIX = Path(__file__).parent / "fixtures"


@functools.cache
def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(next(FIX.rglob(f"summary_{game_id}*.json.gz")), "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.with_columns(pl.col("id").cast(pl.String))


def _created(plays: pl.DataFrame, play_id: str) -> bool:
    return plays.with_columns(now=_nfl_first_down_created()).filter(pl.col("id") == play_id)["now"].item()


@pytest.mark.parametrize(
    ("game_id", "play_id", "want"),
    [
        (401873055, "4018730551395", False),  # 2nd and 3, 12 yards, holding: 2nd and 10 after a timeout
        (401772839, "4017728391293", False),  # 3rd and 2, a touchdown nullified by holding: 3rd and 10
        (400791544, "4007915441233", False),  # 1st and 10, 14 yards, holding: 1st and 6, the same series
        (401671642, "4016716422514", True),  # 2nd and 1, 5 yards, a foul between downs: 1st and 10
        (401772839, "4017728393175", True),  # 1st and 10, 20 yards, taunting between downs: 1st and 10
        (401872953, "4018729533478", True),  # 4th and 6, a nullified touchdown: still 1st and 10
    ],
)
def test_the_next_snap_tells_if_the_first_down_stood(game_id, play_id, want):
    row = _plays(game_id).filter(pl.col("id") == play_id).row(0, named=True)
    assert row["penalized_team"] == row["pos_team"] and row["first_down_created"] is want


def test_first_and_10_to_first_and_8_is_the_same_series():
    rows = json.loads((FIX / "same_series_after_holding.json").read_text(encoding="utf-8"))
    assert [r["start.distance"] for r in rows] == [10, 8, 3]
    assert _created(pl.DataFrame(rows, infer_schema_length=None), "4011280842578") is False


def _at(play_id: str) -> tuple[pl.DataFrame, int]:
    plays = _plays(401873055)
    return plays, plays["id"].to_list().index(play_id)


def test_a_live_game_keeps_the_plays_answer_until_the_next_snap_and_never_flips_back():
    plays, at = _at("4018730551395")
    assert plays["type.text"][at + 1] == "Timeout"
    cuts = [_created(plays.head(n), "4018730551395") for n in range(at + 1, plays.height + 1)]
    assert cuts[:2] == [True, True]  # the last row, then the timeout
    assert not any(cuts[2:]) and len(cuts) > 10


def _then(wanted: pl.Expr) -> pl.DataFrame:
    """The game up to the play, then straight to the first later 2nd down that fits ``wanted``."""
    plays, at = _at("4018730551395")
    rows = plays.with_row_index("r")
    later = rows.filter(pl.col("r") > at, pl.col("start.down") == 2, pl.col("rush") | pl.col("pass"), wanted)["r"][0]
    return rows.filter((pl.col("r") <= at) | (pl.col("r") >= later)).drop("r")


def test_the_last_play_of_a_half_keeps_its_own_answer():
    plays, at = _at("4018730551395")
    own, half = pl.col("pos_team") == plays["pos_team"][at], pl.col("half") == plays["half"][at]
    assert _created(_then(own & half), "4018730551395") is False
    assert _created(_then(own & ~half), "4018730551395") is True


def test_a_ball_that_changed_hands_keeps_the_plays_answer():
    """The other team's next snap says nothing about this first down."""
    plays, at = _at("4018730551395")
    theirs = pl.col("pos_team") != plays["pos_team"][at]
    assert _created(_then(theirs & (pl.col("half") == plays["half"][at])), "4018730551395") is True
