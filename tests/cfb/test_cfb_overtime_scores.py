"""Overtime scores ESPN booked a row or more early or late through 2013 (ACC-2026-0632).
Real captures: ``tests/cfb/fixtures/overtime_scores``.
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures" / "overtime_scores"


@cache
def _overtime(game_id: int) -> pl.DataFrame:
    summary = json.loads(gzip.decompress((FIX / f"{game_id}.json.gz").read_bytes()))
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.filter(pl.col("period.number") >= 5).sort("game_play_number")


def _boards(df: pl.DataFrame) -> list[tuple[str, int, int]]:
    """Type and board of every touchdown and try, in order."""
    kept = df.filter(pl.col("type.text").str.contains("Touchdown|Extra Point|Two-Point"))
    return kept.select("type.text", "homeScore", "awayScore").rows()


def test_each_touchdown_and_kick_moves_the_board_on_its_own_row():
    # Utah State 49, Idaho 42: ESPN has 42-35 on Idaho's touchdown and on both of Utah State's scores
    df = _overtime(313230070)
    assert _boards(df) == [
        ("Rushing Touchdown", 41, 35),
        ("Extra Point Good", 42, 35),
        ("Rushing Touchdown", 42, 41),
        ("Extra Point Good", 42, 42),
        ("Rushing Touchdown", 42, 48),
        ("Extra Point Good", 42, 49),
    ]
    # Utah State's last kick was worth 0.39
    kicks = df.filter(pl.col("type.text") == "Extra Point Good")["wpa"].to_list()
    assert kicks == pytest.approx([0.02, 0.02, 0.02], abs=0.02)


def test_a_repeated_kick_ahead_of_its_touchdown_scores_nothing():
    # Air Force 35, Navy 34: the winning kick is filed twice, and cost Air Force 0.96
    df = _overtime(312742426)
    assert _boards(df) == [
        ("Rushing Touchdown", 34, 28),
        ("Extra Point Missed", 34, 28),
        ("Extra Point Good", 34, 28),
        ("Rushing Touchdown", 34, 34),
        ("Extra Point Good", 34, 35),
    ]
    assert 0 < df.filter(pl.col("type.text") == "Extra Point Good")["wpa"][-1] < 0.1


def test_the_feed_stands_when_the_scores_are_out_of_order():
    # Michigan 27, Northwestern 19: Northwestern's kick and field goal are filed before its touchdown
    df = _overtime(333200077)
    touchdown = df.filter((pl.col("type.text") == "Rushing Touchdown") & pl.col("text").str.starts_with("Kain Colter"))
    assert touchdown.select("homeScore", "awayScore").rows() == [(16, 16)]
