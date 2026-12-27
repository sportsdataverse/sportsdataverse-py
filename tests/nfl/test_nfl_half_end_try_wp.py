"""A try that ends the first half, when the scorer also receives the second-half kickoff (ACC-2026-0632).

Eagles at Cardinals, 2012 week 3 (320923022): James Sanders returned a fumble 93 yards as the half ran out,
Arizona's kick made it 24-0, and Arizona received the second-half kickoff. The board before the try read
the scorer's lead as the receiver's deficit, so the Cardinals kicked at 0.014 and stood at 0.986 after it.
Of the 3,625 tries in nine released seasons (2005 to 2025) this is the only one with that kickoff.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures" / "half_end_try_320923022_trimmed.json.gz"


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    with gzip.open(FIX, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=320923022)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.sort("game_play_number").with_row_index("i")


def test_the_scorers_own_lead_is_on_the_board_before_the_try(plays):
    td, attempt, kick = plays.filter(pl.col("i").is_between(82, 84)).to_dicts()
    assert td["td_play"] and "93" in td["text"]
    assert attempt["type.text"] == "Extra Point Good" and attempt["period.number"] == 2
    assert kick["type.text"] == "Kickoff" and kick["start.pos_team.id"] == attempt["start.pos_team.id"] == 22
    assert (attempt["wp_before"], attempt["wp_after"]) == (
        pytest.approx(0.985, abs=0.005),
        pytest.approx(0.986, abs=0.005),
    )
    # the touchdown (the Eagles' snap) ends on the same board
    assert td["wp_after"] == pytest.approx(1 - attempt["wp_before"], abs=1e-6)
    assert kick["wp_before"] == pytest.approx(attempt["wp_after"], abs=0.01)


def test_the_tries_the_opponent_receives_after_are_unchanged(plays):
    first_half = plays.filter(pl.col("type.text") == "Extra Point Good", pl.col("i") < 82)
    assert first_half["wp_before"].to_list() == pytest.approx([0.7024, 0.8353], abs=0.005)
    assert first_half["wpa"].abs().max() < 0.01
