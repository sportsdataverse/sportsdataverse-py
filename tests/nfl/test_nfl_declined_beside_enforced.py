"""A snap wiped out by an enforced foul ends where that foul puts the ball, also when a second foul on it is declined.

The declined foul used to put the end back at the snap, so the play lost its penalty yards and most of its EPA. The
expected spot is the play text's ("15 yards, enforced at ATL 33" is the ATL 18, 82 from the goal) and ESPN's own start of
the next snap. Fixtures: ``fixtures/declined_beside_enforced/`` and ``fixtures/espn_nflverse_view/`` (see their README).
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down
from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _nfl_only_declined

FIX = Path(__file__).parent / "fixtures"


@functools.cache
def _plays(folder: str, game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / folder / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(nfl_fourth_down, "_try_load", lambda name: None)  # no download
        proc = NFLPlayProcess(gameId=game_id)
        proc.espn_nfl_pbp(summary=summary)
        proc.run_processing_pipeline()
    return proc.plays_frame.sort("game_play_number")


# (folder, game, play, start and end yards from the goal)
CASES = (
    ("declined_beside_enforced", 401873142, 401873142771, 57, 67),  # offensive pass interference, 10 at the DEN 43
    ("declined_beside_enforced", 401873146, 4018731461038, 67, 82),  # unnecessary roughness, 15 at the ATL 33
    ("espn_nflverse_view", 401128090, 4011280903203, 65, 70),  # a kickoff: offside on the free kick, 5 at the GB 35
)


@pytest.mark.parametrize(("folder", "game_id", "play_id", "start", "end"), CASES)
def test_the_enforced_foul_moves_the_ball(folder, game_id, play_id, start, end):
    plays = _plays(folder, game_id).with_columns(_next=pl.col("start.yardsToEndzone").shift(-1))
    play = plays.filter(pl.col("id").cast(pl.Int64) == play_id)
    assert play.height == 1
    assert play["penalty_no_play"].item() is True
    assert play["start.yardsToEndzone"].item() == start
    assert play["end.yardsToEndzone"].item() == end == play["_next"].item()


def test_the_play_is_charged_the_penalty_yards():
    """2nd & 6 at the ATL 33 becomes 2nd & 21 at the ATL 18: over a point, where it was charged under half of one."""
    plays = _plays("declined_beside_enforced", 401873146).with_columns(_next_ep=pl.col("EP_start").shift(-1))
    play = plays.filter(pl.col("id").cast(pl.Int64) == 4018731461038)
    assert play["EPA"].item() < -1
    assert play["EP_end"].item() == pytest.approx(play["_next_ep"].item(), abs=0.05)


def test_a_foul_a_review_took_back_moves_nothing():
    """Only the ruling that stands counts: a foul walked off before the reversal leaves the declined one alone."""
    kept = "PENALTY on ATL, Holding, 10 yards, enforced at ATL 33."
    turned_down = "Penalty on DEN, Offside, declined."
    plays = pl.DataFrame(
        {"text": [f"{kept} The play was REVERSED. {turned_down}", f"{turned_down} {kept}", kept]}
    ).with_columns(pl.lit("Penalty").alias("type.text"), pl.lit(2).alias("end.down"))
    assert plays.select(_nfl_only_declined()).to_series().to_list() == [True, False, False]
