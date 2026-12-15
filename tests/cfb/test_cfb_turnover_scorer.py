"""ACC-0245: who scored on an interception that changed hands again.

ESPN types "pass intercepted ..., fumbled, recovered by <passer's team> ... for a TD" an interception return,
so the passer's own team's touchdown was booked as the defense's (EP_end -7, EPA -9.42 on 401013365). ESPN's
scorer (end.team, as scoringPlays[] credits it) is the snap team there; the row is the offense's
"Fumble Recovery (Own) Touchdown", and the interception stays on the passer.

Captures: ``fixtures/turnover_scorer/`` (the ``trimmed`` form, from cfbfastR-cfb-raw on 2026-12-15).
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "turnover_scorer"
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


@functools.cache
def _plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress((FIX / f"summary_{game_id}_trimmed.json.gz").read_bytes())))
    proc.run_processing_pipeline()
    return proc.plays_frame


def _play(game_id: int, play_id: int) -> dict:
    return _plays(game_id).filter(pl.col("id") == play_id).row(0, named=True)


def test_an_interception_the_offense_got_back_is_its_touchdown():
    """401013365 (2018, Liberty @ UMass): Calvert intercepted by Lee Moses, who fumbled; Liberty's Khaleb
    Coleman returned it 21 yards for the score (scoringPlays: LIB, "Khaleb Coleman 21 Yd Fumble Return")."""
    play = _play(401013365, 401013365102956901)
    assert play["type.text"] == "Fumble Recovery (Own) Touchdown"
    assert play["start.pos_team.id"] == play["end.pos_team.id"] == 2335
    assert play["EP_end"] == 7.0 and play["EPA"] > 0
    assert play["int"] is True  # Calvert still threw the interception
    assert play["pass_attempt"] is True and play["completion"] is False
    # Coleman's 21-yard scoring return, not Moses's 15-yard interception return before the fumble
    assert play["yds_fumble_return"] == 21


@pytest.mark.parametrize(
    ("game_id", "play_id", "defense"),
    [
        # TCU's Jeff Gladney intercepted, fumbled, and recovered it himself in the end zone (scoringPlays: TCU)
        (400934555, 400934555104956001, 2628),
        # Tebow intercepted by Eric Berry, 96 yards (2007): ESPN's scoreboard jumps for both teams on this row,
        # so a score-delta reading names Florida the scorer; ESPN's end.team (Tennessee) is right
        (272580057, 272580057129, 2633),
    ],
)
def test_a_defensive_return_touchdown_stays_the_defenses(game_id, play_id, defense):
    play = _play(game_id, play_id)
    assert play["type.text"] == "Interception Return Touchdown"
    assert play["end.pos_team.id"] == defense != play["start.pos_team.id"]
    assert play["EP_end"] < -6 and play["EPA"] < 0
    assert play["int"] is True and play["int_td"] is True
