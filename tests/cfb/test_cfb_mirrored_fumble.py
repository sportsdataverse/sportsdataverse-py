"""ESPN fumble captures from sportsdataverse/cfbfastR-cfb-raw at 68a3a9f41c.

401856801 uses the December 19, 2026 ESPN college-football/summary?event=401856801
response instead. The archived end yardLine is 28, the later feed has 27.
Each gzip retains boxscore, drives, gameInfo, header, pickcenter and scoringPlays from
the source summary. The next possession supplies the oracle for the new series.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.errors import DefaultOddsWarning

FIX = Path(__file__).parent / "fixtures" / "fumble_spots"


def _replay(game, spread, favorite, total):
    with gzip.open(FIX / f"summary_{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    odds = {"gameSpread": spread, "homeFavorite": favorite, "overUnder": total, "gameSpreadAvailable": True}
    proc = CFBPlayProcess(gameId=game, odds_override=odds)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame, [p for drive in summary["drives"]["previous"] for p in drive["plays"]]


def test_illinois_recovers_on_its_own_one():
    plays, raw = _replay(401858503, 3.0, False, 54.5)
    fumble = plays.filter(pl.col("id") == 40185850339).row(0, named=True)
    snap = plays.filter(pl.col("id") == 40185850349).row(0, named=True)
    start = next(p["start"] for p in raw if p["id"] == "40185850349")
    assert start["downDistanceText"] == "1st & 10 at ILL 1"
    for key in ("down", "distance", "yardsToEndzone", "yardLine"):
        assert fumble[f"end.{key}"] == start[key]
    assert fumble["end.pos_team.id"] == int(start["team"]["id"])
    assert fumble["EP_end"] == pytest.approx(-snap["EP_start"], abs=1e-5)
    assert fumble["EPA"] == pytest.approx(-5.608266, abs=1e-5)


def test_recovery_spot_can_differ_from_fumble_spot():
    with pytest.warns(DefaultOddsWarning, match="401856801: no pregame total"):
        plays, raw = _replay(401856801, 26.5, True, 55.5)
    old = next(p["end"] for p in raw if p["id"] == "401856801488")
    assert old["yardLine"] == 27
    row = plays.filter(pl.col("id") == 401856801488)
    assert row.select("end.down", "end.distance", "end.yardsToEndzone").row(0) == (1, 10, 28)


def test_timeout_is_not_the_recoverers_first_down():
    plays, _ = _replay(401864545, 23.5, True, 48.5)
    # The timeout looks mirrored (65), but the next snap at 36 does not corroborate a flip.
    row = plays.filter(pl.col("id") == 40186454593)
    assert row.select("end.down", "end.distance", "end.yardsToEndzone").row(0) == (1, 10, 35)


def test_overtime_takeaway_does_not_inherit_the_next_possession():
    # Texas Tech recovers at its own 25, then begins its own series at the Texas 25.
    plays, raw = _replay(401404082, 7.0, False, 60.25)
    fumble = plays.filter(pl.col("id") == 401404082105230233).row(0, named=True)
    snap = plays.filter(pl.col("id") == 401404082105240235).row(0, named=True)
    end = next(p["end"] for p in raw if p["id"] == "401404082105230233")
    assert fumble["drive.id"] != snap["drive.id"]
    assert fumble["end.pos_team.id"] == snap["start.pos_team.id"]
    assert snap["start.yardsToEndzone"] == 25
    assert fumble["end.yardsToEndzone"] == end["yardsToEndzone"] == 75
    assert fumble["end.yardLine"] == end["yardLine"]
    assert fumble["EP_end"] == 0
