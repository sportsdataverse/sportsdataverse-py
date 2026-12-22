"""ESPN's -999 and -100 ``statYardage`` (NM-0542) and the power-run rate that was always 1.0 (NM-0544), NFL.

The captures are ``fixtures/stat_yardage/``; its README has the provenance and what ESPN wrote on each play.
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures" / "stat_yardage"
ODDS = {"gameSpread": 2.5, "overUnder": 45.5, "homeFavorite": True, "gameSpreadAvailable": False}
_DRIVES: dict[int, dict] = {}


@functools.cache
def _summary(game_id: int) -> dict:
    with gzip.open(FIX / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


@functools.cache
def _run(game_id: int) -> tuple[pl.DataFrame, dict]:
    proc = NFLPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
    proc.espn_nfl_pbp(summary=_summary(game_id))
    game = proc.run_processing_pipeline()
    _DRIVES[game_id] = game["drives"]
    return proc.plays_frame, game["advBoxScore"]


def _impossible(game_id: int) -> dict[int, int]:
    plays = (p for d in _summary(game_id)["drives"]["previous"] for p in d["plays"])
    return {int(p["id"]): p["statYardage"] for p in plays if p.get("statYardage", 0) < -99}


@pytest.mark.parametrize(
    ("game_id", "play_id", "raw", "yards", "drive_yards"),
    [
        (260108004, 2601080041667, -999, 0, 76),  # no gain, 2nd and 5 then 3rd and 5
        (251030019, 2510300191138, -100, 3, 60),  # a 3-yard touchdown
        (250918021, 2509180210879, -100, 0, 60),  # a declined flag
        (281019019, 2810190191489, -100, -15, 17),  # a foul on the punt team, 4th and 13 at the 46 then 4th and 28
        (270916003, 2709160032649, -100, -15, -2),  # a foul before a field goal, whose start is not the ball's spot
    ],
)
def test_a_snap_takes_the_yards_the_ball_moved(game_id: int, play_id: int, raw: int, yards: int, drive_yards: int):
    assert _impossible(game_id)[play_id] == raw
    play = _run(game_id)[0].filter(pl.col("id").cast(pl.Int64) == play_id).row(0, named=True)
    assert play["statYardage"] == yards
    assert play["drive.yards"] == drive_yards


def test_the_end_distance_is_the_next_snaps():
    """ESPN's own end distance on this run is 1004."""
    play = _run(260108004)[0].filter(pl.col("id").cast(pl.Int64) == 2601080041667).row(0, named=True)
    assert (play["end.down"], play["end.distance"], play["end.yardsToEndzone"]) == (3, 5, 5)


def test_a_field_goals_start_is_not_the_foul_before_its_end():
    """4th and 5 at the 5, a 15-yard foul to the 20, then a 38-yard field goal ESPN starts at the 28."""
    play = _run(270916003)[0].filter(pl.col("id").cast(pl.Int64) == 2709160032649).row(0, named=True)
    assert (play["end.down"], play["end.distance"], play["end.yardsToEndzone"]) == (4, 20, 20)


def test_the_payload_keeps_no_spot_or_distance_off_the_field():
    """260108004 and 321007028 say "3rd & 1004" and "1st & 1009" in ESPN's end state."""
    for game_id in (260108004, 321007028):
        _run(game_id)
        bad = _impossible(game_id)
        ends = [p["end"] for d in _DRIVES[game_id]["previous"] for p in d["plays"] if int(p["id"]) in bad]
        assert len(ends) == len(bad)
        assert all((e.get("distance") or 0) <= 99 for e in ends)
        assert not any("& 10" in (e.get("downDistanceText") or "").replace("& 10 ", "") for e in ends)


def test_a_kickoffs_sentinel_is_null_and_its_drive_is_untouched():
    kicks = _impossible(321007028)
    assert len(kicks) == 3
    assert set(kicks.values()) == {-999}
    plays, _ = _run(321007028)
    rows = plays.filter(pl.col("id").cast(pl.Int64).is_in(list(kicks)))
    assert rows["statYardage"].to_list() == [None] * 3
    espn = {str(d["id"]): d["yards"] for d in _summary(321007028)["drives"]["previous"]}
    ours = dict(plays.select(pl.col("drive.id").cast(pl.String), "drive.yards").unique().drop_nulls().iter_rows())
    assert ours
    assert ours == {k: espn[k] for k in ours}


@pytest.mark.parametrize(
    ("game_id", "play_id", "said", "says"),
    [
        (260108004, 2601080041667, "-923 yards", "76 yards"),
        (251030019, 2510300191138, "-43 yards", "60 yards"),
        (250918021, 2509180210879, "-40 yards", "60 yards"),
        (281019019, 2810190191489, "-76 yards", "17 yards"),  # its drive.yards was already 17
        (270916003, 2709160032649, "-87 yards", "-2 yards"),  # and its was -2
    ],
)
def test_the_drive_text_says_the_drives_yards(game_id: int, play_id: int, said: str, says: str):
    was = next(d for d in _summary(game_id)["drives"]["previous"] if any(int(p["id"]) == play_id for p in d["plays"]))
    assert said in was["description"]
    play = _run(game_id)[0].filter(pl.col("id").cast(pl.Int64) == play_id).row(0, named=True)
    drive = next(d for d in _DRIVES[game_id]["previous"] if d["id"] == was["id"])
    for text in (play["drive.description"], drive["description"]):
        assert f" {says}," in text
        assert said not in text
    assert drive["yards"] == play["drive.yards"] == int(says.split()[0])


def test_the_power_run_flag_answers_for_every_run():
    plays, _ = _run(260108004)
    flags = plays.group_by("rush").agg(
        pl.col("power_rush_attempt").null_count().alias("nulls"),
        (pl.col("power_rush_attempt") == True).sum().alias("power"),
        (pl.col("power_rush_attempt") == False).sum().alias("other"),
    )
    runs = flags.filter(pl.col("rush") == True).row(0, named=True)
    assert runs["nulls"] == 0
    assert runs["power"] > 0
    assert runs["other"] > runs["power"]
    assert plays.filter(pl.col("rush") == False)["power_rush_attempt"].null_count() > 0


@pytest.mark.parametrize("game_id", [260108004, 251030019, 250918021, 321007028])
def test_the_power_run_rate_is_a_share_of_runs(game_id: int):
    """1.0 (10,074) or null (3,448) in all 13,522 published team games, 2002 to 2026; 0.0 to 0.15 on these eight."""
    plays, box = _run(game_id)
    for team in box["team"]:
        runs = plays.filter((pl.col("rush") == True) & (pl.col("pos_team") == team["pos_team"]))
        power = runs.filter(
            (pl.col("start.distance") < 2) & pl.col("start.down").is_in([3, 4]) & (pl.col("scrimmage_play") == True)
        ).height
        scrimmage = runs.filter(pl.col("scrimmage_play") == True).height
        assert team["rushing_power_rate"] == pytest.approx(power / scrimmage, abs=0.005)
        assert team["rushing_power_rate"] < 0.5
