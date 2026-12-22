"""ESPN's impossible ``statYardage`` on four college games (NM-0542).

The captures are ``fixtures/stat_yardage/`` (its README has the provenance and each play's raw numbers). Before the
repair the box gave Connecticut 11,571 yards at 175.3 a play in 400937467 and Arkansas 1,091 in 400547851, while ESPN's
own box says 434 and 499. ``total_yards`` counts penalty yards and ESPN's does not, so the totals here are the values
observed after the repair, with ESPN's beside them.
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import _TRY_TYPES, CFBPlayProcess
from sportsdataverse.football.stat_yardage import (
    MAX_STAT_YARDAGE,
    MIN_STAT_YARDAGE,
    repair_drive_payload,
    repair_stat_yardage,
)

# the runs carry no market spread on purpose; test_cfb_pbp_offline.py asserts this warning
pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game (400937467|400547851|401012776|401424416). no pregame spread is available "
    r"\(odds_source='injected', gameSpreadAvailable=False\); EPA/WP use spread 0\.0 / total 55\.5, "
    r"which no market set:sportsdataverse.errors.DefaultOddsWarning"
)

FIX = Path(__file__).parent / "fixtures" / "stat_yardage"
ODDS = {"gameSpread": 0.0, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}

# game: (play id, ESPN's statYardage, the real yards, the next snap's yards to the end zone)
PLAYS = {
    400937467: (400937467101858801, 11131, 15, 49),
    400547851: (400547851102949901, 561, 17, 37),
    401012776: (401012776102877001, -5114, -10, 52),
    401424416: (401424416104866901, 1105, -15, 30),
}
GAMES = sorted(PLAYS)
_DRIVES: dict[int, dict] = {}


@functools.cache
def _summary(game_id: int) -> str:
    with gzip.open(FIX / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return fh.read()


@functools.cache
def _run(game_id: int) -> tuple[pl.DataFrame, dict[int, dict]]:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=json.loads(_summary(game_id)))
    game = proc.run_processing_pipeline()
    _DRIVES[game_id] = game["drives"]
    return proc.plays_frame, {int(row["pos_team"]): row for row in game["advBoxScore"]["team"]}


def _play(game_id: int) -> dict:
    return _run(game_id)[0].filter(pl.col("id").cast(pl.Int64) == PLAYS[game_id][0]).row(0, named=True)


@pytest.mark.parametrize("game_id", GAMES)
def test_the_capture_holds_espns_number(game_id: int):
    plays = [p for d in json.loads(_summary(game_id))["drives"]["previous"] for p in d["plays"]]
    out_of_range = {
        int(p["id"]): p["statYardage"]
        for p in plays
        if not MIN_STAT_YARDAGE <= p.get("statYardage", 0) <= MAX_STAT_YARDAGE
    }
    assert out_of_range == {PLAYS[game_id][0]: PLAYS[game_id][1]}


@pytest.mark.parametrize("game_id", GAMES)
def test_the_play_takes_the_yards_to_the_next_snap(game_id: int):
    play = _play(game_id)
    _, _, yards, spot = PLAYS[game_id]
    assert play["statYardage"] == yards
    assert play["end.yardsToEndzone"] == spot
    assert play["start.yardsToEndzone"] - play["end.yardsToEndzone"] == yards


@pytest.mark.parametrize("game_id", GAMES)
def test_no_yardage_column_keeps_an_impossible_number(game_id: int):
    plays, _ = _run(game_id)
    yardage = [
        c
        for c, dtype in plays.schema.items()
        if dtype.is_numeric() and (c.startswith("yds_") or c in {"statYardage", "drive.yards", "penalty_yards_signed"})
    ]
    assert {"statYardage", "yds_penalty", "drive.yards"} <= set(yardage)
    worst = plays.select(pl.col(yardage).abs().max()).row(0, named=True)
    assert {c: v for c, v in worst.items() if v is not None and v > MAX_STAT_YARDAGE} == {}


@pytest.mark.parametrize(
    ("game_id", "team", "column", "value"),
    [
        (400937467, 41, "off_yards", 455),  # Connecticut, 11571 before; ESPN 434
        (400937467, 41, "total_pen_yards", 114),  # 11230 before
        (400547851, 8, "off_yards", 547),  # Arkansas, 1091 before; ESPN 499
        (401012776, 30, "total_yards", 618),  # USC, -4486 before
        (401012776, 30, "total_pen_yards", 25),  # -5079 before
        (401424416, 239, "total_yards", 587),  # Baylor, 1707 before
        (401424416, 239, "total_pen_yards", 9),  # 1129 before
    ],
)
def test_the_box_totals(game_id: int, team: int, column: str, value: int):
    assert _run(game_id)[1][team][column] == value


def test_yards_per_play_is_a_football_number():
    assert _run(400937467)[1][41]["yards_per_play"] == pytest.approx(6.89, abs=0.01)  # 175.3 before


def test_a_foul_does_not_read_the_last_digits_of_a_longer_number():
    """401424416's text says "1035 yards": the foul read 35, and now takes the play's 15."""
    assert abs(_play(401424416)["yds_penalty"]) == 15


def test_the_drive_loses_the_number_it_summed():
    play = _play(401012776)
    assert play["drive.yards"] == 19
    assert "19 yards" in play["drive.description"]


@pytest.mark.parametrize("game_id", GAMES)
def test_the_drives_in_the_payload_say_what_the_plays_say(game_id: int):
    """Game on Paper prints ``drives[].description``; 401012776's said "-5053 yards"."""
    play_id, _, yards, spot = PLAYS[game_id]
    play = _play(game_id)
    ours = _DRIVES[game_id]["previous"]
    espn = json.loads(_summary(game_id))["drives"]["previous"]
    assert len(ours) == len(espn)
    changed = [(a, b) for a, b in zip(ours, espn) if a != b]
    assert len(changed) == 1
    drive, was = changed[0]
    assert drive["yards"] == play["drive.yards"]
    assert f"{drive['yards']} yards" in drive["description"]
    row, raw = next((a, b) for a, b in zip(drive["plays"], was["plays"]) if a != b)
    assert (int(row["id"]), row["statYardage"], row["end"]["yardsToEndzone"]) == (play_id, yards, spot)
    assert {k: v for k, v in row.items() if k not in {"statYardage", "end"}} == {
        k: v for k, v in raw.items() if k not in {"statYardage", "end"}
    }


# -- the rule itself, on rows cut from the captures ---------------------------------------------------------------


def _frame(game_id: int) -> pl.DataFrame:
    plays = [
        {**p, "drive": {"id": d["id"], "yards": d["yards"], "description": d["description"]}}
        for d in json.loads(_summary(game_id))["drives"]["previous"]
        for p in d["plays"]
    ]

    def flat(node: dict, prefix: str = "") -> dict:
        out: dict = {}
        for key, value in node.items():
            if isinstance(value, dict):
                out |= flat(value, f"{prefix}{key}.")
            elif not isinstance(value, list):
                out[f"{prefix}{key}"] = value
        return out

    return pl.DataFrame([flat(p) for p in plays], infer_schema_length=None)


def _edges(frame: pl.DataFrame, value: int) -> pl.DataFrame:
    hit = ~pl.col("statYardage").is_between(MIN_STAT_YARDAGE, MAX_STAT_YARDAGE)
    return frame.with_columns(pl.when(hit).then(value).otherwise(pl.col("statYardage")).alias("statYardage"))


@pytest.mark.parametrize("value", [MIN_STAT_YARDAGE, MAX_STAT_YARDAGE])
def test_a_yardage_on_the_bound_is_left_alone(value: int):
    frame = _edges(_frame(400937467), value)
    assert repair_stat_yardage(frame).equals(frame)


@pytest.mark.parametrize("game_id", GAMES)
def test_every_other_row_keeps_every_value(game_id: int):
    frame = _frame(game_id)
    fixed = repair_stat_yardage(frame)
    assert fixed.schema == frame.schema
    other = pl.col("id") != str(PLAYS[game_id][0])
    drive = ["drive.yards", "drive.description"]  # every row of the drive carries the drive's own total
    assert fixed.filter(other).drop(drive).equals(frame.filter(other).drop(drive))


def test_a_frame_without_the_columns_comes_back():
    frame = pl.DataFrame({"statYardage": [11131]})
    assert repair_stat_yardage(frame).equals(frame)


def _with(frame: pl.DataFrame, play_id: int, **values: object) -> pl.DataFrame:
    """The captured game with some of one play's own values replaced, to reach a rule no capture exercises."""
    hit = pl.col("id") == str(play_id)
    return frame.with_columns(
        pl.when(hit).then(pl.lit(v)).otherwise(pl.col(c)).cast(frame.schema[c]).alias(c) for c, v in values.items()
    )


def _yards(frame: pl.DataFrame, play_id: int) -> int | None:
    return repair_stat_yardage(frame).filter(pl.col("id") == str(play_id))["statYardage"].item()


def test_a_kickoff_is_no_next_snap():
    """The row after 400937467101979301 is the same team's kickoff, 2nd down at the 65 in ESPN's own numbers."""
    play = 400937467101979301
    frame = _with(_frame(400937467), play, **{"statYardage": 9999})
    assert _yards(frame, play) == 3  # a rushing touchdown takes what was left
    # were it a foul with no end spot on the field, in a frame without drives, the kickoff's 65 would read as a loss of 62
    foul = _with(frame, play, **{"type.text": "Penalty"}).drop("drive.id")
    assert _yards(foul, play) is None


def test_a_snap_in_another_drive_is_no_next_snap():
    frame = _frame(400937467)
    play = PLAYS[400937467][0]
    alone = _with(frame, play, **{"drive.id": "other", "end.yardsToEndzone": 60})
    assert _yards(alone, play) == 64 - 60  # its own end spot, not the next drive's 49


@pytest.mark.parametrize("spot", [0, 100, 5300])
def test_a_start_spot_off_the_field_gives_no_yardage(spot: int):
    play = PLAYS[400937467][0]
    assert _yards(_with(_frame(400937467), play, **{"start.yardsToEndzone": spot}), play) is None


def test_the_end_text_is_the_next_snaps():
    """ESPN's own reads "1st & 10 at TTU -503"."""
    play, following = (400547851102949901, "1st & 10 at TTU 37")
    end = next(
        p["end"]
        for d in json.loads(_summary(400547851))["drives"]["previous"]
        for p in d["plays"]
        if int(p["id"]) == play
    )
    assert end["downDistanceText"] == "1st & 10 at TTU -503"
    row = repair_stat_yardage(_frame(400547851)).filter(pl.col("id") == str(play)).row(0, named=True)
    assert (row["end.downDistanceText"], row["end.possessionText"]) == (following, "TTU 37")


@pytest.mark.parametrize("kind", _TRY_TYPES)
def test_a_try_has_no_yardage(kind: str):
    play = PLAYS[400937467][0]
    assert _yards(_with(_frame(400937467), play, **{"type.text": kind}), play) is None


def test_a_right_drive_total_is_kept_beside_a_bad_play():
    """A total ESPN took from the spots (3 here, the sum is 19) stays: 3 plus the 90 this -100 is off by is still a
    possible drive, so being possible is not the test."""
    frame = _frame(401012776)
    play = PLAYS[401012776][0]
    drive = frame.filter(pl.col("id") == str(play))["drive.id"].item()
    right = pl.when(pl.col("drive.id") == drive).then(3).otherwise(pl.col("drive.yards")).alias("drive.yards")
    fixed = repair_stat_yardage(_with(frame, play, statYardage=-100).with_columns(right))
    assert set(fixed.filter(pl.col("drive.id") == drive)["drive.yards"]) == {3}


def test_two_bad_plays_in_one_drive_leave_the_drive_its_own_sum():
    frame = _frame(401012776)
    bad = PLAYS[401012776][0]
    drive = frame.filter(pl.col("id") == str(bad))["drive.id"].item()
    rows = frame.filter(pl.col("drive.id") == drive)
    at = rows["id"].to_list().index(str(bad))
    other = rows.row(at + 1, named=True)
    after = rows.row(at + 2, named=True)
    twice = _with(frame, int(other["id"]), statYardage=2000).with_columns(
        pl.when(pl.col("drive.id") == drive)
        .then(pl.col("drive.yards") + 2000 - other["statYardage"])
        .otherwise(pl.col("drive.yards"))
        .alias("drive.yards")
    )
    fixed = repair_stat_yardage(twice).filter(pl.col("drive.id") == drive)
    moved = other["start.yardsToEndzone"] - after["start.yardsToEndzone"]
    assert fixed["statYardage"].to_list()[at : at + 2] == [-10, moved]
    assert set(fixed["drive.yards"]) == {19 - other["statYardage"] + moved}


def test_text_team_ids_and_an_empty_end_column_are_read():
    frame = _frame(400937467).with_columns(
        pl.col("end.team.id").cast(pl.Int64), pl.lit(None).alias("end.down").cast(pl.Null)
    )
    assert _yards(frame, PLAYS[400937467][0]) == 15


def test_the_payload_repair_leaves_its_input_alone():
    drives = json.loads(_summary(401012776))["drives"]
    before = json.dumps(drives)
    plays = repair_stat_yardage(_frame(401012776))
    assert repair_drive_payload(drives, plays) != drives
    assert json.dumps(drives) == before


def test_drives_without_a_bad_play_come_back_as_they_were():
    drives = {"previous": json.loads(_summary(400937467))["drives"]["previous"][1:]}
    assert repair_drive_payload(drives, _frame(400937467)) is drives


def test_the_drive_in_progress_is_repaired_too():
    """A live game keeps its open drive in ``current``."""
    drives = json.loads(_summary(401012776))["drives"]["previous"]
    current = next(d for d in drives if d["yards"] < -99)
    live = repair_drive_payload({"current": current}, repair_stat_yardage(_frame(401012776)))
    assert live["current"]["yards"] == 19
    assert "19 yards" in live["current"]["description"]
