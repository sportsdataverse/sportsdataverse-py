"""ESPN's NO PLAY marker on the row's own play: a try's marker is not the touchdown's, and an erased snap gains nothing.

Real 2025 vendor rows, processed offline from the committed summaries.
"""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+. no pregame (spread|total) is available:sportsdataverse.errors.DefaultOddsWarning"
)
FIX = Path(__file__).parent / "fixtures"


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    path = next(FIX.rglob(f"summary_{game_id}*.json*"))
    raw = path.read_bytes()
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress(raw) if path.suffix == ".gz" else raw))
    proc.run_processing_pipeline()
    return proc.plays_frame


def _row(play_id: int) -> dict:
    """A play id is its 9-digit game id followed by the play's sequence."""
    return _plays(int(str(play_id)[:9])).filter(pl.col("id") == play_id).row(0, named=True)


@pytest.mark.parametrize(
    ("play_id", "td"),
    [
        # "... to the WSU00 TOUCHDOWN, clock 05:49 #10 T.Ti'a pass attempt failed PENALTY WSU Offside ... NO PLAY #34 ..."
        (401752946733, "pass_td"),
        # "... rush left for 1 yard gain to the CIN00 TOUCHDOWN, clock 13:34 #13 S.Robertson pass attempt failed ..."
        (401756930616, "rush_td"),
        # "... for 76 yards gain to the Hokies00 TOUCHDOWN, clock 07:49, 1ST DOWN #10 Q.Henicle pass attempt failed ..."
        (401858221773, "rush_td"),
        # "... for 45 yards to the ARK00 TOUCHDOWN, clock 13:43, 1ST DOWN. ... kick attempt failed PENALTY ARK Offside"
        (401752753428, "pass_td"),
        (401760426735, "td_play"),
        # "... to the CIN00 TOUCHDOWN, clock 10:36 PENALTY CIN Pass Interference declined #13 ... pass attempt failed"
        (401756930467, "pass_td"),
    ],
)
def test_a_tries_no_play_is_not_the_touchdowns(play_id, td):
    row = _row(play_id)
    assert row["penalty_no_play"] is False and row[td] is True
    # the try's foul happened (penalty_flag) but did nothing to the touchdown: it stands, with no penalty first down
    assert row["penalty_flag"] is True and row["penalty_negated_play"] is False
    assert row["penalty_enforcement"] == "play_stands" and row["first_down_penalty"] is False
    # what the row's fouls were stays on the whole text: the team penalty box counts the same fouls as before
    assert row["penalty_all_declined"] == (row["penalty_count"] == row["penalty_declined_count"] > 0)


@pytest.mark.parametrize(
    ("play_id", "flag", "yards"),
    [
        # "Pass Reception ... for 4 yards to the BAY43, End Of Play PENALTY BAY Holding ... NO PLAY"
        (401756930219, "completion", "yds_receiving"),
        # "Rush ... for 7 yards gain to the BAY08 ... PENALTY CIN Holding offsetting ... offsetting. NO PLAY"
        (401756930520, "rush", "yds_rushed"),
        # a fumbled catch ESPN typed "Fumble Recovery (Opponent)", its holding enforced: NO PLAY
        (401752753637, "completion", "yds_receiving"),
        # a sack, roughing the passer: "... NO PLAY"
        (401754372745, "sack", "yds_sacked"),
    ],
)
def test_a_snap_espn_ruled_no_play_gains_nothing(play_id, flag, yards):
    row = _row(play_id)
    assert row["type.text"] != "Penalty" and row["penalty_no_play"] is True
    assert row[flag] is False and row[yards] is None
    # the Penalty-typed convention: no attempt, target, pass or scrimmage play; a first down only if the foul gave it
    for col in ("pass_attempt", "target", "pass", "scrimmage_play", "first_down_yards"):
        assert row[col] is False, col
    assert row["first_down_created"] is row["first_down_penalty"]


def test_a_no_play_in_a_reversed_call_does_not_erase_the_ruling():
    # "pass incomplete ... The previous play is under automatic review - "Targeting". CALL OVERTURNED. (Original Play:
    # ... PENALTY VT Targeting ... NO PLAY": the incompletion stood, and is J.Sagapolutele's attempt (ESPN 24/39)
    row = _row(401754372930)
    assert row["penalty_no_play"] is False and row["pass_attempt"] is True and row["pass"] is True
    assert row["penalty_enforcement"] == "play_stands" and row["first_down_penalty"] is False


_SETUP = CFBPlayProcess._CFBPlayProcess__setup_penalty_data


def test_a_tries_pre_snap_foul_before_its_first_clause_is_not_the_touchdowns():
    # 2026 release rows (401858465 #412, 401871093 #443 and 11 more): the try's false start is written after the
    # touchdown's clock tail but before the try's first clause; ESPN scored the touchdown
    text = (
        "#3 X rush middle for 2 yards gain to the Illini00 TOUCHDOWN, clock 12:34 PENALTY OhioSt False Start (#76 Y)"
        " 5 yards from Illini03 to Illini08. NO PLAY #96 C.Hawkins kick attempt good"
    )
    frame = pl.DataFrame({"type.text": ["Rushing Touchdown"], "text": [text], "scoringPlay": [True]})
    row = _SETUP(CFBPlayProcess.__new__(CFBPlayProcess), frame).row(0, named=True)
    assert row["penalty_flag"] is True and row["penalty_no_play"] is False
    assert row["penalty_enforcement"] == "play_stands" and row["penalty_negated_play"] is False


def test_a_play_nullified_by_penalty_still_stands_to_the_spot():
    # "for 44 yards to the OSU00 TOUCHDOWN nullified by penalty ... 10 yards from OSU42": no NO PLAY, credited 2
    row = _row(401752946760)
    assert row["penalty_no_play"] is True and row["completion"] is True and row["yds_receiving"] == 2


def test_a_penalty_typed_run_creates_no_rushing_first_down():
    # 401858439 #370, a run ESPN typed "Penalty" (credited 2 to the spot): it reaches the rush box, but a "Penalty" row
    # is never a scrimmage play, so its first down stays the penalty's, out of rushing_first_downs_created
    row = _row(401858439370)
    assert row["type.text"] == "Penalty" and row["rush"] is True
    assert row["scrimmage_play"] is False and row["first_down_created"] is False
