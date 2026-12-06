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
    r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)
FIX = Path(__file__).parent / "fixtures"


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    path = next(FIX.glob(f"summary_{game_id}*.json*"))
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
    ],
)
def test_a_tries_no_play_is_not_the_touchdowns(play_id, td):
    row = _row(play_id)
    assert row["penalty_no_play"] is False and row[td] is True
    # the touchdown's EPA is no penalty's, and the rushing touchdown no penalty first down
    assert row["EPA_penalty_direct"] is None
    assert not row.get("first_down_penalty")


@pytest.mark.parametrize(
    ("play_id", "flag", "yards"),
    [
        # "Pass Reception ... for 4 yards to the BAY43, End Of Play PENALTY BAY Holding ... NO PLAY"
        (401756930219, "completion", "yds_receiving"),
        # "Rush ... for 7 yards gain to the BAY08 ... PENALTY CIN Holding offsetting ... offsetting. NO PLAY"
        (401756930520, "rush", "yds_rushed"),
        # a fumbled catch ESPN typed "Fumble Recovery (Opponent)", its holding enforced: NO PLAY
        (401752753637, "completion", "yds_receiving"),
    ],
)
def test_a_snap_espn_ruled_no_play_gains_nothing(play_id, flag, yards):
    row = _row(play_id)
    assert row["type.text"] != "Penalty" and row["penalty_no_play"] is True
    assert row[flag] is False and row[yards] is None
    assert row["pass_attempt"] is False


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
