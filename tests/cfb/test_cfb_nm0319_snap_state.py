"""A run or pass ESPN files with an impossible snap state gets a real spot and down (NM-0319).

The validation cron's ``scrimmage_down_in_1_4`` and ``scrimmage_yards_to_endzone_1_99`` found about 275 such
rows 2004-26: scoring-summary touchdown rows at down 0 with a spot of 0 or 100 (most in overtime), 2004-05
drive starts at down 0, and 2005-13 / 2020 snaps filed "at the 0" or "at the 100". Nulling them nulled WPA on
real plays (401761632's game-winning overtime touchdown), so ``_repair_snap_spot_and_down`` repairs them instead.
Captures are the trimmed form in ``fixtures/nm0293/`` (see ``fixtures/README.md``).
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _repair_snap_spot_and_down

pytestmark = pytest.mark.filterwarnings(
    "ignore::sportsdataverse.errors.DefaultOddsWarning",
    "ignore::sportsdataverse.errors.PlayOrderWarning",
)

FIX = Path(__file__).parent / "fixtures" / "nm0293"
SCRIMMAGE = (pl.col("rush").eq(True) | pl.col("pass").eq(True)).fill_null(False)
GAMES = (401761632, 400760493, 400548203, 242480201, 263150197)


@cache
def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def _row(game_id: int, text: str, period: int | None = None) -> dict:
    rows = _plays(game_id).filter(pl.col("text").str.starts_with(text))
    if period is not None:
        rows = rows.filter(pl.col("period.number") == period)
    assert rows.height == 1, (game_id, text, rows.height)
    return rows.row(0, named=True)


def _state(row: dict) -> tuple:
    return row["start.down"], row["start.distance"], row["start.yardsToEndzone"]


@pytest.mark.parametrize("game_id", GAMES)
def test_every_snap_has_a_down_1_4_and_a_spot_1_99(game_id: int) -> None:
    bad = _plays(game_id).filter(
        SCRIMMAGE
        & (
            ~pl.col("start.down").is_between(1, 4).fill_null(True)
            | ~pl.col("start.yardsToEndzone").is_between(1, 99).fill_null(True)
        )
    )
    assert bad.height == 0, bad.select("text", "start.down", "start.yardsToEndzone").rows()


def test_an_overtime_summary_touchdown_keeps_its_wpa() -> None:
    # 2025 Texas State, 2OT: ESPN files only "Jo'Shon Barbie 1 Yd Run", down 0 at the 100
    row = _row(401761632, "Jo'Shon Barbie 1 Yd Run")
    assert _state(row) == (1, 1, 1)
    assert row["down_1"] is True
    assert row["EP_start"] is not None and row["EP_start"] > 3  # first and goal at the 1, not the own 0
    assert row["EPA"] is not None and row["wpa"] is not None


def test_a_summary_touchdown_started_as_far_out_as_it_gained() -> None:
    # 2015: down 0 at the 2 for a 27-yard run; at the 100 for a 2-yard run
    assert _row(400760493, "Drue Harris 27 Yd Run")["start.yardsToEndzone"] == 27
    assert _row(400760493, "Shaq Vann 2 Yd Run")["start.yardsToEndzone"] == 2


def test_a_summary_touchdown_takes_the_down_the_snap_before_ended_on() -> None:
    # 2014 overtime: "Johnston White run for 1 yd to the UthSt 24" ended 2nd and 9 at the 24
    assert _state(_row(400548203, "Dijon Paschal 24 Yd pass")) == (2, 9, 24)


def test_a_2004_drive_start_at_down_0_is_first_and_ten() -> None:
    # 2004 Oklahoma: the first snap after the kickoff (ESPN files no kickoff row), down 0 at the 65
    row = _row(242480201, "Kejuan Jones (OKLA) rushed left side for 8 yards.", period=1)
    assert _state(row) == (1, 10, 65)


def test_a_snap_after_a_kickoff_downed_at_the_0_starts_at_the_touchback_spot() -> None:
    # 2006: "kickoff for 65 yards downed at the Bayl 0", then ESPN starts the drive at the 100
    assert _row(263150197, "Paul Mosley rush for 26 yards to the Bayl 26")["start.yardsToEndzone"] == 80


def _frame(**cols) -> pl.DataFrame:
    base = {
        "type.text": ["Rush", "Rush"],
        "text": ["A run for 3 yds to the X 40", "B run for 2 yds"],
        "rush": [True, True],
        "pass": [False, False],
        "start.down": [1, 0],
        "start.distance": [10, 0],
        "start.yardsToEndzone": [43, 55],
        "end.down": [2, 3],
        "end.distance": [7, 5],
        "end.yardsToEndzone": [40, 53],
        "start.pos_team.id": ["1", "1"],
        "down_1": [True, False],
        "down_2": [False, False],
        "down_3": [False, False],
        "down_4": [False, False],
    }
    base.update(cols)
    return pl.DataFrame(base)


def test_a_mid_drive_down_0_with_no_snap_ending_at_its_spot_is_null() -> None:
    out = _repair_snap_spot_and_down(_frame())
    assert out.row(1, named=True)["start.down"] is None and out.row(1, named=True)["start.distance"] is None
    assert out.row(0, named=True)["start.down"] == 1  # a good row is untouched


def test_a_mid_drive_down_0_takes_the_end_state_of_the_snap_before() -> None:
    out = _repair_snap_spot_and_down(_frame(**{"start.yardsToEndzone": [43, 40]}))
    assert _state(out.row(1, named=True)) == (2, 7, 40) and out["down_2"].to_list() == [False, True]


def test_a_period_marker_typed_a_run_is_left_alone() -> None:
    out = _repair_snap_spot_and_down(_frame(text=["A run for 3 yds", "End of OT"]))
    assert _state(out.row(1, named=True)) == (0, 0, 55)
    assert out["rush"].to_list() == [True, True]


def test_a_snap_at_the_0_with_no_better_source_starts_at_the_99_or_the_25_in_overtime() -> None:
    lone = {"start.down": [1, 1], "start.yardsToEndzone": [43, 0], "start.pos_team.id": ["1", "2"]}
    lone["end.pos_team.id"] = ["1", "2"]
    assert _repair_snap_spot_and_down(_frame(**lone))["start.yardsToEndzone"].to_list() == [43, 99]
    overtime = _repair_snap_spot_and_down(_frame(**lone, **{"period.number": [5, 5]}))
    assert overtime["start.yardsToEndzone"].to_list() == [43, 25]


def test_a_snap_at_the_100_takes_the_spot_its_drive_last_ended_at() -> None:
    drive = {"start.down": [1, 2], "start.yardsToEndzone": [43, 100], "end.pos_team.id": ["1", "1"]}
    assert _repair_snap_spot_and_down(_frame(**drive))["start.yardsToEndzone"].to_list() == [43, 40]


def test_valid_rows_and_a_null_down_are_untouched() -> None:
    frame = _frame(**{"start.down": [1, None], "start.distance": [10, None], "down_1": [True, None]})
    assert _repair_snap_spot_and_down(frame).equals(frame)


def test_the_first_snap_of_a_game_at_down_0_is_first_and_ten() -> None:
    out = _repair_snap_spot_and_down(_frame(**{"start.down": [0, 2], "start.distance": [0, 7]}))
    assert _state(out.row(0, named=True)) == (1, 10, 43)


def test_a_null_end_state_is_not_filled_from_further_back() -> None:
    # the snap before ended at 40 with no down on file: no down to borrow, so the mid-drive down 0 stays null
    frame = _frame(
        **{
            "type.text": ["Rush", "Rush", "Rush"],
            "text": ["A run", "B run", "C run"],
            "rush": [True] * 3,
            "pass": [False] * 3,
            "start.down": [1, 2, 0],
            "start.distance": [10, 7, 0],
            "start.yardsToEndzone": [45, 43, 40],
            "end.down": [2, None, 3],
            "end.distance": [7, None, 4],
            "end.yardsToEndzone": [43, 40, 36],
            "start.pos_team.id": ["1"] * 3,
            "end.pos_team.id": ["1"] * 3,
            "down_1": [True, False, False],
            "down_2": [False, True, False],
            "down_3": [False] * 3,
            "down_4": [False] * 3,
        }
    )
    assert _state(_repair_snap_spot_and_down(frame).row(2, named=True)) == (None, None, 40)


def test_a_touchdown_with_no_gain_on_file_keeps_no_invented_spot() -> None:
    td = {"type.text": ["Rush", "Rushing Touchdown"], "text": ["A run", "B runs in for a TD"]}
    td["start.pos_team.id"] = ["1", "2"]
    at_100 = _repair_snap_spot_and_down(_frame(**td, **{"start.yardsToEndzone": [43, 100]}))
    at_0 = _repair_snap_spot_and_down(_frame(**td, **{"start.yardsToEndzone": [43, 0]}))
    assert at_100["start.yardsToEndzone"].to_list() == [43, None]
    assert at_0["start.yardsToEndzone"].to_list() == [43, 1]


def test_an_interception_return_touchdown_is_no_offensive_touchdown() -> None:
    # its "for 44 yards" is the return: the snap's spot comes from the drive, not the text
    pick = {
        "type.text": ["Rush", "Interception Return Touchdown"],
        "rush": [True, False],
        "pass": [False, True],
        "text": ["A run", "B pass intercepted by C, returned for 44 yards for a TOUCHDOWN"],
        "start.down": [1, 2],
        "start.yardsToEndzone": [43, 100],
        "end.pos_team.id": ["1", "2"],
    }
    assert _repair_snap_spot_and_down(_frame(**pick))["start.yardsToEndzone"].to_list() == [43, 40]


def test_a_2012_completion_typed_a_touchdown_after_a_touchback_starts_at_the_25() -> None:
    # 2012 files a plain completion "Passing Touchdown" (scoringPlay False) at the 0 after a touchback:
    # its "for 7 yards" is no distance to the end zone
    row = {
        "type.text": ["Kickoff", "Passing Touchdown"],
        "text": [
            "X kickoff 65 yards to the BAYLOR0, touchback.",
            "Florence, Nick pass complete to T for 7 yards to the BAYLOR32.",
        ],
        "rush": [False, False],
        "pass": [False, True],
        "scoringPlay": [False, False],
        "season": [2012, 2012],
        "start.down": [None, 1],
        "start.distance": [None, 10],
        "start.yardsToEndzone": [35, 0],
        "end.yardsToEndzone": [0, 68],
        "start.pos_team.id": ["2", "1"],
        "end.pos_team.id": ["1", "1"],
    }
    out = _repair_snap_spot_and_down(_frame(**row))
    assert _state(out.row(1, named=True)) == (1, 10, 75)


def test_a_possession_note_typed_a_play_is_left_alone() -> None:
    out = _repair_snap_spot_and_down(
        _frame(text=["A run", "WFrst ball on Syrac 25."], **{"start.yardsToEndzone": [43, 0]})
    )
    assert _state(out.row(1, named=True)) == (0, 0, 0)
    assert out["rush"].to_list() == [True, True]


def test_a_loss_from_espns_0_starts_at_the_1() -> None:
    lost = {"start.yardsToEndzone": [43, 0], "statYardage": [3, -24]}
    assert _repair_snap_spot_and_down(_frame(**lost))["start.yardsToEndzone"].to_list() == [43, 1]


def test_a_spot_repaired_to_null_takes_no_yard_line_to_refill_it() -> None:
    # a touchdown filed at the 100 with no gain anywhere has no spot to give
    td = {"type.text": ["Rush", "Rushing Touchdown"], "text": ["A run for 3 yds", "B run, TOUCHDOWN"]}
    td |= {"start.yardsToEndzone": [43, 100], "start.yardLine": [57, 100], "start.pos_team.id": ["1", "2"]}
    out = _repair_snap_spot_and_down(_frame(**td))
    assert out["start.yardsToEndzone"].to_list() == [43, None]
    assert out["start.yardLine"].to_list() == [57, None]


def test_the_snap_after_a_kickoff_opens_a_possession_even_under_the_same_pos_team() -> None:
    # ESPN's kickoff row already names the receiver as pos_team, and its end spot is still the 0 here
    kick = {
        "type.text": ["Kickoff", "Rush"],
        "text": ["X kickoff for 65 yards, touchback.", "B run for 4 yds"],
        "rush": [False, True],
        "season": [2014, 2014],
        "start.yardsToEndzone": [35, 100],
        "end.yardsToEndzone": [0, 71],
        "start.pos_team.id": ["2", "2"],
        "end.pos_team.id": ["2", "2"],
    }
    assert _state(_repair_snap_spot_and_down(_frame(**kick)).row(1, named=True)) == (1, 10, 75)


def test_an_unknown_previous_distance_is_not_read_as_goal_to_go() -> None:
    drive = {"start.down": [1, 0], "end.yardsToEndzone": [40, 37], "end.distance": [None, 5]}
    drive |= {"start.yardsToEndzone": [43, 40], "end.pos_team.id": ["1", "1"]}
    assert _state(_repair_snap_spot_and_down(_frame(**drive)).row(1, named=True)) == (2, None, 40)


def test_an_unknown_previous_distance_stays_unknown_on_a_touchdown() -> None:
    td = {"type.text": ["Rush", "Rushing Touchdown"], "text": ["A run for 3 yds", "B 15 Yd Run (C Kick)"]}
    td |= {"start.down": [2, 0], "end.down": [3, 4], "end.yardsToEndzone": [15, 0], "end.distance": [None, 0]}
    td |= {"start.yardsToEndzone": [18, 15], "end.pos_team.id": ["1", "1"], "scoringPlay": [False, True]}
    assert _state(_repair_snap_spot_and_down(_frame(**td)).row(1, named=True)) == (3, None, 15)


def test_a_kickoffs_end_state_is_not_carried_onto_the_receivers_first_snap() -> None:
    kick = {
        "type.text": ["Kickoff", "Rush"],
        "text": ["X kickoff for 60 yards returned by Y for 22 yards", "B run for 4 yds"],
        "rush": [False, True],
        "start.down": [0, 0],
        "start.yardsToEndzone": [35, 73],
        "end.yardsToEndzone": [73, 69],
        "end.down": [1, 2],
        "end.distance": [7, 6],
        "start.pos_team.id": ["2", "2"],
        "end.pos_team.id": ["2", "2"],
    }
    assert _state(_repair_snap_spot_and_down(_frame(**kick)).row(1, named=True)) == (1, 10, 73)
