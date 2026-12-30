"""Win probability after the newest play of a game in progress, when it changed possession (offline).

Real ESPN games cut right after a change of possession, as the feed looks until the next play arrives. The end
state is the other team's view; it was scored with the first team's margin and never turned back, so a punt or an
interception showed the wrong team's chance until the next snap. The finished game says what the number should be.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures"
CHANGED = pl.col("start.pos_team.id") != pl.col("end.pos_team.id")


def _summary(game_id: int) -> dict:
    (path,) = [p for p in FIX.rglob(f"summary_{game_id}_trimmed.json.gz")]
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _plays(game_id: int, summary: dict) -> pl.DataFrame:
    odds = {"gameSpread": 2.5, "overUnder": 45.5, "homeFavorite": True, "gameSpreadAvailable": False}
    proc = NFLPlayProcess(gameId=game_id, join_participants=False, odds_override=odds)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def _live_after(summary: dict, play_id: int) -> dict:
    """The summary as it stood when ``play_id`` was the newest play."""
    cut = copy.deepcopy(summary)
    drives = []
    for drive in cut["drives"]["previous"]:
        drives.append(drive)
        ids = [int(p["id"]) for p in drive["plays"]]
        if play_id in ids:
            drive["plays"] = drive["plays"][: ids.index(play_id) + 1]
            break
    cut["drives"]["previous"] = drives
    cut["header"]["competitions"][0]["status"]["type"].update(state="in", completed=False)
    return cut


@pytest.mark.parametrize(
    ("game_id", "play_type"),
    [
        (331208021, "Punt"),
        (260101021, "Interception Return"),
        (401671719, "Fumble Recovery (Opponent)"),
        (271209009, "Punt Return Touchdown"),
    ],
)
def test_the_newest_play_reads_as_it_will_once_the_next_one_arrives(game_id, play_type):
    summary = _summary(game_id)
    final = _plays(game_id, copy.deepcopy(summary)).filter(CHANGED, pl.col("type.text") == play_type)
    assert final.height
    row = final.row(final.height // 2, named=True)
    live = _plays(game_id, _live_after(summary, row["id"])).filter(pl.col("id") == row["id"]).row(0, named=True)
    assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.03)
    assert live["wpa"] == pytest.approx(row["wpa"], abs=0.03)
    # one board, whichever team reads it
    assert live["home_wp_after"] + live["away_wp_after"] == pytest.approx(1.0)


@pytest.mark.parametrize(
    ("game_id", "play_id"),
    [
        (401326383, 4013263832990),  # ESPN leaves the kicking team in end.pos_team on this touchback
    ],
)
def test_a_touchback_keeps_the_receivers_view(game_id, play_id):
    summary = _summary(game_id)
    row = _plays(game_id, copy.deepcopy(summary)).filter(pl.col("id") == play_id).row(0, named=True)
    live = _plays(game_id, _live_after(summary, play_id)).filter(pl.col("id") == play_id).row(0, named=True)
    assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.03)


def test_the_newest_play_that_kept_possession_is_untouched():
    summary = _summary(331208021)
    final = _plays(331208021, copy.deepcopy(summary))
    row = final.filter(~CHANGED, pl.col("type.text") == "Rush").row(5, named=True)
    live = _plays(331208021, _live_after(summary, row["id"])).filter(pl.col("id") == row["id"]).row(0, named=True)
    assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.05)


def _row(plays: pl.DataFrame, play_id: int) -> dict:
    return plays.filter(pl.col("id") == play_id).row(0, named=True)


@pytest.mark.parametrize(
    ("game_id", "play_id"),
    [
        (401671696, 4016716962840),  # a landing-zone kickoff: "Touchback to the SF 20", not the 30
        (401671886, 4016718863741),  # an onside kick the receiving team falls on: ESPN keeps both ends with it
        (401772776, 4017727762481),  # a punt fumbled back to the kicking team
        (401326410, 4013264101633),  # first and goal at the 2, which ESPN ends "1st & 10"
        (401671696, 4016716961315),  # offensive holding replays the down; ESPN counts it
        (401671719, 4016717191578),  # offside wipes out 3rd and 5 at the 12: first and goal, not 4th and 5
        (401671719, 401671719502),  # too many men on 1st and 10: 1st and 5, not 2nd and 10
        (401671719, 401671719284),  # a false start on 2nd and 9: 2nd and 14, not 2nd and 10
        (401326443, 4013264432017),  # a field goal as the first half ends: the second-half kickoff is next
    ],
)
def test_the_newest_play_ends_where_the_next_one_will_start(game_id, play_id):
    summary = _summary(game_id)
    final = _row(_plays(game_id, copy.deepcopy(summary)), play_id)
    live = _row(_plays(game_id, _live_after(summary, play_id)), play_id)
    assert live["home_wp_after"] == pytest.approx(final["home_wp_after"], abs=0.015)
    # the clock the play ran is not known yet, which moves its expected points a little
    assert live["EPA"] == pytest.approx(final["EPA"], abs=0.15)
    state = ["end.pos_team.id", "end.down", "end.distance", "end.yardsToEndzone"]
    assert [live[c] for c in state] == [final[c] for c in state]


@pytest.mark.parametrize(
    ("text", "down", "distance"),
    [
        # 4018731463619 (TB at ATL, 2026): ESPN ends it 3rd and 10 at the 34, the next snap is 1st and 10
        (
            "(Shotgun) B.Mayfield sacked at ATL 49 for -10 yards (C.Thomas). PENALTY on ATL-M.Smith, Taunting, 15 yards, "
            "enforced at ATL 49.",
            1,
            10,
        ),
        # the same play had the flag been declined, or five yards for offside
        ("(Shotgun) B.Mayfield sacked at ATL 49 for -10 yards (C.Thomas).", 3, 10),
        (
            "(Shotgun) B.Mayfield sacked at ATL 49 for -10 yards (C.Thomas). PENALTY on ATL-M.Smith, Defensive Offside, "
            "5 yards, enforced at ATL 49.",
            3,
            10,
        ),
    ],
)
def test_a_personal_foul_on_the_defense_gives_a_first_down(text, down, distance):
    from sportsdataverse.nfl.nfl_pbp import _end_state_of_newest_play

    play = {
        "type.text": "Sack", "text": text, "status_type_completed": False, "scoringPlay": False,
        "penalty_no_play": False, "homeTeamId": 1, "homeTeamAbbrev": "ATL", "awayTeamAbbrev": "TB",
        "start.pos_team.id": 27, "end.pos_team.id": 27, "start.down": 2, "start.distance": 15,
        "start.yardsToEndzone": 39, "end.down": 3, "end.distance": 10, "end.yardsToEndzone": 34,
    }  # fmt: skip
    ended = _end_state_of_newest_play(pl.DataFrame([play])).row(0, named=True)
    assert (ended["end.down"], ended["end.distance"]) == (down, distance)
    # a finished game is left alone: the next snap has settled it
    done = pl.DataFrame([{**play, "status_type_completed": True}])
    assert _end_state_of_newest_play(done).equals(done)


def test_a_replayed_down_is_marked_off_from_midfield():
    from sportsdataverse.nfl.nfl_pbp import _end_state_of_newest_play

    # midfield has no team in the text; the foul is marked off from the 50 all the same
    play = {
        "type.text": "Rush", "text": "B.Hall up the middle to 50 for 5 yards. PENALTY on NYJ-J.Simpson, Offensive "
        "Holding, 10 yards, enforced at 50.", "status_type_completed": False, "scoringPlay": False,
        "penalty_no_play": False, "homeTeamId": 20, "homeTeamAbbrev": "NYJ", "awayTeamAbbrev": "NE",
        "start.pos_team.id": 20, "end.pos_team.id": 20, "start.down": 1, "start.distance": 10,
        "start.yardsToEndzone": 55, "end.down": 2, "end.distance": 5, "end.yardsToEndzone": 60,
    }  # fmt: skip
    ended = _end_state_of_newest_play(pl.DataFrame([play])).row(0, named=True)
    assert (ended["end.down"], ended["end.distance"], ended["end.yardsToEndzone"]) == (1, 15, 60)


def test_offsetting_fouls_replay_the_down():
    from sportsdataverse.nfl.nfl_pbp import _end_state_of_newest_play

    # 4018731532635 (SF at KC, 2026): ESPN ends it 2nd and 10, the next snap is 1st and 10 again
    text = (
        "B.Purdy pass short left to C.McCaffrey to KC 21 for 8 yards (N.Bolton; C.Roland-Wallace). Penalty on "
        "KC-C.Roland-Wallace, Tripping, offsetting, enforced at KC 29 - No Play. Penalty on SF-K.Juszczyk, Offensive "
        "Pass Interference, offsetting."
    )
    play = {
        "type.text": "Penalty", "text": text, "status_type_completed": False, "scoringPlay": False,
        "penalty_no_play": True, "homeTeamId": 12, "homeTeamAbbrev": "KC", "awayTeamAbbrev": "SF",
        "start.pos_team.id": 25, "end.pos_team.id": 25, "start.down": 1, "start.distance": 10,
        "start.yardsToEndzone": 29, "end.down": 2, "end.distance": 10, "end.yardsToEndzone": 29,
    }  # fmt: skip
    ended = _end_state_of_newest_play(pl.DataFrame([play])).row(0, named=True)
    assert (ended["end.down"], ended["end.distance"], ended["end.yardsToEndzone"]) == (1, 10, 29)


@pytest.mark.parametrize(
    ("ruling", "down", "distance"),
    [
        # 400791590641 (NYG at DAL, 2015): the foul is told again after the review, so it stands, once
        (
            "R.Jennings left tackle to DAL 49 for 7 yards (A.Hitchens). PENALTY on DAL-B.Carr, Unnecessary Roughness, "
            "15 yards, enforced at DAL 49.",
            1,
            10,
        ),
        # the review took it back
        ("R.Jennings left tackle to DAL 49 for 7 yards (A.Hitchens).", 2, 3),
    ],
)
def test_a_review_leaves_only_the_fouls_told_after_it(ruling, down, distance):
    from sportsdataverse.nfl.nfl_pbp import _end_state_of_newest_play

    text = (
        "R.Jennings left tackle to DAL 47 for 9 yards (A.Hitchens). PENALTY on DAL-B.Carr, Personal Foul, 15 yards, "
        "enforced at DAL 47. New York Giants challenged the fumble ruling, and the play was REVERSED. "
    )
    play = {
        "type.text": "Rush", "text": text + ruling, "status_type_completed": False, "scoringPlay": False,
        "penalty_no_play": False, "homeTeamId": 6, "homeTeamAbbrev": "DAL", "awayTeamAbbrev": "NYG",
        "start.pos_team.id": 19, "end.pos_team.id": 19, "start.down": 1, "start.distance": 10,
        "start.yardsToEndzone": 56, "end.down": 2, "end.distance": 3, "end.yardsToEndzone": 49,
    }  # fmt: skip
    ended = _end_state_of_newest_play(pl.DataFrame([play])).row(0, named=True)
    assert (ended["end.down"], ended["end.distance"]) == (down, distance)


@pytest.fixture(scope="module")
def scores() -> tuple[dict, pl.DataFrame]:
    summary = _summary(401772776)
    final = _plays(401772776, copy.deepcopy(summary))
    return summary, final.filter(pl.col("scoringPlay") == True, pl.col("period") <= 4)  # noqa: E712


def test_a_score_is_worth_the_kickoff_that_follows_it(scores):
    summary, final = scores
    assert {"Field Goal Good", "Rushing Touchdown", "Passing Touchdown"} & set(final["type.text"])
    assert final.height >= 6
    for row in final.iter_rows(named=True):
        live = _row(_plays(401772776, _live_after(summary, row["id"])), row["id"])
        assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.02), row["text"]


def _before_its_try(summary: dict, play_id: int) -> dict:
    """The live summary before the touchdown's extra point: ESPN posts the six points first."""
    cut = _live_after(summary, play_id)
    play = cut["drives"]["previous"][-1]["plays"][-1]
    before = cut["drives"]["previous"][-2]["plays"][-1]
    side = "homeScore" if play["homeScore"] > before["homeScore"] else "awayScore"
    play["text"] = play["text"].split("TOUCHDOWN")[0] + "TOUCHDOWN."
    play[side] -= 1
    return cut


def test_a_touchdown_waits_for_its_try(scores):
    summary, final = scores
    made = final.filter(
        pl.col("type.text").str.contains("Touchdown"), pl.col("text").str.contains("extra point is GOOD")
    )
    row = made.row(0, named=True)
    waiting = _before_its_try(summary, row["id"])
    live = _row(_plays(401772776, copy.deepcopy(waiting)), row["id"])
    sign = 1 if row["home_wp_after"] > row["home_wp_before"] else -1
    # the point is likely, not sure: a little below the made kick
    assert 0 < sign * (row["home_wp_after"] - live["home_wp_after"]) < 0.02
    # a penalty wipes the kick out: it is still to come, and the board stands
    drive = waiting["drives"]["previous"][-1]["plays"]
    again = copy.deepcopy(drive[-1])
    again.update(id=str(row["id"] + 3), sequenceNumber=str(int(again["sequenceNumber"]) + 300), scoringPlay=False)
    again["type"] = {"id": "8", "text": "Penalty"}
    again["text"] = "Extra point is GOOD. PENALTY on BUF-J.Allen, False Start, 5 yards, enforced at BLT 15 - No Play."
    again["start"].update(down=0, distance=15, yardsToEndzone=15)
    drive.append(again)
    plays = _plays(401772776, waiting)
    assert _row(plays, row["id"] + 3)["home_wp_after"] == pytest.approx(live["home_wp_after"], abs=1e-6)


def test_a_try_on_its_own_row_hands_the_ball_over(scores):
    summary, final = scores
    made = final.filter(
        pl.col("type.text").str.contains("Touchdown"), pl.col("text").str.contains("extra point is GOOD")
    )
    row = made.row(0, named=True)
    split = _before_its_try(summary, row["id"])
    drive = split["drives"]["previous"][-1]["plays"]
    point = copy.deepcopy(drive[-1])
    side = "homeScore" if row["start.is_home"] else "awayScore"
    point.update(id=str(row["id"] + 3), sequenceNumber=str(int(point["sequenceNumber"]) + 300), scoringPlay=True)
    point["start"].update(down=-1, distance=-1, yardsToEndzone=2)
    drive.append(point)
    for kind, text, points in (
        ("Extra Point Good", "Extra point is GOOD.", 1),
        ("Two-Point Conversion Good", "TWO-POINT CONVERSION ATTEMPT. ATTEMPT SUCCEEDS.", 2),
        ("Extra Point Missed", "Extra point is No Good, Wide Left.", 0),
    ):
        point["type"] = {"id": "0", "text": kind}
        point.update({"text": text, "scoringPlay": points > 0, side: drive[-2][side] + points})
        live = _row(_plays(401772776, copy.deepcopy(split)), row["id"] + 3)
        # the made kick is the finished game's board; two points are worth a little more, none a little less
        gap = (1 if row["start.is_home"] else -1) * (live["home_wp_after"] - row["home_wp_after"])
        assert {1: abs(gap) < 0.005, 2: 0 <= gap < 0.05, 0: -0.05 < gap <= 0}[points], (kind, gap)


def test_a_score_a_foul_gave_still_ends_the_half():
    """A foul in the end zone gives a safety and its text says "No Play"; at 0:00 the second half is next."""
    from sportsdataverse.nfl.ep_wp import _value_newest_score

    class Board:
        """Keeps the features it is asked about."""

        def predict(self, matrix):
            self.asked = matrix.get_data().toarray()
            return np.full(self.asked.shape[0], 0.5)

    # 4013264432017: a field goal as the first half ends
    summary = _live_after(_summary(401326443), 4013264432017)
    plays = _plays(401326443, summary)
    asked = {}
    for wiped, scored in ((False, True), (True, True), (True, False)):
        board = Board()
        row = plays["id"] == 4013264432017
        flagged = plays.with_columns(
            penalty_no_play=pl.when(row).then(wiped).otherwise("penalty_no_play"),
            scoringPlay=pl.when(row).then(scored).otherwise("scoringPlay"),
            td_play=pl.when(row).then(False).otherwise("td_play"),
        )
        _value_newest_score(flagged, plays["end.pos_score_diff"], np.zeros(plays.height), board)
        asked[wiped, scored] = getattr(board, "asked", None)
    assert asked[False, True] is not None
    np.testing.assert_array_equal(asked[True, True], asked[False, True])
    assert asked[True, False] is None  # nothing scored and the snap is run again
