"""Points and win probability on the rows around a score, on four real games."""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.football._late_points import _settle_late_try_points
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

pytestmark = pytest.mark.filterwarnings(
    r"ignore:(?s).*no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)

FIX = Path(__file__).parent / "fixtures" / "score_rows"
STOPPAGES = {"Timeout", "Official Timeout", "Two-minute warning", "Two-Minute Warning", "End Period", "End of Half"}
BOARD = ("start.homeScore", "start.awayScore", "end.homeScore", "end.awayScore")


@pytest.fixture(scope="module")
def plays():
    done = {}

    def processed(name: str) -> list[dict]:
        if name not in done:
            league, game_id = name.split("_")
            summary = json.loads(gzip.decompress((FIX / f"{name}.json.gz").read_bytes()))
            if league == "nfl":
                game = NFLPlayProcess(gameId=int(game_id), join_participants=False)
                game.espn_nfl_pbp(summary=summary)
            else:
                game = CFBPlayProcess(gameId=int(game_id), join_participants=False)
                game.espn_cfb_pbp(summary=summary)
            game.run_processing_pipeline()
            done[name] = game.plays_frame.sort("game_play_number").to_dicts()
        return done[name]

    return processed


def _board(row: dict) -> tuple:
    return tuple(row[c] for c in BOARD)


def test_the_kick_goes_to_the_return_touchdown(plays):
    rows = plays("nfl_251205021")
    scored = [i for i, r in enumerate(rows) if r["type.text"] == "Interception Return Touchdown"]
    assert [_board(rows[i]) for i in scored] == [(0, 7, 0, 14), (0, 14, 0, 21), (0, 21, 0, 28)]
    # the plays after them start on that board and gain nothing
    assert all(_board(rows[i + 1])[:2] == _board(rows[i])[2:] == _board(rows[i + 1])[2:] for i in scored)


def test_a_college_kick_goes_to_the_touchdown(plays):
    rows = plays("cfb_252882005")
    late = [
        (a["type.text"], b["type.text"])
        for a, b in zip(rows, rows[1:], strict=False)
        if "Touchdown" in a["type.text"]
        and "Extra" not in b["type.text"]
        and b["end.homeScore"] + b["end.awayScore"] - b["start.homeScore"] - b["start.awayScore"] == 1
    ]
    assert late == []


@pytest.mark.parametrize(
    ("kinds", "texts", "home"),
    [
        # told: the kick missed
        (["Rushing Touchdown", "Kickoff"], ["J.Smith 2 Yd Run (Kick failed)", "kicks 60 yards"], [6, 7]),
        # followed by its own try row
        (["Rushing Touchdown", "Extra Point Good"], ["TOUCHDOWN.", "ExtraPoint"], [6, 7]),
        # the feed takes the point back
        (["Rushing Touchdown", "Kickoff", "Rush"], ["TOUCHDOWN.", "", ""], [6, 7, 6]),
        # an unnamed scoring row is the two-point try itself (2509180263362)
        (["Rushing Touchdown", "Unknown"], ["", ""], [6, 8]),
        # a play in between
        (["Rushing Touchdown", "Kickoff", "Rush"], ["TOUCHDOWN.", "", ""], [6, 6, 7]),
        # points that are a score of their own
        (["Rushing Touchdown", "Kickoff Return Touchdown"], ["TOUCHDOWN.", "TOUCHDOWN."], [6, 8]),
    ],
)
def test_points_that_are_not_an_untold_try_stay(kinds, texts, home):
    scores = list(home)
    _settle_late_try_points(scores, [0] * len(home), kinds, texts, [k == "Unknown" for k in kinds], [1] * len(home))
    assert scores == home


def test_a_timeout_between_the_touchdown_and_the_kickoff_is_skipped():
    away = [0, 6, 6, 7, 7]
    kinds = ["Rush", "Passing Touchdown", "Timeout", "Kickoff", "Rush"]
    _settle_late_try_points([3] * 5, away, kinds, ["", "TOUCHDOWN.", "", "", ""], [False] * 5, [2] * 5)
    assert away == [0, 7, 7, 7, 7]


def test_a_stoppage_sits_on_the_next_plays_win_probability(plays):
    rows = plays("nfl_401772795")
    kinds = [r["type.text"] for r in rows]
    i = next(i for i, k in enumerate(kinds) if k == "Official Timeout" and "Touchdown" in kinds[i - 1])
    assert kinds[i + 1] == "Kickoff"
    for view in ("home_wp_before", "home_wp_before_naive"):
        assert rows[i][view] == pytest.approx(rows[i + 1][view], abs=1e-6)
    jumps = [
        abs(a["home_wp_after"] - b["home_wp_before"])
        for a, b in zip(rows, rows[1:], strict=False)
        if a["type.text"] in STOPPAGES or b["type.text"] in STOPPAGES
    ]
    assert len(jumps) > 20 and max(jumps) < 1e-6
    assert all(r["wpa"] == 0 for r in rows if r["type.text"] in STOPPAGES)


def test_a_kick_nobody_returned_is_no_touchdown(plays):
    (row,) = [r for r in plays("nfl_401671885") if "didn't try to advance" in (r["text"] or "")]
    assert row["orig_play_type"] == "Kickoff Return Touchdown"
    assert not (row["touchdown"] or row["td_play"] or row["offense_score_play"] or row["defense_score_play"])
    touchdowns = [r for r in plays("nfl_401671885") if r["touchdown"]]
    assert len(touchdowns) == sum(r["scoringPlay"] and "Touchdown" in r["type.text"] for r in touchdowns) == 10
