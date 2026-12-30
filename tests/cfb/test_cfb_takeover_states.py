"""Where a change of possession ends, and which plays earn a first down, on real captures.

The judge is never the processor's own old output. For a play's end it is the feed's next snap, read from the
capture: the new offense's team, down, distance and spot, and the EP the shipped model gives that state. For
first downs it is ESPN's team box. See ``fixtures/takeovers/README.md``.
"""

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tests.cfb._next_snap_ep import EXACT, ep_at_clock

FIX = Path(__file__).parent / "fixtures" / "takeovers"
ODDS = {"gameSpread": 3.0, "homeFavorite": True, "overUnder": 50.5, "gameSpreadAvailable": True}


@functools.cache
def _process(game: int):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=summary)
    box = proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)["advBoxScore"]
    raw = {int(p["id"]): p for d in summary["drives"]["previous"] for p in d["plays"]}
    espn = {
        int(t["team"]["id"]): next(int(s["displayValue"]) for s in t["statistics"] if s["name"] == "firstDowns")
        for t in summary["boxscore"]["teams"]
    }
    return proc.plays_frame.with_columns(pl.col("id").cast(pl.Int64)), raw, espn, box


def _row(game: int, play: int) -> dict:
    return _process(game)[0].row(by_predicate=pl.col("id") == play, named=True)


#: (game, play, the feed's next snap, 1 when the offense keeps the ball and -1 when it changes hands)
ENDS = [
    pytest.param(401864505, 401864505437, 401864505446, -1, id="lost-fumble-filed-as-fourth-down"),
    pytest.param(401856875, 401856875311, 401856875322, -1, id="punt-with-a-declined-and-an-enforced-foul"),
    pytest.param(401757314, 401757314393, 401757314400, -1, id="fumbled-out-of-bounds-on-downs"),
    pytest.param(401415620, 401415620104966101, 401415620104966104, -1, id="rounded-gain-short-on-fourth"),
    pytest.param(332430158, 332430158262, 332430158264, -1, id="lost-fumble-typed-rush"),
    pytest.param(401864505, 401864505203, 401864505209, 1, id="kickoff-filed-in-the-other-half"),
]


@pytest.mark.parametrize(("game", "play", "snap", "sign"), ENDS)
def test_the_play_ends_where_the_next_team_snaps(game, play, snap, sign):
    plays, raw, _, _ = _process(game)
    row, start = _row(game, play), raw[snap]["start"]
    assert start["down"] == 1
    assert (row["end.pos_team.id"], row["end.down"]) == (int(start["team"]["id"]), 1)
    assert (row["end.distance"], row["end.yardsToEndzone"]) == (start["distance"], start["yardsToEndzone"])
    at_end = ep_at_clock(plays, snap, row["end.TimeSecsRem"])
    assert row["EP_end"] == pytest.approx(sign * at_end, abs=EXACT)
    assert row["EPA"] == pytest.approx(row["EP_end"] - row["EP_start"], abs=EXACT)


@pytest.mark.parametrize(
    ("game", "play", "on_downs", "fumble_lost"),
    [
        (401757314, 401757314393, True, False),  # out of bounds is no recovery
        (401415620, 401415620104966101, True, False),
        (332430158, 332430158262, False, True),  # the yard was gained, then Wyoming recovered
        (401864505, 401864505437, False, True),
    ],
)
def test_the_ball_is_lost_once(game, play, on_downs, fumble_lost):
    row = _row(game, play)
    assert (row["downs_turnover"], row["fumble_lost"]) == (on_downs, fumble_lost)
    assert row["is_turnover"] is fumble_lost


@pytest.mark.parametrize("game", [332430158, 401858303])
def test_first_downs_equal_espns_box(game):
    _, _, espn, box = _process(game)
    assert {int(t["pos_team"]): t["first_downs"] for t in box["team"]} == espn


def test_an_accepted_foul_past_the_line_is_a_first_down_by_penalty():
    """The fouls whose text names no first down: offside on 3rd & 1, holding on 2nd & 9, roughing and interference."""
    fouls = _process(332430158)[0].filter(
        pl.col("text").str.contains(r"(?i)penalty \d+ yard.*accepted") & ~pl.col("text").str.contains(r"(?i)1st down")
    )
    earned = fouls.filter(pl.col("first_down_penalty"))["id"].to_list()
    assert sorted(earned) == [332430158008, 332430158083, 332430158157, 332430158230]
    # each one is followed by the offense's own 1st down in the feed
    plays, raw, _, _ = _process(332430158)
    order = plays.sort("game_play_number")["id"].to_list()
    for play in earned:
        after = raw[order[order.index(play) + 1]]["start"]
        assert after["down"] == 1
        assert int(after["team"]["id"]) == _row(332430158, play)["start.pos_team.id"]


def test_a_first_down_a_review_took_back_does_not_count():
    plays = _process(401858303)[0].filter(pl.col("text").str.contains(r"(?i)original play:.*1st down"))
    ruling = pl.col("text").str.replace(r"(?is)\(original play:.*$", "").str.contains(r"(?i)1st down")
    taken_back = plays.filter(~ruling)
    assert taken_back.height == 2
    assert taken_back["first_down_yards"].to_list() == [False, False]
