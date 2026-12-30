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


def _summary(game: int) -> dict:
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


@functools.cache
def _process(game: int):
    summary = _summary(game)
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
    pytest.param(401415620, 401415620104966101, 401415620104966104, -1, id="loss-of-1-without-its-sign-on-fourth"),
    pytest.param(401520307, 401520307101859001, 401520307101859003, -1, id="loss-of-3-without-its-sign-on-fourth"),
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
        (401520307, 401520307101859001, True, False),
        (332430158, 332430158262, False, True),  # the yard was gained, then Wyoming recovered
        (401864505, 401864505437, False, True),
    ],
)
def test_the_ball_is_lost_once(game, play, on_downs, fumble_lost):
    row = _row(game, play)
    assert (row["downs_turnover"], row["fumble_lost"]) == (on_downs, fumble_lost)
    assert row["is_turnover"] is fumble_lost
    assert row["success_yards"] in (0, None) or not fumble_lost


@pytest.mark.parametrize("game", [323010012, 332430158, 401858303])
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


def test_a_short_automatic_first_down_counts_and_a_short_offside_does_not():
    """2nd & 8, "USC penalty 4 yard Personal Foul ... accepted": the next snap is 1st down."""
    accepted = _process(323010012)[0].filter(
        pl.col("text").str.contains(r"penalty \d+ yard .*accepted")
        & (pl.col("yds_penalty").abs() < pl.col("start.distance"))
        & (pl.col("penalized_team") == pl.col("def_pos_team"))
    )
    offside = accepted.filter(pl.col("text").str.contains("Offside"))
    assert offside.height == 3 and not offside["first_down_penalty"].any()
    automatic = accepted.filter(pl.col("text").str.contains("Personal Foul|Face Mask"))
    assert automatic.select("start.down", "start.distance").rows() == [(2, 8), (2, 15)]
    assert automatic["first_down_penalty"].all()


def test_a_first_down_a_review_took_back_does_not_count():
    plays = _process(401858303)[0].filter(pl.col("text").str.contains(r"(?i)original play:.*1st down"))
    ruling = pl.col("text").str.replace(r"(?is)\(original play:.*$", "").str.contains(r"(?i)1st down")
    taken_back = plays.filter(~ruling)
    assert taken_back.height == 2
    assert taken_back["first_down_yards"].to_list() == [False, False]


def test_a_lost_fumble_keeps_its_win_probability_while_the_game_is_live():
    """On a live game's last play ``wp_after`` is read from the end state itself, not from the next snap."""
    game, play = 302610127, 302610127252  # tied in the 4th quarter, Notre Dame fumbles on 4th & 1
    summary = _summary(game)
    drives = summary["drives"]["previous"]
    last = next(i for i, d in enumerate(drives) if any(int(p["id"]) == play for p in d["plays"]))
    drives[last]["plays"] = drives[last]["plays"][: [int(p["id"]) for p in drives[last]["plays"]].index(play) + 1]
    summary["drives"] = {"previous": drives[: last + 1]}
    summary["header"]["competitions"][0]["status"]["type"].update(
        id="2", name="STATUS_IN_PROGRESS", state="in", completed=False
    )
    proc = CFBPlayProcess(gameId=game, join_participants=False, odds_override=ODDS)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    live = proc.plays_frame.row(by_predicate=pl.col("id").cast(pl.Int64) == play, named=True)
    finished = _row(game, play)
    for row in (live, finished):
        assert row["type.text"] == "Rush" and row["fumble_lost"] is True
        # both signed for the team that has the ball now, so its expected points come off the old offense's margin
        assert row["end.ExpScoreDiff"] == pytest.approx(row["pos_score_diff_end"] - row["EP_end"], abs=EXACT)
    # the next snap's own value; the clock between the two is what is left (0.003 on 2026-12-30)
    assert live["wp_after"] == pytest.approx(finished["wp_after"], abs=0.01)
    assert live["wpa"] < -0.1
