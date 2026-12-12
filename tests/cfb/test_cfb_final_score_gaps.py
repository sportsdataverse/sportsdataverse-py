"""2025 games whose play-by-play ended on a score that is not the final (NM-0405).

Every case runs the real pipeline, offline, on a capture in ``fixtures/final_score/`` (the
``trimmed`` form, from ``cfbfastR-cfb-raw/cfb/json/raw/<id>.json`` at ``b598a0f3c0``):

* Cause A, a score ESPN books again on the next kickoff and carries to the end of the game:
  401752730, 401752794, 401752863, 401756906, 401757224, 401760396, 401762838.
* Cause B, a running score wrong from the first quarter on: 401757301 (FIU 34, Liberty 27, OT;
  the feed ends 54-44).
* Cause C, plays filed after the "End of 4th quarter" row: 401762508 (a real Memphis end-of-half
  drive), 401761635 and 401757303 (re-issued copies of plays already in place).
* Edges: 401752775 (a real play filed after the final, kept) and 400934543 (2017, at
  ``e789a8db4c``: a feed off the final that the cause-A repair cannot bring to it, so the repair
  must not apply).
"""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it. 401757301 warns
# PlayOrderWarning; test_cfb_whole_game_oracle.py::test_period_monotonic_or_the_step_back_warns asserts it.
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures" / "final_score"

#: game_id -> (home final, away final), the header's
CAUSE_A = {
    401752730: (31, 9),
    401752794: (34, 31),
    401752863: (13, 38),
    401756906: (34, 20),
    401757224: (21, 38),
    401760396: (30, 25),
    401762838: (42, 28),
}


def _summary(game_id: int) -> dict:
    with gzip.open(FIX / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _run(game_id: int, summary: dict) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    return _run(game_id, _summary(game_id))


def _final(game_id: int) -> tuple[int, int]:
    comp = _summary(game_id)["header"]["competitions"][0]["competitors"]
    side = {c["homeAway"]: int(c["score"]) for c in comp}
    return side["home"], side["away"]


def _end(plays: pl.DataFrame) -> tuple[int, int]:
    return plays["end.homeScore"][-1], plays["end.awayScore"][-1]


@pytest.mark.parametrize("game_id", sorted(CAUSE_A))
def test_a_score_booked_again_on_the_kickoff_is_not_kept(game_id):
    # 401752730: "Randy Bond 27 Yd Field Goal" makes it 31-9, the kickoff after it says 34-9 and
    # every later row repeats it. Nothing later takes it back, so only the header can.
    plays = _plays(game_id)
    assert _final(game_id) == CAUSE_A[game_id]
    assert _end(plays) == CAUSE_A[game_id]
    assert plays["end.homeScore"].max() == CAUSE_A[game_id][0]
    assert plays["end.awayScore"].max() == CAUSE_A[game_id][1]


def test_a_seeded_repair_that_misses_the_final_is_not_kept():
    # 400934543 (2017, Kansas State 42, Texas Tech 35, OT): the OT touchdown has no play row and
    # the feed walks Kansas State 35 -> 42 -> 49 on non-scoring rows. Taking the rises back from
    # the final would end it 35-35 and lose the real overtime points, so the plain repair stands.
    plays = _plays(400934543)
    assert _final(400934543) == (35, 42)
    assert _end(plays)[1] >= 42


def test_a_running_score_wrong_from_the_first_quarter_is_rebuilt_from_the_scoring_plays():
    # The feed goes 7-7 -> 27-7 on a Q1 rush and ends 54-44; the header's 34-27 and its
    # linescores (FIU 7-10-7-3-7, Liberty 7-14-0-6-0) are right.
    plays = _plays(401757301)
    assert _end(plays) == (34, 27)
    scores = plays.filter(pl.col("scoringPlay") == True).select("end.homeScore", "end.awayScore")  # noqa: E712
    assert scores.rows() == [
        (0, 7), (7, 7), (7, 14), (14, 14), (14, 21), (17, 21), (24, 21), (27, 21), (27, 24), (27, 27), (34, 27),
    ]  # fmt: skip


def test_a_scoring_summary_that_does_not_add_up_leaves_the_feed_alone():
    # Without Liberty's last field goal the summary sums to 34-24, not the final: the feed stands.
    summary = _summary(401757301)
    summary["scoringPlays"] = [sp for sp in summary["scoringPlays"] if "48 Yd Field Goal" not in sp["text"]]
    assert _end(_run(401757301, summary)) == (54, 44)


def test_a_late_filed_drive_moves_back_into_the_second_quarter():
    # Memphis's end-of-half drive -- three incompletions (all seq 92) and a 44-yard field goal --
    # was filed after "End of 4th quarter", so the game ended 10-17.
    plays = _plays(401762508)
    assert _end(plays) == (31, 27)
    fg = plays.with_row_index("r").filter(pl.col("text").str.starts_with("Gianni Spetic 44 Yd Field Goal"))
    assert fg["period"].to_list() == [2]
    before = plays.slice(fg["r"][0] - 3, 3)
    assert before["sequenceNumber"].cast(pl.Int64).to_list() == [92, 92, 92]
    assert before["start.down"].to_list() == [1, 2, 3]
    assert (fg["end.homeScore"][0], fg["end.awayScore"][0]) == (10, 17)


@pytest.mark.parametrize(
    ("game_id", "copies", "moved"),
    [
        # Q2-opening plays filed at 0:00, 10-7: one is an exact copy (sequence and text) of an
        # in-place play; the other shares only a sequence and moves back
        (401761635, ["401761635923"], ["401761635917"]),
        # six Q4 plays at 42-23: three exact copies, three that move back into the drive
        (401757303, [f"401757303{s}" for s in (845, 848, 851)], [f"401757303{s}" for s in (834, 839, 855)]),
    ],
)
def test_plays_espn_reissued_after_the_final_whistle_are_dropped(game_id, copies, moved):
    plays = _plays(game_id)
    assert _end(plays) == _final(game_id)
    feed_ids = {p["id"] for d in _summary(game_id)["drives"]["previous"] for p in d["plays"]}
    assert set(copies) | set(moved) <= feed_ids
    ids = plays["id"].cast(pl.Utf8)
    assert not ids.is_in(copies).any()
    assert ids.is_in(moved).sum() == len(moved)
    # nothing from regulation sits after the fourth quarter's last play any more
    q4_last = plays.with_row_index("r").filter(pl.col("period") == 4)["r"].max()
    assert (plays.slice(q4_last)["period"] >= 4).all()


def test_a_late_play_that_only_shares_a_sequence_is_kept():
    # 401752775 (2025): ESPN filed a Q1 completion (seq 18, 8:44) after the final with a fresh id;
    # no in-place play has its text, so it is a real play and goes back between seq 17 and 19.
    plays = _plays(401752775)
    ids = plays["id"].cast(pl.Utf8).to_list()
    k = ids.index("401752775688")
    assert plays["sequenceNumber"].cast(pl.Int64)[k - 1 : k + 2].to_list() == [17, 18, 19]
    assert _end(plays) == _final(401752775)
