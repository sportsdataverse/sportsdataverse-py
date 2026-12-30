"""2025 games whose play-by-play ended on a score that is not the final (NM-0405).

Every case runs the real pipeline, offline, on a capture in ``fixtures/final_score/`` (the
``trimmed`` form, from ``cfbfastR-cfb-raw/cfb/json/raw/<id>.json`` at ``b598a0f3c0``):

* Cause A, a score ESPN books again on the next kickoff and carries to the end of the game:
  401752730, 401752794, 401752863, 401756906, 401757224, 401760396, 401762838.
* Cause B, a running score wrong from the first quarter on: 401757301 (FIU 34, Liberty 27, OT;
  the feed ends 54-44).
* Cause C, plays filed after the "End of 4th quarter" row: 401762508 (a real Memphis end-of-half
  drive), 401761635 and 401757303 (re-issued copies of plays already in place).
* Edges: 401756966 (a lone stale post-final copy the clock test already moves, left to it) and 400934543 (2017, at ``e789a8db4c``: a feed off the final that the cause-A repair
  cannot bring to it, so the repair must not apply).
* Early points: 273210166 (2007), whose feed shows a touchdown's score on the 23 plays before it.
"""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb._scores import _hold_back_early_points, _repair_scores, _scores_from_scoring_plays, _try_points
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _reorder_late_inserts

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
    # the repair alone, with no scoring summary to rebuild from, lands on the final too
    alone = _run(game_id, {**_summary(game_id), "scoringPlays": []})
    assert _end(alone) == CAUSE_A[game_id]


def test_a_seeded_repair_that_misses_the_final_is_not_kept():
    # 400934543 (2017, Kansas State 42, Texas Tech 35, OT): the OT touchdown has no play row and
    # the feed walks Kansas State 35 -> 42 -> 49 on non-scoring rows. Taking the rises back from
    # the final would end it 35-35 and lose the real overtime points, so the plain repair stands.
    plays = _plays(400934543)
    assert _final(400934543) == (35, 42)
    # still off the final (35-49): a known leftover the scoring summary cannot settle either
    assert _end(plays) == (35, 49)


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
        (401761635, ["401761635923"], ["401761635917", "401761635920"]),
        # six Q4 plays at 42-23: three exact copies, three that move back into the drive
        (401757303, [f"401757303{s}" for s in (845, 848, 851)], [f"401757303{s}" for s in (834, 839, 855)]),
    ],
)
def test_plays_espn_reissued_after_the_final_whistle_are_dropped(game_id, copies, moved):
    plays = _plays(game_id)
    assert _end(plays) == _final(game_id)
    feed_ids = {p["id"] for d in _summary(game_id)["drives"]["previous"] for p in d["plays"]}
    assert set(copies) | set(moved) <= feed_ids
    ids = plays["id"].cast(pl.Utf8).to_list()
    assert not set(copies) & set(ids)
    seq = plays["sequenceNumber"].cast(pl.Int64).to_list()
    q4_last = max(i for i, p in enumerate(plays["period"].to_list()) if p == 4)
    for m in moved:
        k = ids.index(m)
        # back in its slot: after a lower sequence, before the regulation's last play
        assert seq[k - 1] < seq[k] <= seq[k + 1]
        assert k < q4_last
    # nothing from regulation sits after the fourth quarter's last play any more
    q4_last = plays.with_row_index("r").filter(pl.col("period") == 4)["r"].max()
    assert (plays.slice(q4_last)["period"] >= 4).all()


def test_a_stale_filing_the_clock_test_moves_is_left_to_it():
    # 401756966 (2025, 13-20): ESPN filed two Q3 plays again after "End of 4th quarter" at stale
    # scores, one an exact copy of an in-place play (the 0:17 rush). The clock test already moves
    # both, so the game never ends on them and the stale-block rule stays off: the copy is kept,
    # as before (a Q4 row it files at the marker's own score stays after it, also as before).
    plays = _plays(401756966)
    assert _end(plays) == _final(401756966)
    assert plays["id"].cast(pl.Utf8).is_in(["401756966851"]).sum() == 1


@pytest.mark.parametrize(
    ("value", "text", "points"),
    [
        (1, "X 5 Yd Run (Y Kick)", 1),
        (None, "X 5 Yd Run (Y Kick)", 1),
        (None, "X 5 Yd Run (Y Kick Failed)", 0),
        (None, "X 5 Yd Run (Y PAT blocked)", 0),
        (None, "X 5 Yd Run (Y Pass to Z for Two-Point Conversion)", 2),
        (None, "X 5 Yd Run (Y Run for Two-Point Conversion Failed)", 0),
        (None, "X 5 Yd Run (Twohig Kick)", 1),
        (None, "X 5 Yd Run (Missy Kick)", 1),
        (None, "X 5 Yd Run", 0),
    ],
)
def test_try_points_reads_the_value_then_the_scoring_note(value, text, points):
    assert _try_points(value, text) == points


def _sp(pid, team, kind, text=""):
    return {"id": str(pid), "team": {"id": str(team)}, "scoringType": {"abbreviation": kind}, "text": text}


def test_a_scoring_summary_rebuild_counts_each_kind_and_refuses_what_it_cannot_place():
    ids, pat = [1, 2, 3, 4], [None, 1, None, None]
    plays = [_sp(2, 10, "TD"), _sp(3, 20, "FG"), _sp(4, 10, "SF")]
    assert _scores_from_scoring_plays(ids, pat, plays, 10, 20, (9, 3)) == ([0, 7, 7, 9], [0, 0, 3, 3])
    # the defensive two lands on its own row (id 4), not on the away field goal before it
    d2p = [*plays[:2], _sp(4, 20, "D2P")]
    assert _scores_from_scoring_plays(ids, pat, d2p, 10, 20, (7, 5)) == ([0, 7, 7, 7], [0, 0, 3, 5])
    assert _scores_from_scoring_plays(ids, pat, plays, 10, 20, (10, 3)) is None  # does not add up
    assert _scores_from_scoring_plays(ids, pat, [_sp(9, 10, "FG")], 10, 20, (3, 0)) is None  # no such play
    assert _scores_from_scoring_plays(ids, pat, [_sp(2, 99, "FG")], 10, 20, (3, 0)) is None  # no such team
    assert _scores_from_scoring_plays(ids, pat, [_sp(2, 10, "XX")], 10, 20, (3, 0)) is None  # unknown kind
    assert _scores_from_scoring_plays(ids, pat, [], 10, 20, (0, 0)) is None  # nothing to rebuild from


def test_the_stale_block_rule_spares_the_marker_score_and_scoring_plays():
    # In id order: three Q4 plays, the "End of 4th Quarter" marker at the 7-0 final, then a
    # scoring row at 14-0, a row at the marker's own 7-0, and a stale 0-0 row the game would end
    # on. Only the stale row is late; the other two stay after the marker.
    rows = [
        # id, seq, clock secs, type, text, home, away, scoring
        ("r1", 1, 100, "Rush", "a", 0, 0, False),
        ("r2", 2, 90, "Rush", "b", 0, 0, False),
        ("r3", 3, 80, "Passing Touchdown", "c", 7, 0, True),
        ("r4", 4, 0, "End Period", "End of 4th Quarter", 7, 0, False),
        ("z", 3, 0, "Passing Touchdown", "z", 14, 0, True),
        ("y", 3, 0, "Rush", "y", 7, 0, False),
        ("x", 2, 0, "Rush", "x", 0, 0, False),
    ]
    df = pl.DataFrame(
        rows,
        schema=[
            "id",
            "sequenceNumber",
            "start.adj_TimeSecsRem",
            "type.text",
            "text",
            "homeScore",
            "awayScore",
            "scoringPlay",
        ],
        orient="row",
    ).with_columns(
        season=pl.lit(2025),
        **{"drive.id": pl.lit("d1"), "period.number": pl.lit(4)},
        homeFinalScore=pl.lit(7),
        awayFinalScore=pl.lit(0),
    )
    assert _reorder_late_inserts(df)["id"].to_list() == ["r1", "x", "r2", "r3", "r4", "z", "y"]


def test_the_plays_before_a_touchdown_do_not_show_its_points():
    """273210166: 23 plays (three drives) before New Mexico State's touchdown show 7-10; the score was 7-3."""
    plays = _plays(273210166)
    ids = [str(i)[-3:] for i in plays["id"]]
    touchdown, start = ids.index("081"), ids.index("055")
    assert touchdown - start == 23
    boards = list(zip(plays["awayScore"], plays["homeScore"], strict=True))
    assert set(boards[start:touchdown]) == {(7, 3)}
    assert boards[touchdown] == (7, 10)


def _held(
    *rows: tuple,
    season: int = 2007,
    period: list | None = None,
    drive: list | None = None,
) -> list[tuple]:
    """The (home, away) boards after the rule, for rows of (home, away, text[, scoringPlay])."""
    df = pl.DataFrame(
        {
            "season": [season] * len(rows),
            "type.text": [None] * len(rows),
            "text": [r[2] for r in rows],
            "scoringPlay": [r[3] if len(r) > 3 else False for r in rows],
            "period.number": period or [1] * len(rows),
            "drive.id": [str(d) for d in drive or [1] * len(rows)],
        },
        schema_overrides={"type.text": pl.Utf8, "scoringPlay": pl.Boolean, "period.number": pl.Int64},
    )
    return list(
        zip(
            *_hold_back_early_points(df, [r[0] for r in rows], [r[1] for r in rows]),
            strict=True,
        )
    )


RUN = "Smith run for 3 yards"
TD = "Smith run for 3 yards for a TOUCHDOWN"
TRY = "Lee extra point GOOD"
KICKOFF = "Lee kickoff for 65 yards for a touchback"


def test_only_an_early_later_score_is_held_back():
    assert _held((0, 0, RUN), (7, 0, RUN), (7, 0, TD, True), (7, 0, RUN)) == [
        (0, 0),
        (0, 0),
        (7, 0),
        (7, 0),
    ]
    # no scoring play stands at 3-0: ESPN dropped the field goal, and its points stay
    assert _held((3, 0, RUN), (10, 0, TD, True))[0] == (3, 0)
    # from 2014, in overtime, and with no period or no score, the feed stands
    early = (7, 0, RUN), (7, 0, TD, True)
    assert _held(*early, season=2013)[0] == (0, 0)
    assert _held(*early, season=2014)[0] == (7, 0)
    assert _held(*early, period=[5, 5])[0] == _held(*early, period=[None, 1])[0] == (7, 0)
    assert _held((None, 0, RUN), *early) == [(None, 0), (0, 0), (7, 0)]


@pytest.mark.parametrize(
    ("text", "flagged", "points"),
    [
        (TD, False, (6, 7, 8)),
        (TD + ", Mississippi St penalty declined", False, (6, 7, 8)),
        (TD + " (Lee Kick failed)", False, (6, 7, 8)),
        ("Smith 3 yd run TD", False, (6, 7, 8)),
        ("Lee 40 yard field goal GOOD, Mississippi St penalty declined", False, (3,)),
        ("Smith tackled in the end zone for a SAFETY", False, (2,)),
        ("Smith run for 3 yards", True, (2, 3, 6, 7, 8)),
    ],
)
def test_a_score_counts_only_when_it_adds_what_its_kind_can(text, flagged, points):
    for gain in range(1, 9):
        for board in ((gain, 0), (0, gain)):
            held = _held((*board, RUN), (*board, text, flagged))
            assert held == [(0, 0) if gain in points else board, board]


@pytest.mark.parametrize(
    "text",
    [
        "Lee 40 yard field goal MISSED",
        "Lee 40 yard field goal NO GOOD",
        "Lee 40 yd FG BLOCKED",
        "Blocked Field Goal, recovered by State",
        "Lee 40 yard field goal failed",
        "Smith 40 yard field goal, penalty holding, no play",
        "Smith run for a TOUCHDOWN, nullified by penalty",
        "Smith run for a TOUCHDOWN, overturned on review",
        "3rd down conversion",
    ],
)
def test_a_play_that_scored_nothing_does_not_carry_the_next_score(text):
    assert _held((7, 0, RUN), (7, 0, text), (7, 0, TD, True))[:2] == [(0, 0)] * 2


@pytest.mark.parametrize(
    "rows",
    [
        # the board stays at 0-0 on the touchdown and moves on the kickoff, twice
        [
            (0, 0, TD, True),
            (7, 0, KICKOFF),
            (7, 0, RUN),
            (7, 0, TD, True),
            (7, 7, KICKOFF),
        ],
        # the next touchdown moves nothing
        [(6, 0, TD, True), (7, 0, KICKOFF), (7, 0, RUN), (7, 0, TD, True)],
        # the touchdown is missing, and a run has no flag
        [(7, 0, KICKOFF), (7, 0, RUN), (7, 0, RUN, None)],
        # the touchdown is missing, and a field goal that did not count sits at its score
        [(7, 0, KICKOFF), (7, 0, RUN), (7, 0, "Lee 41 yd FG GOOD", True)],
        # both teams' scores move at once
        [(7, 7, RUN), (7, 7, TD, True)],
    ],
)
def test_points_that_come_late_are_not_taken_back(rows):
    assert _held(*rows) == [r[:2] for r in rows]


def test_a_try_with_no_row_of_its_own_is_kept():
    """As in 272510201, where Oklahoma's early points go back to 14, not to the 13 on its touchdown."""
    rows = [(6, 0, TD, True), (7, 0, KICKOFF), (14, 0, RUN), (14, 0, TD, True)]
    assert _held(*rows) == [(6, 0), (7, 0), (7, 0), (14, 0)]
    # a field goal is then counted from 7, not from 6
    rows = [(6, 0, TD, True), (7, 0, KICKOFF), (10, 0, RUN), (10, 0, "Lee 41 yard field goal GOOD", True)]
    assert _held(*rows)[2] == (7, 0)
    # a try with a row of its own does not show before it
    assert _held((6, 0, TD, True), (7, 0, "Timeout STATE"), (7, 0, TRY, True))[1] == (
        6,
        0,
    )


def test_a_touchdown_filed_after_the_next_drive_keeps_its_points():
    rows = [(7, 0, KICKOFF), (7, 0, RUN), (7, 0, TD, True)]
    assert _held(*rows, drive=[2, 2, 1]) == [(7, 0)] * 3


@pytest.mark.parametrize("text", [KICKOFF, "Lee extra point MISSED", "Smith two-point pass attempt failed"])
def test_a_kickoff_or_try_filed_just_before_its_own_score_keeps_the_points(text):
    """282642348 files the kickoff after a touchdown before it, in the touchdown's drive."""
    assert _held((7, 0, text), (7, 0, TD, True))[0] == (7, 0)
    assert _held((7, 0, text), (7, 0, TD, True), drive=[1, 2])[0] == (0, 0)


def test_missing_values_leave_the_feed_alone():
    early = [(7, 0, RUN), (7, 0, TD, True)]
    assert _held(*early, season=None)[0] == (7, 0)
    assert _held(*early, drive=[None, 1])[0] == (7, 0)
    assert _held((7, 0, RUN), (None, 0, TD, True), (7, 0, TD, True))[0] == (7, 0)
    assert _held((7, 0, RUN), (7, 0, None, None), (7, 0, TD, True))[1] == (0, 0)


def test_only_a_touchdown_has_a_try():
    # 3-0, then a stray 5-0: the next touchdown's early points go back to the field goal
    rows = [(3, 0, "Lee 40 yard field goal GOOD", True), (5, 0, RUN), (10, 0, RUN), (10, 0, TD, True)]
    assert _held(*rows)[2] == (3, 0)


def test_the_rule_stops_where_the_scores_stop_adding_up():
    # 14 points in one play: the feed stands from there on, and what came before is still held
    rows = [(7, 0, TD, True), (21, 0, RUN), (21, 0, TD, True), (20, 0, RUN), (14, 0, TD, True), (20, 0, TD, True)]
    assert _held((7, 0, RUN), *rows) == [(0, 0), *(r[:2] for r in rows)]


@pytest.mark.parametrize("after_try", [6, 7, 8])
def test_a_try_adds_nothing_one_or_two(after_try):
    for text in (
        TRY,
        "Smith two-point rush good",
        "Smith 2pt pass good",
        "Two-Point Conversion good",
        "conversion attempt",
    ):
        rows = [(6, 0, TD, True), (after_try, 0, text), (after_try + 6, 0, RUN), (after_try + 6, 0, TD, True)]
        assert _held(*rows)[1:3] == [(after_try, 0)] * 2


def test_last_scoring_play_and_both_mask_length_errors():
    game = 401752730
    plays = [p for drive in _summary(game)["drives"]["previous"] for p in drive["plays"]]
    scores = [p["homeScore"] for p in plays]
    flags = [p["scoringPlay"] for p in plays]
    last = max(i for i, flag in enumerate(flags) if flag)
    final = _final(game)[0]
    assert scores[last] == final == 31
    assert scores[-1] == 34
    assert _repair_scores(scores, flags, final) == scores[:last] + [final] * (len(scores) - last)
    assert _repair_scores(scores[: last + 1], flags[: last + 1], final) == scores[: last + 1]
    for values, mask in ((scores, flags[:-1]), (scores[:-1], flags)):
        with pytest.raises(ValueError, match="one scoring flag"):
            _repair_scores(values, mask, final)
