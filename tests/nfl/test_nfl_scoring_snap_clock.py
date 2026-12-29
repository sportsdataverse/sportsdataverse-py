"""A scoring play starts at its snap, not at the clock ESPN stamps when it ends (2014 on).

Fixtures: trimmed nfl-raw summaries already in ``fixtures/`` (README). Oracle: nflverse ``time`` on
the same play id (``play_by_play_{2014,2018,2019,2024}.parquet``, read 2026-12-27).
"""

from __future__ import annotations

import functools
import gzip
import json

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down
from sportsdataverse.football.sources.dispatch import AdaptedGame, _run_processor
from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _scoring_snap_clock
from tests.nfl._whole_game import FIX

TEXT_2014 = ("summary_400554340_trimmed.json.gz", 400554340)
TEXT_2019 = ("era_play_order/summary_401127996_trimmed.json.gz", 401127996)
FEED_2024 = ("espn_nflverse_view/summary_401671696_trimmed.json.gz", 401671696)

# play id -> (qtr, nflverse time) for every scoring play of the 2024 game, whose ESPN text has no clock
SNAPS_2024 = {
    358: (1, "11:03"),
    663: (1, "03:57"),
    945: (2, "14:10"),
    1407: (2, "07:00"),
    1899: (2, "00:08"),
    2278: (3, "07:47"),
    2638: (3, "03:33"),
    2789: (3, "01:43"),
    3191: (4, "09:46"),
    3526: (4, "04:24"),
    3866: (4, "00:30"),
}


def _summary(path: str) -> dict:
    with gzip.open(FIX / path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


@functools.cache
def _plays(path: str, game_id: int, snaps: tuple = ()) -> pl.DataFrame:
    return _process(_summary(path), game_id, dict(snaps))


def _process(summary: dict, game_id: int, snaps: dict) -> pl.DataFrame:
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(nfl_fourth_down, "_try_load", lambda name: None)
        proc = NFLPlayProcess(gameId=game_id, join_participants=False, snap_clocks=snaps or None)
        proc.espn_nfl_pbp(summary=summary)
        proc.run_processing_pipeline()
    return proc.plays_frame


def _clocks(plays: pl.DataFrame, game_id: int, col: str = "start.TimeSecsRem") -> dict[int, int]:
    """Seconds left in the half by NFL play id."""
    return {int(str(i).removeprefix(str(game_id))): s for i, s in plays.select("id", col).iter_rows()}


@pytest.mark.parametrize(
    ("game", "expected"),
    [
        (TEXT_2014, {228: 1585, 784: 1101, 1099: 795, 1717: 178, 3299: 536, 3611: 249}),
        # 857 and 876 carry no clock in their text, so without the feed they keep ESPN's (13:09, 12:54)
        (TEXT_2019, {578: 1054, 857: 789, 876: 774, 1345: 348, 1881: 19, 2212: 1508, 3142: 723, 3958: 114, 4269: 20}),
    ],
)
def test_the_clock_in_the_plays_own_text_is_the_snap(game, expected):
    got = _clocks(_plays(*game), game[1])
    assert {p: got[p] for p in expected} == expected


def test_the_feeds_clock_is_used_where_the_text_has_none():
    game_id = FEED_2024[1]
    espn, fed = _plays(*FEED_2024), _plays(*FEED_2024, tuple(SNAPS_2024.items()))
    half = {p: (900 if q in (1, 3) else 0) + int(t[:2]) * 60 + int(t[3:]) for p, (q, t) in SNAPS_2024.items()}
    got = _clocks(fed, game_id)
    assert {p: got[p] for p in half} == half

    moved = fed["start.TimeSecsRem"] - espn["start.TimeSecsRem"]
    assert (moved > 0).sum() == 11 and moved.filter(~fed["scoringPlay"]).sum() == 0
    assert (fed["start.adj_TimeSecsRem"] - espn["start.adj_TimeSecsRem"]).equals(moved, check_names=False)
    own = 60 * fed["clock.minutes"] + fed["clock.seconds"]
    assert (own - (60 * espn["clock.minutes"] + espn["clock.seconds"])).equals(moved.cast(own.dtype), check_names=False)
    assert fed["clock.displayValue"].equals(espn["clock.displayValue"])  # ESPN's own stamp is kept
    # the play above ends at the snap, and the scoring play itself still ends where the next row starts
    assert _clocks(fed, game_id, "end.TimeSecsRem")[3866] == _clocks(espn, game_id, "end.TimeSecsRem")[3866]
    regulation = fed.filter(pl.col("period.number") < 5)["start.adj_TimeSecsRem"]
    assert (regulation.diff() > 0).sum() == 0


@pytest.mark.parametrize(
    "bad",
    [
        (4, "15:00"),  # would start the play before the row above it
        (3, "00:30"),  # another quarter's clock
        (4, "00:20"),  # later than ESPN's end of the play
        (4, "00:30x"),  # an unparseable stamp with a plausible prefix
        (4, None),
    ],
)
def test_a_clock_that_cannot_be_the_snap_leaves_espns(bad):
    game_id = FEED_2024[1]
    got = _clocks(_plays(*FEED_2024, ((3866, bad),)), game_id)
    assert got == _clocks(_plays(*FEED_2024), game_id)
    assert got[3866] == 25


def test_seasons_whose_clock_is_already_the_snap_do_not_move():
    path, game_id = "summary_261022011_trimmed.json.gz", 261022011  # 2006
    before = _plays(path, game_id)
    scoring = before.filter(pl.col("scoringPlay") == True, pl.col("period.number") == 1)
    pid = int(str(scoring["id"][0]).removeprefix(str(game_id)))
    assert _plays(path, game_id, ((pid, (1, "14:59")),)).equals(before)


def test_game_and_play_matched_snap_precedes_a_stale_text_clock():
    cases = json.loads((FIX / "legacy_spots/conflicting_clocks.json").read_text(encoding="utf-8"))
    assert len(cases) == 5
    for case in cases:
        # the fixture has no play types
        plays = pl.DataFrame(case["plays"]).with_columns(pl.lit(None, pl.String).alias("type.text"))
        feed = {case["play_id"]: (case["qtr"], case["snap"])}
        out = _scoring_snap_clock(plays, case["game_id"], feed)
        mm, ss = map(int, case["snap"].split(":"))
        assert (out["clock.minutes"][1], out["clock.seconds"][1]) == (mm, ss), case["nfl_game"]
        assert out["clock.displayValue"].equals(plays["clock.displayValue"])
        assert out["start.TimeSecsRem"][0] == plays["start.TimeSecsRem"][0]


def test_float_keys_match_and_unusable_entries_are_skipped():
    path, game_id = FEED_2024
    snaps = {
        358.0: (1.0, "11:03"),  # nflverse's play_id and qtr are floats
        663: (1, "03:57"),
        "663": (1, "03:57"),  # the same play twice must not double its row
        "663.0": (1, "xx"),  # a clock that can't be read must not replace the good one
        945: (None, "14:10"),
        1407: (2, None),
        1899: None,
        2278.5: (3, "07:47"),
        2091: (float("inf"), "00:03"),
        10**12: (1, "03:57"),  # too long for an ESPN play id
        float("nan"): (3, "03:33"),
        "x": (3, "01:43"),
    }
    espn, got = _plays(path, game_id), _process(_summary(path), game_id, snaps)
    assert got["id"].equals(espn["id"])
    before, after = _clocks(espn, game_id), _clocks(got, game_id)
    assert {p: s - before[p] for p, s in after.items() if s != before[p]} == {358: 5, 663: 6}


def test_a_score_that_is_the_newest_live_play_ends_at_espns_clock():
    path, game_id = FEED_2024
    summary = _summary(path)
    drives = summary["drives"]["previous"][:5]
    drives[-1]["plays"] = [p for p in drives[-1]["plays"] if int(p["id"]) <= int(f"{game_id}663")]
    summary["drives"]["previous"] = drives
    summary["header"]["competitions"][0]["status"]["type"]["completed"] = False
    last = _process(summary, game_id, {663: (1, "03:57")}).tail(1)
    assert last["id"].item() == int(f"{game_id}663")
    assert last.select("start.TimeSecsRem", "end.TimeSecsRem").row(0) == (900 + 237, 900 + 231)
    assert last.select("start.adj_TimeSecsRem", "end.adj_TimeSecsRem").row(0) == (2700 + 237, 2700 + 231)


def _rows(game_id: int, rows: list[tuple]) -> pl.DataFrame:
    """Play rows from (play id, quarter, type, is a score, seconds left in the quarter)."""
    ids, qtr, kind, score, secs = map(list, zip(*rows))
    return pl.DataFrame(
        {
            "id": [int(f"{game_id}{p}") for p in ids],
            "season": [2016] * len(rows),
            "period.number": qtr,
            "type.text": kind,
            "text": ["no clock in the text"] * len(rows),
            "scoringPlay": score,
            "clock.minutes": [s // 60 for s in secs],
            "clock.seconds": [s % 60 for s in secs],
            "start.TimeSecsRem": secs,
            "start.adj_TimeSecsRem": secs,
        }
    )


@pytest.mark.parametrize(
    ("above", "expected"),
    [
        ("End of Game", 11),  # 400874560: END GAME sorts above the safety that ended it
        ("End of Regulation", 11),
        ("End of Half", 11),
        ("End Period", 11),
        ("Timeout", 0),  # a timeout is where it belongs: the safety can't start before it
        (None, 0),  # so is a row ESPN gives no type
    ],
)
def test_only_an_end_of_period_row_above_a_score_is_looked_past(above, expected):
    game_id = 400874560
    plays = _rows(game_id, [(4326, 4, "Penalty", False, 55), (4353, 4, above, False, 0), (4394, 4, "Safety", True, 0)])
    got = _scoring_snap_clock(plays, game_id, {4394: (4, "00:11")})
    assert _clocks(got, game_id) == {4326: 55, 4353: 0, 4394: expected}
    # and never past the play above that row
    assert _scoring_snap_clock(plays, game_id, {4394: (4, "00:56")})["start.TimeSecsRem"].to_list() == [55, 0, 0]


def test_the_play_above_an_end_of_period_row_ends_at_the_scores_snap():
    # 2018_08_IND_OAK: END QUARTER 1 (938) sorts between an incompletion (917) and the field goal (956) after it
    path, game_id = "era_play_order/summary_401030749_trimmed.json.gz", 401030749
    espn, got = _plays(path, game_id), _plays(path, game_id, ((956, (1, "00:03")),))
    assert got["id"].equals(espn["id"]) and got["game_play_number"].equals(espn["game_play_number"])

    def changed(col: str) -> dict[int, tuple[int, int]]:
        before, after = _clocks(espn, game_id, col), _clocks(got, game_id, col)
        return {p: (before[p], s) for p, s in after.items() if s != before[p]}

    assert changed("start.TimeSecsRem") == {956: (900, 903)}
    # the field goal ends with the quarter; it had run on to the first snap of the second one
    assert changed("end.TimeSecsRem") == {917: (900, 903), 956: (849, 900)}
    assert changed("end.adj_TimeSecsRem") == {917: (2700, 2703), 956: (2649, 2700)}


def test_an_end_of_period_row_moves_only_to_the_end_of_a_period_whose_score_moved():
    game_id = 400874560
    rows = [
        (10, 1, "Rush", False, 30),
        (20, 1, "End Period", False, 0),  # above a score, but of the next quarter
        (30, 2, "Kickoff Return Touchdown", True, 888),
        (40, 2, "End Period", False, 20),  # a real play with the wrong type (401772919)
        (45, 2, "Rush", False, 15),
        (50, 2, "End of Half", False, 0),
        (60, 2, "Field Goal Good", True, 4),
        (70, 2, "Kickoff", False, 4),  # the half goes on after the field goal
        (80, 3, "Rush", False, 20),
        (90, 3, "End Period", False, 0),
        (100, 3, "Field Goal Good", True, 4),  # no snap clock, so nothing moves in this quarter
        (110, 4, "End of Half", False, 0),  # a stray row before the first snap (401873004) ...
        (120, 4, "Rush", False, 890),
        (130, 4, "Field Goal Good", True, 800),
        (140, 4, "Kickoff", False, 800),  # ... stays above, or the newest play of a live game would end at 0:00
        (150, 5, "End Period", False, 0),  # so does one right above the first play, a score
        (160, 5, "Field Goal Good", True, 500),
    ]
    clocks = {30: (2, "15:00"), 60: (2, "00:08"), 130: (4, "13:24"), 160: (5, "08:24")}
    got = _scoring_snap_clock(_rows(game_id, rows), game_id, clocks)
    order = [10, 20, 30, 40, 45, 60, 70, 50, 80, 90, 100, 110, 120, 130, 140, 150, 160]
    assert list(_clocks(got, game_id)) == order
    assert got["start.TimeSecsRem"].to_list() == [30, 0, 900, 20, 15, 8, 4, 0, 20, 0, 4, 0, 890, 804, 800, 0, 504]


def test_another_feeds_clock_is_left_alone(monkeypatch):
    path, game_id = TEXT_2014  # its text leads with the snap clock, which would move an ESPN score
    monkeypatch.setattr(nfl_fourth_down, "_try_load", lambda name: None)
    proc, _ = _run_processor("nfl", game_id, AdaptedGame(summary=_summary(path), source="shield"))
    plays = proc.plays_frame
    own = 60 * plays["clock.minutes"] + plays["clock.seconds"]
    stamped = [60 * int(m) + int(s) for m, s in (c.split(":") for c in plays["clock.displayValue"])]
    assert plays["scoringPlay"].sum() > 5 and own.to_list() == stamped
