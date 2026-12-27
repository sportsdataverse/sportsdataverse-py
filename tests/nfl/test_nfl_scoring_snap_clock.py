"""A scoring play starts at its snap, not at the clock ESPN stamps when it ends (2014 on).

Fixtures: trimmed nfl-raw summaries already in ``fixtures/`` (README). Oracle: nflverse ``time`` on
the same play id (``play_by_play_{2014,2019,2024}.parquet``, read 2026-12-27).
"""

from __future__ import annotations

import functools
import gzip
import json

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down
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


@functools.cache
def _plays(path: str, game_id: int, snaps: tuple = ()) -> pl.DataFrame:
    with gzip.open(FIX / path, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(nfl_fourth_down, "_try_load", lambda name: None)
        proc = NFLPlayProcess(gameId=game_id, join_participants=False, snap_clocks=dict(snaps) or None)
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
        plays = pl.DataFrame(case["plays"])
        feed = {case["play_id"]: (case["qtr"], case["snap"])}
        out = _scoring_snap_clock(plays, case["game_id"], feed)
        mm, ss = map(int, case["snap"].split(":"))
        assert (out["clock.minutes"][1], out["clock.seconds"][1]) == (mm, ss), case["nfl_game"]
        assert out["clock.displayValue"].equals(plays["clock.displayValue"])
        assert out["start.TimeSecsRem"][0] == plays["start.TimeSecsRem"][0]
