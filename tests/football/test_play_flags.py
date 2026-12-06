"""The per-play outcome flags (``football.play_flags``): real NFL captures, and the thresholds on small frames."""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.football.play_flags import add_play_flags
from tests.nfl._whole_game import run

pytestmark = [pytest.mark.whole_game, pytest.mark.xdist_group("nfl_whole_game")]

FLAGS = ("success_yards", "explosive_yards", "fake_punt", "fake_fg")


def _flags(plays: pl.DataFrame, play_id: int) -> tuple:
    return plays.filter(pl.col("id") == play_id).select(*FLAGS).row(0)


def test_the_processor_publishes_the_flags():
    plays = run(401772726).plays
    assert {c: plays.schema[c] for c in FLAGS} == dict.fromkeys(FLAGS, pl.Int8)


def test_fakes_read_off_real_plays():
    # 2008: "(Punt formation) C.Kluwe up the middle ran ob in End Zone for -7 yards, SAFETY."
    assert _flags(run(281123030).plays, 2811230303839)[2:] == (1, 0)
    plays = run(400554340).plays
    # 2014: "(Punt formation) A.Sendejo left end pushed ob at CHI 7 for 48 yards" on 4th and 2
    assert _flags(plays, 400554340754) == (1, 1, 1, 0)
    # "(Field Goal formation) B.Walsh 50 yard field goal is GOOD": a kick, not a run or pass, so no flag
    assert _flags(plays, 400554340228) == (None, None, None, None)


def _frame(**cols) -> pl.DataFrame:
    n = len(next(iter(cols.values())))
    base = {
        "rush": [True] * n,
        "pass": [False] * n,
        "statYardage": [0] * n,
        "start.down": [1] * n,
        "start.distance": [10] * n,
        "text": ["run"] * n,
    }
    return pl.DataFrame({**base, **cols})


def test_success_is_50_70_100_percent_of_the_distance_by_down():
    frame = _frame(**{"statYardage": [5, 4, 7, 6, 10, 9, 9], "start.down": [1, 1, 2, 2, 3, 4, 4]})
    assert add_play_flags(frame)["success_yards"].to_list() == [1, 0, 1, 0, 1, 0, 0]
    # a touchdown short of the distance still succeeds
    scored = frame.with_columns(touchdown=pl.Series([False] * 6 + [True]))
    assert add_play_flags(scored)["success_yards"].to_list()[-1] == 1


def test_explosive_is_10_on_the_ground_15_through_the_air():
    frame = _frame(rush=[True, True, False, False], **{"pass": [False, False, True, True]}, statYardage=[10, 9, 15, 14])
    assert add_play_flags(frame)["explosive_yards"].to_list() == [1, 0, 1, 0]


def test_a_no_play_or_a_kick_has_no_flags_and_a_recompute_replaces_them():
    frame = _frame(statYardage=[20, 20], penalty_no_play=[True, False], punt=[False, True])
    out = add_play_flags(frame)
    assert out.select(*FLAGS).rows() == [(None,) * 4, (1, 1, 0, 0)]
    assert add_play_flags(out).columns == out.columns


def test_college_fakes_are_the_punter_or_kicker_running_on_fourth_down():
    frame = _frame(
        **{"start.down": [4, 4, 3, 4]},
        rusher_player_position=["P", "PK", "P", "QB"],
    )
    out = add_play_flags(frame)
    assert list(zip(out["fake_punt"], out["fake_fg"], strict=True)) == [(1, 0), (0, 1), (0, 0), (0, 0)]
