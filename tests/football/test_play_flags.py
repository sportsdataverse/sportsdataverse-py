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
        "yds_rushed": [0] * n,
        "statYardage": [0] * n,
        "start.down": [1] * n,
        "start.distance": [10] * n,
        "text": ["run"] * n,
    }
    return pl.DataFrame({**base, **cols})


def test_success_is_50_70_100_percent_of_the_distance_by_down():
    frame = _frame(yds_rushed=[5, 4, 7, 6, 10, 9, 9], **{"start.down": [1, 1, 2, 2, 3, 3, 4]})
    assert add_play_flags(frame)["success_yards"].to_list() == [1, 0, 1, 0, 1, 0, 0]
    # a touchdown short of the distance still succeeds
    scored = frame.with_columns(touchdown=pl.Series([False] * 6 + [True]))
    assert add_play_flags(scored)["success_yards"].to_list()[-1] == 1


def test_explosive_is_10_on_the_ground_15_through_the_air():
    frame = _frame(
        rush=[True, True, False, False],
        **{"pass": [False, False, True, True]},
        yds_rushed=[10, 9, None, None],
        completion=[False, False, True, True],
        yds_receiving=[None, None, 15, 14],
    )
    assert add_play_flags(frame)["explosive_yards"].to_list() == [1, 0, 1, 0]


def test_the_offense_yards_not_statyardage_and_a_turnover_never_succeeds():
    frame = _frame(
        rush=[False, False, True],
        **{"pass": [True, True, False]},
        completion=[False, False, False],
        # grounding's penalty yards and an interception's return land in statYardage
        statYardage=[12, 30, 40],
        yds_rushed=[None, None, 40],
        turnover_vec=[False, True, True],
        touchdown=[False, True, True],
    )
    out = add_play_flags(frame)
    assert out.select("success_yards", "explosive_yards").rows() == [(0, 0), (0, 0), (0, 0)]


def test_a_sack_counts_as_a_dropback_and_reads_its_own_loss():
    # yds_receiving is a decoy: a sack reads yds_sacked, and one whose loss the feed lost gets no yardage flag
    frame = _frame(
        rush=[False, False],
        **{"pass": [True, True]},
        sack=[True, True],
        yds_sacked=[-7, None],
        yds_receiving=[20, 20],
        **{"start.down": [3, 3], "start.distance": [5, 5]},
    )
    assert add_play_flags(frame).select("success_yards", "explosive_yards").rows() == [(0, 0), (None, None)]


def test_a_no_play_kneel_spike_or_kick_has_no_flags_and_a_recompute_replaces_them():
    frame = _frame(
        yds_rushed=[20, 20, 20, 20, 20],
        penalty_no_play=[True, False, False, False, False],
        kneel_down=[False, True, False, False, False],
        qb_spike=pl.Series([0, 0, 1, 0, 0], dtype=pl.Int8),
        punt=[False, False, False, True, False],
    )
    out = add_play_flags(frame)
    assert out.select(*FLAGS).rows() == [(None,) * 4] * 3 + [(1, 1, 0, 0), (1, 1, 0, 0)]
    assert add_play_flags(out).columns == out.columns


def test_fakes_are_the_formation_text_or_the_punter_or_kicker_on_fourth_down():
    frame = _frame(
        **{"start.down": [4, 4, 3, 4, 4, 2]},
        rusher_player_position=["P", "PK", "P", "QB", "P", None],
        punt=[False, False, False, False, True, False],
        text=["run", "run", "run", "run", "run", "(Field Goal formation) H.Holder left end for 9 yards"],
    )
    out = add_play_flags(frame)
    pairs = list(zip(out["fake_punt"], out["fake_fg"], strict=True))
    # the punt=True row is a kick by the punter, not a fake
    assert pairs == [(1, 0), (0, 1), (0, 0), (0, 0), (0, 0), (0, 1)]


def test_the_cfb_processor_reads_fakes_after_the_actor_positions(monkeypatch):
    # CFB's fake punt / field goal reads the passer's or rusher's position, which the processor adds late
    import gzip
    import json
    from pathlib import Path

    from sportsdataverse.cfb import cfb_pbp

    seen: list[set[str]] = []

    def spy(df: pl.DataFrame) -> pl.DataFrame:
        seen.append(set(df.columns))
        return add_play_flags(df)

    monkeypatch.setattr(cfb_pbp, "_add_play_flags", spy)
    raw = (Path(__file__).parents[1] / "cfb" / "fixtures" / "summary_400547673_trimmed.json.gz").read_bytes()
    proc = cfb_pbp.CFBPlayProcess(gameId=400547673, join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress(raw)))
    proc.run_processing_pipeline()
    assert seen and {"passer_player_position", "rusher_player_position"} <= seen[0]
