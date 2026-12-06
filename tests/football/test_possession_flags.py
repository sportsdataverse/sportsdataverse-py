"""The shared possession flags (``football/possession_flags``) on the committed ESPN captures.

NFL plays come from ``tests/nfl/_whole_game.run`` (the offline whole-game captures); CFB plays from the
``tests/cfb/fixtures`` summaries, two of them 2004 games whose feed has no wallclock. Agreement with
nflverse's ``drive_start_transition`` (99.8% of the 2026 NFL drives) is measured on the release, not here.
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_advanced_constants import GARBAGE_TIME_MARGIN
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.football.possession_flags import _CFB_GARBAGE, add_possession_flags
from tests.nfl._whole_game import run

pytestmark = [
    pytest.mark.whole_game,
    pytest.mark.xdist_group("nfl_whole_game"),
    # a fixture's pregame odds or play order are not what these tests read
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FLAGS = {
    "drive_start_transition": pl.String,
    "short_field": pl.Int8,
    "after_timeout": pl.Int8,
    "secs_since_prev_snap": pl.Float64,
    "two_minute_drill": pl.Int8,
    "hurry_up": pl.Int8,
    "garbage_time": pl.Int8,
}
CFB_FIX = Path(__file__).parents[1] / "cfb" / "fixtures"


@cache
def _cfb(name: str) -> pl.DataFrame:
    raw = (CFB_FIX / name).read_bytes()
    summary = json.loads(gzip.decompress(raw) if name.endswith(".gz") else raw)
    proc = CFBPlayProcess(gameId=int(name.split("_")[1].split(".")[0]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def _drive_starts(plays: pl.DataFrame) -> dict[str, tuple]:
    snaps = plays.filter(pl.col("scrimmage_play") == True)
    first = snaps.group_by("drive.id", maintain_order=True).agg(
        pl.col("drive_start_transition").first(), pl.col("short_field").first()
    )
    return {r[0]: r[1:] for r in first.iter_rows()}


def test_both_processors_publish_the_flags_in_their_dtypes():
    nfl, cfb = run(401772726).plays, _cfb("summary_401752746.json")
    assert {c: nfl.schema[c] for c in FLAGS} == FLAGS
    assert {c: cfb.schema[c] for c in FLAGS} == FLAGS


def test_drive_starts_read_off_the_plays():
    # 2024 (401671740): "C.DeJean MUFFS catch, RECOVERED by TB-J.Russell at PHI 22." -- Tampa Bay keeps the ball
    # after its own punt, 22 yards from the end zone
    assert _drive_starts(run(401671740).plays)["4016717406"] == ("MUFFED_PUNT", 1)
    # 2025 (401772726): Cleveland's drive after the blocked Baltimore punt
    starts = _drive_starts(run(401772726).plays)
    assert starts["4017727261"] == ("KICKOFF", 0)
    assert starts["4017727262"] == ("PUNT", 0)
    assert starts["4017727268"] == ("BLOCKED_PUNT", 1)
    # 2004 CFB: "Onside kick recovered by Wolverines" -- Michigan keeps the ball after its own score
    assert _drive_starts(_cfb("summary_243040130.json"))["24304013034"][0] == "ONSIDE_KICK"


def test_a_feed_without_wallclock_has_no_snap_gaps():
    plays = _cfb("summary_243040130.json")
    assert "wallclock" not in plays.columns
    assert plays["secs_since_prev_snap"].null_count() == plays.height


def test_after_timeout_marks_the_first_snap_after_a_team_timeout():
    plays = run(401772726).plays.sort("game_play_number")
    timeout = (pl.col("homeTimeoutCalled") == True) | (pl.col("awayTimeoutCalled") == True)
    snap = pl.col("scrimmage_play") == True
    # any down or kick ends a timeout's stretch: a punt between a timeout and the next team's snap breaks it
    action = snap | (pl.col("kickoff_play") == True) | (pl.col("punt") == True) | (pl.col("fg_attempt") == True)
    since = plays.with_columns(
        _seg=action.fill_null(False).cast(pl.Int32).cum_sum().shift(1).fill_null(0)
    ).with_columns(_timeouts=timeout.fill_null(False).cast(pl.Int32).sum().over("_seg"))
    snaps = since.filter(snap)
    assert snaps["after_timeout"].sum() > 0
    assert snaps["after_timeout"].to_list() == (snaps["_timeouts"] > 0).cast(pl.Int8).to_list()


def test_recomputing_on_a_processed_frame_replaces_the_flags():
    plays = run(401772726).plays
    again = add_possession_flags(plays, league="nfl")
    assert sorted(again.columns) == sorted(plays.columns)  # no duplicated or suffixed columns
    assert again.select(*FLAGS).equals(plays.select(*FLAGS))


def test_flags_do_not_leak_across_games():
    games = [run(g).plays.drop(*FLAGS) for g in (400791493, 401772726)]
    together = add_possession_flags(pl.concat(games, how="diagonal_relaxed"), league="nfl")
    alone = pl.concat([add_possession_flags(g, league="nfl") for g in games], how="diagonal_relaxed")
    assert together.select("id", *FLAGS).equals(alone.select("id", *FLAGS))


def test_garbage_time_rules():
    # the CFB copy of Connelly's margins is the package's own constant
    assert _CFB_GARBAGE == GARBAGE_TIME_MARGIN
    # NFL (owner's rule): >28 in the 3rd, >21 in the 4th / OT, >16 in the last 5:00; each just above and at the line
    frame = pl.DataFrame(
        {
            "period": [3, 3, 4, 4, 4, 4, 5, 2],
            "start.TimeSecsRem": [900, 900, 600, 600, 300, 301, 600, 100],
            "pos_score_diff_start": [29, -28, 22, 21, -17, 17, 22, 40],
        }
    )
    from sportsdataverse.football.possession_flags import _garbage_time

    assert frame.select(_garbage_time("nfl"))[:, 0].to_list() == [1, 0, 1, 0, 1, 0, 1, 0]
    assert frame.select(_garbage_time("cfb"))[:, 0].to_list() == [1, 1, 1, 0, 0, 0, 1, 1]
