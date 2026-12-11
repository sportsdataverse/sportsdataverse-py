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


def test_an_all_null_wallclock_of_another_dtype_reads_as_missing():
    # the CBS adapter carries wallclock as an all-null Float64; `.str` on it raised SchemaError
    frame = _game([("1", "A", "PUNT", 1, ["snap", "snap"])]).with_columns(wallclock=pl.lit(None, pl.Float64))
    out = add_possession_flags(frame, league="cfb")
    assert out["secs_since_prev_snap"].null_count() == out.height
    assert out["wallclock"].dtype == pl.String


def test_an_all_null_drive_result_and_score_diff_read_as_typed_nulls():
    # polars 2 types an all-null column pl.Null: `.str.to_uppercase` and `.abs` on it raised
    frame = _game([("1", "A", "PUNT", 1, ["snap", "snap"])]).with_columns(
        pl.lit(None).alias("drive.result"), pos_score_diff_start=pl.lit(None)
    )
    assert frame.schema["drive.result"] == pl.Null and frame.schema["pos_score_diff_start"] == pl.Null
    out = add_possession_flags(frame, league="nfl")
    assert out.height == frame.height
    assert out["garbage_time"].to_list() == [0, 0]  # no margin: never garbage time
    assert out.schema["pos_score_diff_start"] == pl.Int64  # the producers' dtype: a season still concats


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


def _game(drives: list[tuple[str, str, str, int, list[str]]], **extra) -> pl.DataFrame:
    """A one-game frame: per drive (drive id, team, ESPN result, period, the texts of its snaps)."""
    rows = []
    for d_id, team, result, period, texts in drives:
        for text in texts:
            rows.append(
                {
                    "game_id": 1,
                    "game_play_number": len(rows) + 1,
                    "drive.id": d_id,
                    "drive.result": result,
                    "drive.team.abbreviation": team,
                    "half": 1 if period <= 2 else 2,
                    "period": period,
                    "start.TimeSecsRem": 600,
                    "pos_score_diff_start": 0,
                    "start.yardsToEndzone": 40,
                    "scrimmage_play": True,
                    "season": 2026,
                    "text": text,
                }
            )
    return pl.DataFrame(rows).with_columns(**{k: pl.lit(v) for k, v in extra.items()})


def _starts(frame: pl.DataFrame, league: str = "nfl") -> list:
    out = add_possession_flags(frame, league=league)
    return (
        out.group_by("drive.id", maintain_order=True)
        .agg(pl.col("drive_start_transition").first())["drive_start_transition"]
        .to_list()
    )


def test_older_drive_results_are_read_and_only_nflverse_labels_ship():
    # ESPN's 2006-13 spellings ("INTERCEPTED PASS", "POSS. ON DOWNS") read as today's; "RUSH" is not a result
    frame = _game(
        [
            ("1", "A", "INTERCEPTED PASS", 1, ["A.QB pass intended for A.WR INTERCEPTED"]),
            ("2", "B", "POSS. ON DOWNS", 1, ["B.RB run for 1 yard"]),
            ("3", "A", "RUSH", 1, ["A.RB run for 3 yards"]),
            ("4", "B", "PUNT", 1, ["B.P punts"]),
        ]
    )
    assert _starts(frame) == ["KICKOFF", "INTERCEPTION", "DOWNS", None]


def test_entering_overtime_and_college_overtime():
    # 2021 (401326635): a field goal ties it, and the kicking team's own recovered fumble earlier on that drive
    # does not make the overtime possession a FUMBLE
    frame = _game(
        [
            ("1", "KC", "FG", 4, ["P.Mahomes sacked at KC 30. FUMBLES, and recovers at KC 30.", "H.Butker 40 yd FG"]),
            ("2", "KC", "PUNT", 5, ["P.Mahomes pass short left"]),
        ]
    )
    assert _starts(frame) == ["KICKOFF", "KICKOFF"]
    # a college overtime possession starts at the 25 with no kick: no transition, never a short field
    cfb = add_possession_flags(frame, league="cfb").filter(pl.col("period") == 5)
    assert cfb["drive_start_transition"].to_list() == [None]
    assert cfb["short_field"].to_list() == [0]


def test_snap_gaps_drop_frozen_zero_and_stale_clocks():
    stamps = ["2026-09-10T00:00:00Z", "2026-09-10T00:00:40Z", "2026-09-10T00:00:40Z", "2026-09-10T00:01:30Z"]
    stamps += ["2026-09-10T00:20:00Z", "2026-09-10T00:20:35Z"]
    frame = _game([("1", "A", "PUNT", 1, ["snap"] * 6)]).with_columns(wallclock=pl.Series(stamps))
    # 40 s kept; 0 s dropped; the next gap spans two snaps (dropped); a 1,110 s gap is stale; 35 s kept
    assert add_possession_flags(frame, league="nfl")["secs_since_prev_snap"].to_list() == [
        None,
        40.0,
        None,
        None,
        None,
        35.0,
    ]
    frozen = frame.with_columns(wallclock=pl.lit("2026-09-10T00:00:00Z"))
    assert add_possession_flags(frozen, league="cfb")["secs_since_prev_snap"].null_count() == frozen.height


def test_hurry_up_is_null_where_the_feed_records_no_no_huddle():
    frame = _game([("1", "A", "PUNT", 1, ["snap", "snap"])], no_huddle=0)
    assert add_possession_flags(frame, league="cfb")["hurry_up"].to_list() == [None, None]
    tempo = frame.with_columns(no_huddle=pl.lit(1))
    assert add_possession_flags(tempo, league="cfb")["hurry_up"].to_list() == [1, 1]
    # NFL feeds tag it stadium by stadium too: a game without a tag is unknown even when the season has some
    two = pl.concat([tempo, frame.with_columns(game_id=pl.lit(2, pl.Int64), no_huddle=pl.lit(0))])
    assert add_possession_flags(two, league="nfl")["hurry_up"].to_list() == [1, 1, None, None]


def test_empty_and_full_frames_share_one_column_order():
    frame = _game([("1", "A", "PUNT", 1, ["snap"])])
    full, empty = add_possession_flags(frame, league="nfl"), add_possession_flags(frame.clear(), league="nfl")
    assert full.columns == empty.columns
    assert pl.concat([full, empty]).height == 1


def test_a_same_team_start_after_a_score_is_a_fumble_only_on_the_kickoff():
    # the scoring drive's own recovered fumble is not why the same team has the ball again
    own = _game(
        [
            ("1", "A", "FG", 2, ["A.QB sacked. FUMBLES, and recovers.", "A.K 40 yd FG"]),
            ("2", "A", "PUNT", 2, ["A.RB run"]),
        ]
    ).with_columns(
        kickoff_play=pl.lit(False),
        # a field goal is not a scrimmage snap, so the fumble is the drive's last snap (as in the real 401326635)
        scrimmage_play=pl.col("text").str.contains("FG") == False,
    )
    assert _starts(own)[1] == "KICKOFF"
    # a kickoff return fumbled back to the kicking team is: the kickoff row sits between the two drives
    kickoff = own.head(1).with_columns(
        game_play_number=pl.lit(3, pl.Int64),
        text=pl.lit("A.K kicks to B. B.KR FUMBLES, RECOVERED by A."),
        scrimmage_play=pl.lit(False),
        kickoff_play=pl.lit(True),
    )
    kick = pl.concat(
        [
            own.filter(pl.col("drive.id") == "1"),
            kickoff,
            own.filter(pl.col("drive.id") == "2").with_columns(game_play_number=pl.lit(4, pl.Int64)),
        ]
    )
    assert _starts(kick)[1] == "FUMBLE"
