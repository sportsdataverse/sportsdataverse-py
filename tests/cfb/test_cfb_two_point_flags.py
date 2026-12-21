"""nflfastR's ``two_point_attempt`` / ``two_point_pass`` / ``two_point_rush`` on the CFB play frame.

Each row below was read by hand from the capture's text: the try on its own row or folded into its touchdown,
counted once, and a kick the defense returned for two is not a two-point try.
"""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tests.cfb.test_cfb_whole_game_oracle import PATHS, _load

FIX = Path(__file__).parent / "fixtures"

# These captures have no market spread, so processing warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
# 401628439 warns PlayOrderWarning; test_cfb_whole_game_oracle.py::test_period_monotonic_or_the_step_back_warns asserts it.
pytestmark = [
    pytest.mark.whole_game,
    pytest.mark.filterwarnings(
        r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
    ),
    pytest.mark.filterwarnings(
        r"ignore:CFB game 401628439. the period steps back:sportsdataverse.errors.PlayOrderWarning"
    ),
]

_FLAGS = ("two_point_attempt", "two_point_pass", "two_point_rush")

# play id -> (attempt, pass, rush)
_PINNED = {
    # 2014: "(W. Long Run For Two-point Conversion)" folded into the touchdown
    400547980: {
        400547980104958901: (True, False, True),
        # "(Two-Point Conversion failed )" names no pass or run
        400547980104896501: (True, False, False),
        # "(Kyle Brindza PAT blocked, returned by defense for 2 pt conv)": a kick, not a two-point try
        400547980101928401: (False, False, False),
        400547980105000269: (False, False, False),
    },
    # 2008: the touchdown row folds "... pass to Detron Lewis two-point conversion GOOD." and the next row
    # repeats it; the try is the next row's
    282432641: {282432641063: (False, False, False), 282432641064: (True, True, False)},
    # 2025: the touchdown names the try (pointAfterAttempt "Two Point Pass"), so the Defensive 2pt Conversion
    # row that returned it does not count it again
    401756960: {401756960729: (True, True, False), 401756960736: (False, False, False)},
    # 2007: the touchdown names no try; the Defensive 2pt Conversion row's "pass attempt failed (intercepted)"
    272650152: {272650152179: (True, True, False)},
    # 2026: "kick attempt failed (blocked ...)" returned for two
    401858228: {401858228509: (False, False, False)},
    # 2016: a walk-off overtime touchdown, the frame's last row: "(Two-Point Pass Conversion Failed)"
    400869264: {400869264105000317: (True, True, False)},
    # 2023: a 2OT touchdown's own try, though the next row is a shootout attempt (its own try, period 7)
    401524025: {401524025106270229: (True, True, False), 401524025107280234: (True, False, True)},
    # 2020: "(Phil Jurkovec intercepted )", no pointAfterAttempt: a pass try (a kick is not intercepted); the
    # Defensive 2pt Conversion row that returned it does not count it again
    401234597: {401234597104995401: (True, True, False), 401234597104995404: (False, False, False)},
    # 2024, eight overtimes: every shootout attempt is its own try, though ESPN labels nine of the twelve
    # period 5 and words each miss "Two-Point Conversion failed" (the made ones read "null")
    401628439: {
        **dict.fromkeys(
            (
                401628439107270235,
                401628439107280238,
                401628439108290242,
                401628439109310248,
                401628439109320250,
                401628439110330255,
                401628439110340257,
                401628439112370269,
            ),
            (True, True, False),
        ),
        **dict.fromkeys(
            (401628439108300244, 401628439111350261, 401628439111360265, 401628439112380271),
            (True, False, True),
        ),
    },
}


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(PATHS[game_id]))
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize("game_id", list(_PINNED))
def test_pinned_rows_carry_the_try_their_text_reads(game_id):
    plays = _plays(game_id).filter(pl.col("id").cast(pl.Int64).is_in(list(_PINNED[game_id])))
    got = {int(r[0]): tuple(r[1:]) for r in plays.select("id", *_FLAGS).iter_rows()}
    assert got == _PINNED[game_id]


def test_flags_are_boolean_never_null_and_pass_rush_imply_attempt():
    plays = _plays(400547980)
    assert all(plays.schema[c] == pl.Boolean for c in _FLAGS)
    assert all(plays[c].null_count() == 0 for c in _FLAGS)
    assert plays.filter((pl.col("two_point_pass") == True) & (pl.col("two_point_rush") == True)).is_empty()
    either = (pl.col("two_point_pass") == True) | (pl.col("two_point_rush") == True)
    assert plays.filter(either & (pl.col("two_point_attempt") == False)).is_empty()


def test_a_shootout_counts_every_attempt():
    """401628439's tries by its text: the third-quarter touchdown's, both second-overtime touchdowns' and
    the twelve shootout attempts. Matching text and period label alone kept 3 of the 12 attempts (6/4/1)."""
    plays = _plays(401628439)
    assert [int(plays[c].sum()) for c in _FLAGS] == [15, 10, 4]


def _two_point_capture(game_id: int) -> pl.DataFrame:
    """A game from ``fixtures/two_point/``: ESPN's summary of 2026-12-20 01:50 UTC
    (``site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=<id>``), trimmed to
    ``boxscore``, ``drives``, ``gameInfo``, ``header``, ``pickcenter`` and ``scoringPlays``."""
    with gzip.open(FIX / "two_point" / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize(
    ("game_id", "counted", "refiled"),
    [
        # 2011, Colorado State @ Utah State, two overtimes filed as period 5: Utah State's one second-overtime
        # try (the linescore's 6) is filed twice, "Two-point conversion attempt, Robert Turbin rush FAILED."
        (312670328, 312670328231, 312670328238),
    ],
)
def test_a_try_espn_files_twice_counts_once(game_id, counted, refiled):
    plays = _two_point_capture(game_id).filter(pl.col("id").cast(pl.Int64).is_in([counted, refiled]))
    assert {int(r[0]): r[1] for r in plays.select("id", "two_point_attempt").iter_rows()} == {
        counted: True,
        refiled: False,
    }
