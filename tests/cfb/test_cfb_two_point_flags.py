"""nflfastR's ``two_point_attempt`` / ``two_point_pass`` / ``two_point_rush`` on the CFB play frame.

Each row below was read by hand from the capture's text: the try on its own row or folded into its touchdown,
counted once, and a kick the defence returned for two is not a two-point try.
"""

from functools import lru_cache

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tests.cfb.test_cfb_whole_game_oracle import PATHS, _load

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it (PlayOrderWarning: see the oracle module).
pytestmark = [
    pytest.mark.whole_game,
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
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
    assert plays.filter(pl.col("two_point_pass") & pl.col("two_point_rush")).is_empty()
    assert plays.filter((pl.col("two_point_pass") | pl.col("two_point_rush")) & ~pl.col("two_point_attempt")).is_empty()
