"""nflfastR's out-of-bounds and replay flags on the ESPN play frame.

The flags themselves are oracle-tested against nflverse in ``shield_pbp/test_nflverse_columns.py``
(``_add_desc_flags`` on the GSIS description). This checks that ``NFLPlayProcess.plays_frame``
publishes them on ESPN's text, one capture per era (2009, 2015, 2025): with their dtypes, row for
row, and with reviews of both outcomes in the set.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.nfl.shield_pbp.description import _add_desc_flags
from tests.nfl._whole_game import run

pytestmark = [pytest.mark.whole_game, pytest.mark.xdist_group("nfl_whole_game")]

_GAMES = (291018018, 400791493, 401772726)
_FLAGS = {"out_of_bounds": pl.Int8, "replay_or_challenge": pl.Int8, "replay_or_challenge_result": pl.String}


@pytest.mark.parametrize("game_id", _GAMES)
def test_plays_frame_carries_the_nflfastr_flags(game_id):
    plays = run(game_id).plays
    assert {c: plays.schema[c] for c in _FLAGS} == _FLAGS
    want = _add_desc_flags(plays.select(pl.col("text").alias("desc"))).select(
        pl.col(c).cast(t) for c, t in _FLAGS.items()
    )
    assert plays.select(*_FLAGS).equals(want)


def test_flags_fire_and_a_kick_out_of_bounds_is_not_a_ball_carrier():
    plays = pl.concat([run(g).plays.select("text", *_FLAGS) for g in _GAMES])
    results = set(plays["replay_or_challenge_result"].drop_nulls())
    assert {"reversed", "upheld"} <= results
    assert plays["out_of_bounds"].sum() > 0
    # nflfastR's out of bounds is a ball carrier's ("ran ob" / "pushed ob"), never a punt's
    punt_oob = plays.filter(pl.col("text").str.contains(r"punts .* out of bounds"))
    assert punt_oob.height > 0
    assert punt_oob["out_of_bounds"].sum() == 0
