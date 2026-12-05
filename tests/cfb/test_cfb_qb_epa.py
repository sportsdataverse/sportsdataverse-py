"""nflfastR's ``qb_epa`` on the CFB play frame: ``EPA`` without a receiver's lost fumble after the catch."""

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

# game -> (the lost catch's play id, its qb_epa): the bundled EP model's value of the re-spotted state minus
# EP_start, so a refit of ep_model moves these and they are re-read then.
_LOST_CATCH = {
    # 1st & 10 at the 59, "for 16 yards to the AUB43 fumbled": the catch's 16, not ESPN's statYardage 23
    401752746: (401752746577, 1.117473),
    # 2nd & 2 at the 59, "for 26 yards, fumbled": a first down at the 33
    252600087: (252600087237, 1.383203),
    # a 4-yard loss: 2nd & 14
    401856682: (40185668214, -1.473064),
    # "pass complete to Dante Love, fumbled" names no gain: ESPN's statYardage (2)
    282640084: (282640084072, -0.613070),
}


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(PATHS[game_id]))
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize("game_id", list(_LOST_CATCH))
def test_qb_epa_is_epa_except_the_lost_catch(game_id):
    plays = _plays(game_id)
    play_id, expected = _LOST_CATCH[game_id]
    assert plays.schema["qb_epa"] == pl.Float64
    assert plays["qb_epa"].null_count() == plays["EPA"].null_count()
    differ = plays.filter(pl.col("qb_epa").ne_missing(pl.col("EPA")))
    assert differ["id"].cast(pl.Int64).to_list() == [play_id]
    row = differ.row(0, named=True)
    assert row["qb_epa"] == pytest.approx(expected, abs=1e-5)
    assert row["qb_epa"] > row["EPA"]
