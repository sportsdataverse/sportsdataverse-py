"""NFL ``qb_epa`` re-spots only a catch the receiver fumbled AWAY (nflfastR's ``fumble_lost``)."""

import polars as pl
import pytest

from tests.nfl._whole_game import run

pytestmark = pytest.mark.whole_game


def test_a_catch_fumbled_and_recovered_by_the_offense_keeps_qb_epa_equal_to_epa():
    # 400791508: "S.Bradford pass short left to B.Celek to WAS 23 ... FUMBLES ...", the Eagles recover (main re-spotted
    # it: qb_epa 1.1346 against EPA 1.1265)
    row = run(400791508).plays.filter(pl.col("id").cast(pl.Int64) == 4007915081643).row(0, named=True)
    assert (row["completion"], row["fumble_lost"]) == (True, False)
    assert row["qb_epa"] == row["EPA"]


def test_a_catch_fumbled_away_is_re_spotted():
    # 291115014: "D.Brees pass short right to M.Colston to SL 1 for 8 yards (O.Atogwe). FUMBLES ...", Rams recover
    row = run(291115014).plays.filter(pl.col("id").cast(pl.Int64) == 2911150142375).row(0, named=True)
    assert row["fumble_lost"] is True
    assert row["qb_epa"] > row["EPA"]
