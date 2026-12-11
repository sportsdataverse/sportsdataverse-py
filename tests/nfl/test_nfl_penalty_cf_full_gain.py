"""The NFL penalty counterfactual prices a flag as the play it took away: the run's full gain, not the official
credit to the spot of the foul (``__credit_to_spot_of_foul``)."""

import polars as pl
import pytest

from tests.nfl._whole_game import run

pytestmark = pytest.mark.whole_game


@pytest.mark.parametrize(
    ("game_id", "play_id", "credited", "cf_spot"),
    [
        # "R.Freeman left end to LAC 48 for 4 yards ... Offensive Holding, 10 yards, enforced at DEN 49": credited 1 to
        # the spot, but the counterfactual stands at the end of the 4-yard run (52 - 4 = 48)
        (401030824, 4010308242356, 1, 48),
        # "C.Carson right guard to SEA 23 for 7 yards ... enforced at SEA 23": enforced at the end, nothing moves
        (400951676, 4009516761234, 7, 77),
    ],
)
def test_counterfactual_reads_the_full_gain(game_id, play_id, credited, cf_spot):
    row = run(game_id).plays.filter(pl.col("id").cast(pl.Int64) == play_id).row(0, named=True)
    assert (row["yds_rushed"], row["penalty_cf_yardsToEndzone"]) == (credited, cf_spot)
    assert "_yds_rushed_play" not in run(game_id).plays.columns
