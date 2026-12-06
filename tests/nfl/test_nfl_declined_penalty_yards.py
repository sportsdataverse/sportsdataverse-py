"""NFL ``yds_penalty``: a declined / offsetting foul moves no yards unless another foul on the play is enforced."""

from __future__ import annotations

import polars as pl
import pytest

from tests.nfl._whole_game import run

pytestmark = [pytest.mark.whole_game, pytest.mark.xdist_group("nfl_whole_game")]

# (game, a phrase of the play's text, its yds_penalty)
CASES = (
    (400951721, "Face Mask (15 Yards), declined.", 0),  # nothing else on the play
    (400791567, "Kelce to PHI 5 for no gain (K.Short). Penalty on PHI-M.Tobin, Offensive Holding, declined.", 0),
    (401030824, "Illegal Formation, offsetting, enforced at LAC 37", 0),  # offsetting fouls replay the down
    (401220341, "Offensive Holding, 10 yards, enforced at BUF 22", 10),  # the declined offside's partner is enforced
    (401547449, "Unnecessary Roughness, 15 yards, enforced at LA 34", 15),
)


@pytest.mark.parametrize(("game_id", "phrase", "yards"), CASES)
def test_declined_and_offsetting_fouls_move_only_the_enforced_yards(game_id, phrase, yards):
    play = run(game_id).plays.filter(pl.col("text").str.contains(phrase, literal=True))
    assert play.height == 1
    assert (play["penalty_declined"] | play["penalty_offset"]).item() is True
    assert play["yds_penalty"].item() == yards
