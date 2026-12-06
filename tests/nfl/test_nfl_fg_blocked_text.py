"""``field_goal_result`` reads a blocked field goal from the play text, as well as from ESPN's play type."""

import polars as pl
import pytest

from tests.nfl._whole_game import run

pytestmark = pytest.mark.whole_game

# game -> (play id, field_goal_result)
_PINNED = {
    # ESPN files it as "Field Goal Missed": "J.Feely 28 yard field goal is BLOCKED (S.Brown)"
    331124022: (3311240220632, "blocked"),
    # "C.McLaughlin 29 yard field goal is BLOCKED (G.Rousseau) ... PENALTY on BUF-A.Anderson, Defensive Holding
    # ... - No Play.": a kick the penalty wiped out has no result, as in nflverse
    401772776: (4017727762163, None),
}


@pytest.mark.parametrize("game_id", list(_PINNED))
def test_field_goal_result_reads_the_block_from_the_text(game_id):
    play_id, expected = _PINNED[game_id]
    plays = run(game_id).plays.filter(pl.col("id").cast(pl.Int64) == play_id)
    assert plays["field_goal_result"].to_list() == [expected]
    # a kick a penalty wiped out is no attempt either, as nflverse's field_goal_attempt
    assert plays["fg_attempt"].to_list() == [expected is not None]
