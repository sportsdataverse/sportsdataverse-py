"""A blocked field goal counts in the team special-teams box whether or not the text names the blocker."""

from functools import lru_cache

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tests.cfb.test_cfb_whole_game_oracle import PATHS, _load

# These captures have no market spread, so processing warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = [
    pytest.mark.whole_game,
    pytest.mark.filterwarnings(
        r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
    ),
]

# game -> (kicking team, blocking team, a blocker named in the text)
_BLOCKED_FG = {
    # 2014 TEX at the BAY: "Terrell Burt 62 Yd Return of Blocked Field Goal (Chris Callahan Kick)": no blocker named
    400547865: (251, 239, False),
    # "James Hairston 48 Yard Field Goal Missed", typed Blocked Field Goal: no blocker named
    400548023: (242, 245, False),
    # "Josh Lambert 47 yd FG BLOCKED blocked by T.J. Semke ...": named
    400547866: (277, 2305, True),
    # 2004-13 types the block "Field Goal Missed": "Jared McLaughlin 47 yard field goal BLOCKED."
    252460252: (252, 103, False),
}


@lru_cache(maxsize=None)
def _box(game_id: int) -> dict:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(PATHS[game_id]))
    return proc.run_processing_pipeline()["advBoxScore"]


@pytest.mark.parametrize("game_id", list(_BLOCKED_FG))
def test_blocked_field_goal_counts_for_both_teams(game_id):
    kicking, blocking, named = _BLOCKED_FG[game_id]
    team = {r["pos_team"]: r for r in _box(game_id)["st_team"]}
    assert (team[kicking]["fgs_blocked"], team[kicking]["fg_blocks_by"]) == (1, 0)
    assert (team[blocking]["fgs_blocked"], team[blocking]["fg_blocks_by"]) == (0, 1)
    # a player row only where the text names him
    assert len(_box(game_id)["st_blocks"]) == int(named)


@pytest.mark.parametrize(
    ("text", "made"),
    [
        # 312810024 013 (2011), typed "Field Goal Good"
        ("Will Oliver 29 yard field goal BLOCKED, Max Bergen for 75 yards, to the Colo 0 for a TOUCHDOWN.", False),
        # 400547866: a made kick
        ("Josh Lambert 47 yd FG GOOD", True),
    ],
)
def test_a_block_espn_types_good_is_not_made(text, made):
    from sportsdataverse.cfb.cfb_pbp import _fg_made
    import polars as pl

    frame = pl.DataFrame({"type.text": ["Field Goal Good"], "text": [text]})
    assert frame.select(_fg_made())[0, 0] is made


def test_a_field_goal_a_penalty_wiped_out_is_no_attempt_and_no_scrimmage_play():
    """401760419 270: "J.McFadden field goal attempt from 29 yards GOOD ..., NO PLAY", typed Field Goal Good."""
    import polars as pl

    from tests.cfb.test_cfb_text_features import _processed

    row = _processed("summary_401760419.json").filter(pl.col("id").cast(pl.Int64) == 401760419270).row(0, named=True)
    assert (row["fg_attempt"], row["fg_made"], row["scrimmage_play"]) == (False, False, False)
