"""Matching play categories on captured ESPN rows, including league-specific overtime."""

import polars as pl
import pytest

from sportsdataverse.cfb import CFBPlayProcess
from tests.cfb.test_cfb_whole_game_oracle import PATHS, _load
from tests.nfl._whole_game import run

pytestmark = [
    pytest.mark.whole_game,
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
]

# Columns in the processed frames on 04f8188095f7. Use the provider id, not
# row number, to distinguish multiple events at the same clock reading.
_COLUMNS = [
    "id",
    "period",
    "type.text",
    "pos_unit",
    "def_pos_unit",
    "sp",
    "play",
    "scrimmage_play",
    "change_of_pos_team",
    "fumble_lost",
    "fumble_recovered",
]


@pytest.mark.parametrize(
    ("league", "game_id", "expected"),
    [
        (
            "cfb",
            272870068,
            [
                (272870068155, 3, "Punt", "Punt Offense", "Punt Return", True, True, False, True, False, False),
                (
                    272870068199,
                    4,
                    "Fumble Recovery (Opponent)",
                    "Offense",
                    "Defense",
                    False,
                    True,
                    True,
                    True,
                    True,
                    False,
                ),
                (272870068238, 7, "Penalty", "Offense", "Defense", False, False, False, False, False, False),
                (
                    272870068241,
                    7,
                    "Field Goal Good",
                    "Field Goal Offense",
                    "Field Goal Defense",
                    True,
                    True,
                    False,
                    True,
                    False,
                    False,
                ),
                (
                    272870068253,
                    8,
                    "Two-Point Conversion Good",
                    "Offense",
                    "Defense",
                    False,
                    True,
                    True,
                    True,
                    False,
                    False,
                ),
                (
                    272870068260,
                    8,
                    "Two-Point Conversion Missed",
                    "Offense",
                    "Defense",
                    False,
                    True,
                    True,
                    False,
                    False,
                    False,
                ),
            ],
        ),
        (
            "nfl",
            321014021,
            [
                (
                    3210140210872,
                    1,
                    "Fumble Recovery (Own)",
                    "Offense",
                    "Defense",
                    False,
                    True,
                    True,
                    False,
                    False,
                    True,
                ),
                (
                    3210140210998,
                    1,
                    "Fumble Recovery (Opponent)",
                    "Offense",
                    "Defense",
                    False,
                    True,
                    True,
                    True,
                    True,
                    False,
                ),
                (
                    3210140214898,
                    5,
                    "Kickoff",
                    "Kickoff Return",
                    "Kickoff Defense",
                    True,
                    True,
                    False,
                    False,
                    False,
                    False,
                ),
                (3210140214980, 5, "Punt", "Punt Offense", "Punt Return", True, True, False, True, True, False),
                (3210140215052, 5, "Penalty", "Offense", "Defense", False, False, False, False, False, False),
                (
                    3210140215167,
                    5,
                    "Field Goal Good",
                    "Field Goal Offense",
                    "Field Goal Defense",
                    True,
                    True,
                    False,
                    True,
                    False,
                    False,
                ),
            ],
        ),
        (
            "nfl",
            250918004,
            [
                (
                    2509180043999,
                    4,
                    "Two-Point Conversion Good",
                    "Offense",
                    "Defense",
                    False,
                    True,
                    True,
                    True,
                    False,
                    False,
                )
            ],
        ),
    ],
)
def test_play_category_truth_table(league, game_id, expected):
    if league == "cfb":
        proc = CFBPlayProcess(gameId=game_id, join_participants=False)
        proc.espn_cfb_pbp(summary=_load(PATHS[game_id]))
        proc.run_processing_pipeline()
        plays = proc.plays_frame
    else:
        plays = run(game_id).plays
    rows = plays.filter(pl.col("id").is_in([row[0] for row in expected])).select(_COLUMNS)
    assert rows.rows() == expected
    assert rows.dtypes[5:] == [pl.Boolean] * 6
