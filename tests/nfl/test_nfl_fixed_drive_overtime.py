"""NFL overtime is its own half for ``fixed_drive`` (nflfastR's ``game_half`` "Overtime").

On the 2021-22 ESPN games where the team with the last regulation snap receives the overtime kickoff, nflverse's
``fixed_drive`` mismatches fell from 37 / 15 / 29 / 17 / 18 rows to 1 / 0 / 1 / 0 / 0 (2021_03_MIA_LV, 2021_06_DAL_NE,
2021_09_MIN_BAL, 2022_10_DAL_GB, 2022_02_ARI_LV). The capture here (401547449, which goes to overtime) has that
situation set on its first overtime row.
"""

import polars as pl
import pytest

from sportsdataverse.football.fixed_drives import add_fixed_drives_series
from tests.nfl._whole_game import run

pytestmark = pytest.mark.whole_game

_OUT = ("fixed_drive", "fixed_drive_result", "series", "series_success", "series_result")


def _boundary(ot_own_half: bool) -> tuple[int, int]:
    plays = run(401547449).plays.drop(list(_OUT)).with_row_index("_r")
    real = plays.filter(pl.col("type.text") != "Timeout")
    last_reg = real.filter(pl.col("period.number") <= 4).tail(1)
    first_ot = real.filter(pl.col("period.number") > 4).head(1)
    team = last_reg["pos_team"][0]
    plays = plays.with_columns(
        pos_team=pl.when(pl.col("_r") == first_ot["_r"][0]).then(pl.lit(team)).otherwise(pl.col("pos_team"))
    )
    out = add_fixed_drives_series(plays.drop("_r"), ot_own_half=ot_own_half).with_row_index("_r")
    pick = out.filter(pl.col("_r").is_in([last_reg["_r"][0], first_ot["_r"][0]])).sort("_r")["fixed_drive"].to_list()
    return pick[0], pick[1]


def test_overtime_opens_a_drive_even_for_the_team_with_the_last_regulation_snap():
    last, first = _boundary(ot_own_half=True)
    assert first == last + 1


def test_without_the_option_the_drive_runs_on():
    last, first = _boundary(ot_own_half=False)
    assert first == last
