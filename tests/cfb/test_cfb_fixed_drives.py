"""nflfastR's ``fixed_drive`` / ``series`` on the CFB play frame, from the shared ``football.fixed_drives``."""

from functools import lru_cache

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tests.cfb.test_cfb_whole_game_oracle import PATHS, _load

pytestmark = [
    pytest.mark.whole_game,
    pytest.mark.filterwarnings(
        r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
    ),
]

_COLS = ("fixed_drive", "fixed_drive_result", "series", "series_success", "series_result")


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(PATHS[game_id]))
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize("game_id", [400547866, 401752946])
def test_regulation_drives_group_plays_as_espns_drives_do(game_id):
    """In regulation, two consecutive scrimmage plays share a fixed drive exactly when they share ESPN's drive."""
    plays = _plays(game_id)
    assert all(plays[c].null_count() == 0 for c in ("fixed_drive", "series"))
    sc = plays.filter((pl.col("scrimmage_play") == True) & (pl.col("period.number") <= 4))
    pairs = sc.select(
        espn=pl.col("drive.id") == pl.col("drive.id").shift(1),
        fixed=pl.col("fixed_drive") == pl.col("fixed_drive").shift(1),
    ).drop_nulls()
    assert pairs.filter(pl.col("espn") != pl.col("fixed")).is_empty()


def test_overtime_possessions_are_separate_drives():
    """252600087 (2005): ESPN files both overtime possessions under one drive id; nflfastR's rule splits them."""
    ot = _plays(252600087).filter((pl.col("period.number") == 5) & (pl.col("scrimmage_play") == True))
    assert ot["drive.id"].n_unique() == 1
    assert ot["fixed_drive"].n_unique() == 2
    assert set(_COLS) <= set(_plays(252600087).columns)
