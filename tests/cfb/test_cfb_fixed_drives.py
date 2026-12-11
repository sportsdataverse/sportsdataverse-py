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


def test_every_overtime_period_opens_a_drive():
    """401677180 (Pitt-Toledo, six overtimes): college overtime has no kickoff, and the team with the ball last in a
    period is usually first in the next. Each overtime period opens a drive; none runs on from regulation."""
    plays = _plays(401677180).filter(pl.col("type.text") != "Timeout")
    # a drive may run across a quarter break in regulation; one that reaches overtime spans no other period
    periods = plays.group_by("fixed_drive").agg(pl.col("period.number").unique())
    reaching_ot = periods.filter(pl.col("period.number").list.max() > 4)
    assert reaching_ot.filter(pl.col("period.number").list.len() > 1).is_empty()
    assert plays["fixed_drive"].n_unique() == plays["drive.id"].n_unique()  # 37 and 37
    first = plays.with_columns(new_period=pl.col("period.number") != pl.col("period.number").shift(1))
    first = first.with_columns(new_drive=pl.col("fixed_drive") != pl.col("fixed_drive").shift(1))
    assert first.filter((pl.col("new_period") == True) & (pl.col("period.number") > 4))["new_drive"].all()


# 401628439's period steps back (an overtime touchdown ESPN labels period 2);
# tests/cfb/test_cfb_whole_game_oracle.py::test_period_monotonic_or_the_step_back_warns asserts the warning.
@pytest.mark.filterwarnings(r"ignore:CFB game 401628439. the period steps back:sportsdataverse.errors.PlayOrderWarning")
def test_a_failed_two_point_try_is_no_first_down():
    """401628439 (2024, eight overtimes): "Two-Point Conversion failed" rows have no distance; none ends a series
    as a first down."""
    plays = _plays(401628439)
    failed = plays.filter(pl.col("text").str.contains("(?i)two-point conversion failed"))
    assert failed.height > 0
    assert failed.filter(pl.col("series_result") == "First down").is_empty()
