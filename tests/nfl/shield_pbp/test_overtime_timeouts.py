"""Overtime timeouts on the Shield path: two in a regular-season overtime, three per pair of postseason periods.

Real games (``tests/fixtures/nfl_shield``):

- ``2003_19_CAR_STL`` (double-overtime divisional round): STL calls three timeouts in the first overtime
  period.
- ``2025_20_BUF_DEN`` (divisional round): BUF calls a third timeout in overtime.

With a flat overtime cap of two, both games counted down to -1 timeouts remaining.
``2024_17_DEN_CIN`` is a regular-season overtime: its teams start overtime with two timeouts.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from sportsdataverse.nfl.shield_pbp.build import build_pbp

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "nfl_shield"
TO = ["home_timeouts_remaining", "away_timeouts_remaining", "posteam_timeouts_remaining", "defteam_timeouts_remaining"]


def _ot(game_id: str) -> pl.DataFrame:
    path = FIXTURES / f"{game_id}.json.gz"
    if not path.exists():
        pytest.skip(f"{game_id} fixture not present")
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        df = build_pbp(json.load(fh), game_id=game_id)
    return df.filter(pl.col("qtr") > 4).sort("play_seq")


@pytest.mark.parametrize("game_id", ["2003_19_CAR_STL", "2025_20_BUF_DEN"])
def test_postseason_overtime_counts_three_timeouts_and_never_goes_negative(game_id):
    ot = _ot(game_id)
    assert ot.height > 0 and (ot["season_type"] == "POST").all()
    assert ot.select(pl.min_horizontal(TO).min()).item() == 0  # a third timeout spends the last one
    first = ot.row(0, named=True)
    assert (first["home_timeouts_remaining"], first["away_timeouts_remaining"]) == (3, 3)


def test_stl_third_overtime_timeout_leaves_zero_not_minus_one():
    ot = _ot("2003_19_CAR_STL").filter(pl.col("qtr") == 5)
    # STL (home) spent all three in the first overtime period
    assert ot["home_timeouts_remaining"].min() == 0
    assert ot["home_timeouts_remaining"].to_list()[-1] == 0


def test_regular_season_overtime_starts_with_two():
    ot = _ot("2024_17_DEN_CIN")
    assert (ot["season_type"] == "REG").all()
    first = ot.row(0, named=True)
    assert (first["home_timeouts_remaining"], first["away_timeouts_remaining"]) == (2, 2)
    assert ot.select(pl.min_horizontal(TO).min()).item() >= 0


def test_postseason_overtime_periods_pair_like_a_half():
    # periods 5 and 6 share one allowance: STL's three first-period timeouts are still spent in period 6
    ot = _ot("2003_19_CAR_STL")
    second = ot.filter(pl.col("qtr") == 6)
    assert second.height > 0 and (second["home_timeouts_remaining"] == 0).all()
