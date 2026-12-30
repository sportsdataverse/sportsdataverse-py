"""The bundled college punt table and its fitter, on the punts of two real 2026 games (tests/cfb/fixtures/README.md)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_fourth_down import punt_distribution
from tools.fit_cfb_punt_distribution import YARDS_TO_GOAL, by_game_se, crps, fit, next_spots

FIXTURE = Path(__file__).parent / "fixtures" / "punts_2026_two_games.parquet"
COLORADO_FLORIDA, OKLAHOMA_TEXAS = 401856672, 401856717


@pytest.fixture(scope="module")
def punts() -> pl.DataFrame:
    return next_spots(pl.read_parquet(FIXTURE))


def test_the_next_spot_is_where_the_other_team_snapped_it(punts):
    # read against the play text: 12 and 17 punts
    ends = {g: d["yards_to_goal_end"].to_list() for (g,), d in punts.group_by("game_id", maintain_order=True)}
    # a touchback; two return touchdowns; a 58-yard return with a flag (listed twice by ESPN); a touchback and a flag;
    # a muff the kicking team kept (null); fair catches
    assert ends[COLORADO_FLORIDA] == [20, 100, 100, 15, 15, 56, 15, 35, None, 20, 37, 12]
    # a punt blocked and run in (100); the last punt of the half has no next snap (null)
    assert ends[OKLAHOMA_TEXAS] == [43, 11, 36, 11, 59, 28, 21, 14, 100, 13, 20, 9, 53, None, 23, 27, 24]


def test_a_punt_the_kicking_team_recovers_and_scores_on_is_not_a_return_touchdown():
    # 401110867 in 2019: Georgia punts from the 51, the returner fumbles and Georgia runs it in
    spots = next_spots(pl.read_parquet(FIXTURE.with_name("punts_2019_kicking_team_touchdown.parquet")))
    assert spots.height == 17
    assert spots.filter(pl.col("yards_to_goal") == 51)["yards_to_goal_end"].to_list() == [None]
    assert 100 not in spots["yards_to_goal_end"].to_list()


def test_a_fit_keeps_the_touchback_pile_and_covers_every_yard_line(punts):
    table = fit(punts)
    assert table["yards_to_goal"].unique().sort().to_list() == list(YARDS_TO_GOAL)
    totals = table.group_by("yards_to_goal").agg(pl.col("pct").sum())["pct"]
    np.testing.assert_allclose(totals.to_numpy(), 1.0)
    assert set(table["yards_to_goal_end"]) == set(punts["yards_to_goal_end"].drop_nulls())  # no spot is invented


def test_crps_is_zero_for_a_sure_right_table_and_the_miss_for_a_sure_wrong_one():
    table = pl.DataFrame({"yards_to_goal": [50, 60], "yards_to_goal_end": [20, 20], "pct": [1.0, 1.0]})
    real = pl.DataFrame({"yards_to_goal": [50, 60], "yards_to_goal_end": [20, 27]})
    score, bias = crps(table, real)
    assert score.tolist() == [0.0, 7.0] and bias.tolist() == [0.0, -7.0]
    # two games of two plays that agree inside a game: twice the variance of four single plays
    d = np.array([1.0, 1.0, -1.0, -1.0])
    assert by_game_se(d, np.array([1, 1, 2, 2])) == pytest.approx(np.sqrt(2) * by_game_se(d, np.arange(4)))


def test_the_bundled_table_puts_touchbacks_at_the_20():
    t = punt_distribution
    assert t.schema == {"yards_to_goal": pl.Int64, "yards_to_goal_end": pl.Int64, "pct": pl.Float64}
    assert t["yards_to_goal"].unique().sort().to_list() == list(YARDS_TO_GOAL)
    np.testing.assert_allclose(t.group_by("yards_to_goal").agg(pl.col("pct").sum())["pct"].to_numpy(), 1.0)
    at40 = dict(t.filter(pl.col("yards_to_goal") == 40).select("yards_to_goal_end", "pct").iter_rows())
    # 24.1% of 336 punts from the 38 to 42 in 2026, which the fit never saw; the older table said 6.5%
    assert at40[20] == pytest.approx(0.241, abs=0.01)
    assert at40[20] > 5 * at40.get(25, 0.0)
