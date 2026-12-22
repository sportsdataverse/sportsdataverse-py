"""Accuracy gates: NBA and WNBA team ratings against ESPN's published Basketball Power Index.

ESPN computed its 2018 to 2020 tables in October 2020, and they follow opponent-adjusted
regular-season results almost exactly, so they check the level of our ratings in points, not
only the order. From 2022 on BPI follows results less closely (correlation 0.84 to 0.97), so
those NBA seasons are not gated here. Fixtures and sources: ``tests/fixtures/power_index/README.md``.

Floors are the values observed on 2026-12-22 rounded to the safe side. Never lower one.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import RatingsConvergenceWarning

_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
_INDEX = _FIXTURES / "power_index"


def _against_bpi(ratings: pl.DataFrame, index: pl.DataFrame) -> dict[str, float]:
    """Correlations with BPI and its two parts, and the mean error in points before and after the adjustment."""
    ours = ratings.with_columns(pl.col("team_id").cast(pl.Int64), raw=pl.col("raw_off_rtg") - pl.col("raw_def_rtg"))
    assert ours.schema["team_id"] == index.schema["team_id"]
    j = ours.join(index, on="team_id", how="inner")
    assert j.height == index.height  # every league team matched
    row = j.select(
        net=pl.corr("adj_net_rtg", "bpi"),
        offense=pl.corr("adj_off_rtg", "bpioffense"),
        defense=-pl.corr("adj_def_rtg", "bpidefense"),
        error=(pl.col("adj_net_rtg") - pl.col("bpi")).abs().mean(),
        raw_error=(pl.col("raw") - pl.col("bpi")).abs().mean(),
    )
    return row.row(0, named=True)


@pytest.mark.parametrize("season", [2018, 2019, 2020])
def test_nba_ratings_match_bpi_in_points(monkeypatch: pytest.MonkeyPatch, season: int) -> None:
    """Observed 2018 / 2019 / 2020, 30 teams: net correlation 0.9907 / 0.9939 / 0.9900, offense
    0.9926 / 0.9904 / 0.9849, defense 0.9830 / 0.9889 / 0.9901, mean error 0.465 / 0.464 / 0.549
    points. Without the opponent adjustment the error is 0.531 / 0.553 / 0.718, so the adjustment
    has to bring every season closer to BPI.
    """
    results = pl.read_parquet(_INDEX / "nba_results.parquet").filter(pl.col("season") == season)
    box = pl.read_parquet(_INDEX / "nba_team_box.parquet").filter(pl.col("season") == season).drop("season")
    index = pl.read_parquet(_INDEX / "nba_team_power_index.parquet").filter(pl.col("season") == season)
    # the package exports a function under the module's own name, so reach the module by its path
    mod = importlib.import_module("sportsdataverse.nba.nba_team_ratings")
    monkeypatch.setattr(mod, "load_nba_schedule", lambda seasons: results)
    monkeypatch.setattr(mod, "load_nba_team_boxscore", lambda seasons: box)

    # the four All-Star weekend sides only play each other and never settle; the 30 league teams do
    with pytest.warns(RatingsConvergenceWarning, match=r"for 4 of 34 teams"):
        ratings = mod.nba_team_ratings(season, league_id="00")
    seen = _against_bpi(ratings, index)

    assert index.height == 30
    assert seen["net"] >= 0.989, seen
    assert seen["offense"] >= 0.984, seen
    assert seen["defense"] >= 0.982, seen
    assert seen["error"] <= 0.55, seen
    assert seen["error"] < seen["raw_error"], seen


def test_wnba_ratings_match_bpi_2024(monkeypatch: pytest.MonkeyPatch) -> None:
    """Observed 2024, 12 teams: net 0.9759, offense 0.9697, defense 0.9869, mean error 2.152 points
    (2.445 without the opponent adjustment). WNBA BPI sits closer to zero than results do, so the
    error is not held to a level, only to improve.
    """
    results = pl.read_parquet(_FIXTURES / "nba_prediction" / "wnba_results_2024.parquet")
    box = pl.read_parquet(_FIXTURES / "nba_prediction" / "wnba_team_box_2024.parquet")
    index = pl.read_parquet(_INDEX / "wnba_team_power_index.parquet")
    loaders = importlib.import_module("sportsdataverse.wnba.wnba_loaders")
    monkeypatch.setattr(loaders, "load_wnba_schedule", lambda seasons: results)
    monkeypatch.setattr(loaders, "load_wnba_team_boxscore", lambda seasons: box)
    mod = importlib.import_module("sportsdataverse.nba.nba_team_ratings")

    with pytest.warns(RatingsConvergenceWarning, match=r"for 2 of 14 teams"):
        ratings = mod.nba_team_ratings(2024, league_id="10")
    seen = _against_bpi(ratings, index)

    assert index.height == 12
    assert seen["net"] >= 0.97, seen
    assert seen["offense"] >= 0.96, seen
    assert seen["defense"] >= 0.98, seen
    assert seen["error"] < seen["raw_error"], seen
