"""``rating_penalty`` on two consecutive published seasons of plain RAPM, weighted by possessions."""

from importlib import import_module
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_rapm import RAPM_PENALTY

darko = import_module("sportsdataverse.nba.nba_darko")
FIXTURES = Path(__file__).parents[1] / "fixtures"
# RAPM_PENALTY is per possession on one end; the panel's weight counts both ends.
PENALTY = 2 * RAPM_PENALTY["00"]


NO_AGING = darko.AgingCurve()


@pytest.fixture(scope="module")
def frames():
    files = (
        "bb_player_impact/nba_player_impact_2025.parquet",
        "bb_impact_ranks/nba_player_impact_2026_regular_season.parquet",
    )
    panel = pl.concat(
        [
            pl.read_parquet(FIXTURES / path)
            .filter(pl.col("season_type") == "Regular Season")
            .select("player_id", "season", rating="rapm", weight=pl.col("off_poss") + pl.col("def_poss"))
            for path in files
        ]
    ).drop_nulls()
    # The roster fixture gives an age to a few of these players only, so the tests use NO_AGING and one age.
    return panel, panel.select("player_id", "season", age=pl.lit(25.0))


def _two_seasons(panel):
    return panel.filter(pl.len().over("player_id") == 2)


def test_possession_weighted_ratings_no_longer_come_back_unchanged(frames):
    panel, ages = frames
    last = _two_seasons(panel).filter(pl.col("season") == 2026)
    assert last.height > 400

    def moved(**kw):
        out = darko.nba_darko(panel, ages, aging_curve=NO_AGING, **kw).join(last, on="player_id")
        assert out.height == last.height
        return (out["filtered_skill"] - out["rating"]).abs(), out["projected_sd"]

    before, _ = moved()
    after, sd = moved(rating_penalty=PENALTY)
    # Without the penalty the filter hands back the last season's rating. With it the season before counts.
    assert before.quantile(0.95) < 0.05
    assert after.mean() > 0.2
    assert 0 < sd.min() and sd.max() < 5


def test_one_season_gives_back_the_ridge_rating(frames):
    """After one season the ridge prior and that season's rating say the same thing."""
    panel, ages = frames
    single = panel.filter(pl.len().over("player_id") == 1)
    assert single.height > 100
    out = darko.nba_darko(panel, ages, aging_curve=NO_AGING, rating_penalty=PENALTY).join(single, on="player_id")
    np.testing.assert_allclose(out["filtered_skill"], out["rating"], atol=1e-9)


def test_two_seasons_without_change_equal_one_ridge_fit_on_both(frames):
    """With no aging and no process variance, the filter is one ridge fit on the pooled possessions."""
    panel, ages = frames
    pairs = _two_seasons(panel)
    out = darko.nba_darko(pairs, ages, aging_curve=NO_AGING, process_var=0.0, obs_base=4e4, rating_penalty=PENALTY)
    pooled = pairs.group_by("player_id").agg(
        pooled=((pl.col("weight") + PENALTY) * pl.col("rating")).sum() / (pl.col("weight").sum() + PENALTY)
    )
    both = out.join(pooled, on="player_id")
    assert both.height > 400
    np.testing.assert_allclose(both["filtered_skill"], both["pooled"], atol=1e-9)


def test_forecast_accuracy_takes_the_penalty(frames):
    """From one season the forecast is that season's rating, which is also the baseline."""
    panel, ages = frames
    result = darko.darko_forecast_accuracy(panel, ages, aging_curve=NO_AGING, rating_penalty=PENALTY, min_history=0)
    assert result.n_forecasts == _two_seasons(panel).height // 2
    assert result.forecast_rmse == pytest.approx(result.baseline_rmse)


@pytest.mark.parametrize("bad", [0, -1.0, float("nan"), float("inf")])
def test_rejects_a_penalty_that_is_not_positive(frames, bad):
    panel, ages = frames
    for fn in (darko.nba_darko, darko.darko_forecast_accuracy):
        with pytest.raises(ValueError, match="rating_penalty must be a positive number"):
            fn(panel, ages, rating_penalty=bad)


def test_the_penalty_needs_weights(frames):
    panel, ages = frames
    with pytest.raises(ValueError, match="'weight' column"):
        darko.nba_darko(panel.drop("weight"), ages, rating_penalty=PENALTY)
