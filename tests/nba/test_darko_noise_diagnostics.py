"""Noise estimates on consecutive published impact tables, joined to real roster ages."""

from importlib import import_module
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

darko = import_module("sportsdataverse.nba.nba_darko")
FIXTURES = Path(__file__).parents[1] / "fixtures"


@pytest.fixture(scope="module")
def ratings():
    roster = pl.read_parquet(FIXTURES / "basketball_release_ids/nba_stats_rosters_2026.parquet")
    files = (
        "bb_player_impact/nba_player_impact_2025.parquet",
        "bb_impact_ranks/nba_player_impact_2026_regular_season.parquet",
    )
    records = pl.concat(
        [
            pl.read_parquet(FIXTURES / path)
            .filter(pl.col("season_type") == "Regular Season")
            .select("player_id", "season", "rapm", "d_rapm")
            for path in files
        ]
    )
    # Ages as of the 2026 roster year, offset one year for the prior season.
    return (
        records.join(roster.select("player_id", "age").unique(), on="player_id", validate="m:1")
        .with_columns(age=pl.col("age") + pl.col("season") - 2026)
        .drop_nulls()
        .filter(pl.col("season").n_unique().over("player_id") == 2)
        .sort("player_id", "season")
    )


def _fit(ratings, metric="rapm"):
    panel = ratings.select("player_id", "season", rating=metric)
    ages = ratings.select("player_id", "season", "age")
    return darko._fit_noise_params(panel, ages, darko.fit_aging_curve(panel, ages))


@pytest.mark.parametrize("metric,rho", [("rapm", 0.6197455407170263), ("d_rapm", 0.3526597286955945)])
def test_fit_and_moment_floor_survive_numerical_failure(ratings, metric, rho, monkeypatch, caplog):
    assert ratings.height == 64
    estimate = _fit(ratings, metric)
    q, observation = estimate
    assert np.all(np.isfinite(estimate))
    # On both captured panels the moment floor dominates the MLE.
    assert 0 < observation < 1.0
    assert q / observation == pytest.approx((1 - rho) / rho)
    assert not [r for r in caplog.records if r.name == darko.__name__]

    def numeric_failure(*args, **kwargs):
        raise FloatingPointError("private solver details")

    monkeypatch.setattr(darko, "minimize", numeric_failure)
    assert _fit(ratings, metric) == pytest.approx(((1 - rho) / rho, 1.0))
    assert caplog.messages == ["DARKO using default noise parameters after FloatingPointError"]


@pytest.mark.parametrize(
    "success,x,reason",
    [
        (False, None, "non-convergence"),
        (True, [np.nan, 0], "non-finite log estimate"),
        (True, [1000.0, 0], "non-finite variance"),
    ],
)
def test_optimizer_status_is_visible_without_fit_inputs(ratings, success, x, reason, monkeypatch, caplog):
    monkeypatch.setattr(darko, "minimize", lambda *a, **kw: SimpleNamespace(success=success, x=x))
    assert _fit(ratings)[1] == 1.0
    assert len(caplog.messages) == 1 and caplog.messages[0].endswith(reason)


def test_unexpected_errors_propagate(ratings, monkeypatch):
    def broken_likelihood(*args, **kwargs):
        raise TypeError("invalid argument")

    monkeypatch.setattr(darko, "_neg_loglik", broken_likelihood)
    with pytest.raises(TypeError, match="invalid argument"):
        _fit(ratings)
