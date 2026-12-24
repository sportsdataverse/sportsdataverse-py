"""Regression checks on the frozen CFB producer and pre-stamp consumer captures."""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_ratings_stage import _holdout_deltas, check_asset

FIX = Path(__file__).parents[1] / "fixtures"


def test_stage_requires_the_published_team_week_keys_and_finite_values():
    weekly = pl.read_parquet(FIX / "cfb_ratings_review/ratings.parquet").filter(pl.col("season") == 2024)
    original = pl.read_parquet(FIX / "cfb_prediction/ratings_weekly_2024.parquet")
    assert check_asset(weekly.reverse(), original, 2024, weekly=True) == "adj-epa-margin-2026-11-25"
    with pytest.raises(ValueError, match="published keys"):
        check_asset(weekly.slice(1), original, 2024, weekly=True)
    with pytest.raises(ValueError, match="finite"):
        check_asset(weekly.with_columns(adj_net=pl.lit(float("nan"))), original, 2024, weekly=True)


def test_stage_checks_both_sides_against_the_previous_week():
    games = pl.read_parquet(FIX / "cfb_ratings_review/identified.parquet")
    weekly = pl.read_parquet(FIX / "cfb_ratings_review/ratings.parquet").filter(pl.col("season") == 2025)
    assert _holdout_deltas(games, weekly) == {"games": 607, "changed_games": 0, "max_abs_change": 0}
    with pytest.raises(ValueError, match="preceding-week"):
        _holdout_deltas(games, weekly.filter(pl.col("through_week") != 5))
    other = weekly.with_columns(adj_net=pl.col("adj_net").reverse())
    assert _holdout_deltas(games, other)["changed_games"] > 0
