"""Offline replay of both real split-half impact checks."""

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.impact_intervals import FIX, assess, interval


def test_observed_correlations_preserve_the_24_frozen_decisions():
    pairs = pl.read_parquet(FIX / "impact_pairs.parquet")
    curves = pl.read_csv(FIX / "impact_refits.csv")
    report = assess(pairs, curves)
    assert_frame_equal(report, pl.read_csv(FIX / "impact_intervals.csv"), rel_tol=0, abs_tol=1e-8)
    assert report.height == 48 and pairs.height == 36648
    assert report.filter(pl.col("candidate").is_null()).height == 16
    assert report.filter(pl.col("decision") == "below half signal").height == 6
    assert not report["all_lower"].null_count()
    missing = report.filter(pl.col("lower").is_null())
    assert set(missing["metric"]) == {"d_rapm", "d_adj_rapm"}
    assert set(missing["league"]) == {"wnba"}
    assert sorted(missing["players"]) == [14, 14, 16, 16]
    assert missing["candidate"].null_count() == 4


def test_player_clusters_are_resampled_together():
    pairs = pl.read_parquet(FIX / "impact_pairs.parquet")
    sample = pairs.filter(league="nba", metric="bpm", part="total", split="seeded")
    observed = interval(sample)
    assert observed["players"] < observed["pairs"]
    assert observed["r"] == pytest.approx(sample.select(pl.corr("refit_0", "refit_1")).item())
    assert interval(sample.reverse())["lower"] == pytest.approx(observed["lower"])


def test_impact_intervals_reject_duplicate_or_incomplete_players():
    pairs = pl.read_parquet(FIX / "impact_pairs.parquet")
    curves = pl.read_csv(FIX / "impact_refits.csv")
    with pytest.raises(ValueError, match="unique players"):
        assess(pl.concat([pairs, pairs.head(1)]), curves)
    with pytest.raises(ValueError, match="Missing split"):
        assess(pairs.filter(split="seeded"), curves)
