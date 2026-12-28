"""Offline replay of both real split-half impact checks."""

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.impact_intervals import FIX, assess, defensive_roles, interval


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


def test_defensive_support_is_measured_within_each_season():
    pairs = pl.read_parquet(FIX / "impact_pairs.parquet")
    curves = pl.read_csv(FIX / "impact_refits.csv")
    seasons = assess(pairs, curves, defensive_seasons=True)
    pooled = assess(pairs, curves).filter(part="def")
    assert seasons.height == 2 * pooled.height
    for row in pooled.iter_rows(named=True):
        sample = seasons.filter(league=row["league"], metric=row["metric"], split=row["split"])
        assert set(sample["season"]) == {2025, 2026}
        assert sample["players"].sum() == row["pairs"]
        assert sample["players"].max() <= row["players"]
    assert seasons.filter(pl.col("players_needed") > 0).height > 0
    assert (seasons["lower"].is_null() == (seasons["players_needed"] > 0)).all()


def test_defensive_roles_leave_every_player_and_year_in_its_own_sample():
    pairs = pl.read_parquet(FIX / "defensive_pairs.parquet")
    curves = pl.read_csv(FIX / "impact_refits.csv")
    roles = defensive_roles(pairs, curves)
    assert_frame_equal(roles, pl.read_csv(FIX / "defensive_roles.csv"), rel_tol=0, abs_tol=1e-8)
    assert roles.height == 160 and pairs.height == 16032
    assert (roles["lower"].is_null() == (roles["players_needed"] > 0)).all()
    keys = ["league", "metric", "split", "season", "threshold"]
    overall = roles.filter(role="all").sort(keys)
    grouped = roles.filter(pl.col("role") != "all").group_by(keys).agg(pl.col("players").sum()).sort(keys)
    assert_frame_equal(grouped, overall.select(*keys, "players"))
    baseline = assess(pl.read_parquet(FIX / "impact_pairs.parquet"), curves, defensive_seasons=True)
    assert_frame_equal(
        overall.filter(~pl.col("partial")).select(*keys, "players"),
        baseline.select(*keys, "players").sort(keys),
    )
    partial = overall.filter(partial=True)
    assert set(partial["league"]) == {"nba"}
    assert set(partial["season"]) == {2027}
    assert sorted(partial["players"]) == [0, 0, 0, 0, 149, 167, 221, 237]


def test_historical_wnba_defense_cannot_qualify_a_holdout():
    pairs = pl.read_parquet(FIX / "wnba_history_pairs.parquet")
    curves = pl.read_csv(FIX / "impact_refits.csv")
    roles = defensive_roles(pairs, curves, wnba_history=True)
    assert_frame_equal(roles, pl.read_csv(FIX / "wnba_history_roles.csv"), rel_tol=0, abs_tol=1e-8)
    assert roles.height == 96 and pairs.height == 3656
    rapm = roles.filter(pl.col("metric").is_in(["d_rapm", "d_adj_rapm"]), role="all")
    assert rapm.filter(season=2021)["players"].to_list() == [0] * 4
    assert sorted(rapm.filter(pl.col("season") > 2021)["players"]) == [0, 0, 0, 0, 1, 1, 10, 10]
    assert rapm["lower"].null_count() == 12
    assert (rapm["players"] + rapm["players_needed"] == 30).all()
    with pytest.raises(ValueError, match="unique players"):
        defensive_roles(pairs, curves)
    with pytest.raises(ValueError, match="unique players"):
        defensive_roles(pl.read_parquet(FIX / "defensive_pairs.parquet"), curves, wnba_history=True)


def test_defensive_roles_reject_reuse_and_incomplete_periods():
    pairs = pl.read_parquet(FIX / "defensive_pairs.parquet")
    curves = pl.read_csv(FIX / "impact_refits.csv")
    with pytest.raises(ValueError, match="unique players"):
        defensive_roles(pl.concat([pairs, pairs.head(1)]), curves)
    with pytest.raises(ValueError, match="defensive period"):
        defensive_roles(pairs.filter((pl.col("season") != 2027) | (pl.col("split") != "seeded")), curves)
