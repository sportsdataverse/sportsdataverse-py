"""Release projections and ranking counterfactuals from independent half-season fits."""

import polars as pl
from polars.testing import assert_frame_equal

from tools.impact_minimums import DATA, report


def test_replay_candidate_eligibility():
    players = pl.read_parquet(DATA / "impact_samples.parquet")
    assert players.height == 1570
    results = report(players)
    assert_frame_equal(results, pl.read_csv(DATA / "impact_candidates.csv"), check_exact=True)
    assert results.height == 36
    year = results.filter(pl.col("season") == 2026)
    assert year.filter(pl.col("decision") == "review").height == 8
    assert year.filter(pl.col("decision") == "unsupported")["candidate"].null_count() == 8
    nba = year.filter(pl.col("league") == "nba")
    assert nba.filter(pl.col("metric") == "adj_rapm").select("candidate", "ranked", "removed").row(0) == (3300, 332, 6)
    wnba = year.filter(pl.col("league") == "wnba")
    assert wnba.filter(pl.col("metric") == "adj_rapm")["decision"].item() == "below half signal"
