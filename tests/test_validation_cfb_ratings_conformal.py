"""ACC-2026-0201 T1.2: the ranges on ``cfb_ratings`` re-scored offline from the committed inputs.

``tests/fixtures/conformal`` holds the study's real inputs and the coverage table they gave (README there). The pinned
misses are the result as observed on 2026-12-22: neither range met the lines fixed beforehand in
``tools/validation/specs/2026-12-22-stabilization-and-conformal-prereg.md``. Do not move a tolerance to change that.
"""

from __future__ import annotations

import math

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.validation import cfb_ratings_conformal as study

COMMITTED = pl.read_csv(study.FIXTURE / "cfb_ratings_coverage.csv", schema_overrides={"n": pl.UInt32, "part": pl.Utf8})


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return pl.read_parquet(study.FIXTURE / "cfb_games.parquet")


@pytest.fixture(scope="module")
def ratings() -> pl.DataFrame:
    return pl.read_parquet(study.FIXTURE / "cfb_ratings_moves.parquet")


def test_coverage_reruns_to_the_committed_table(games: pl.DataFrame, ratings: pl.DataFrame) -> None:
    assert_frame_equal(study.summarize(study.score(games, ratings)), COMMITTED, abs_tol=1e-5)


def test_neither_range_is_ready_and_the_misses_are_the_reported_ones() -> None:
    assert study.misses(COMMITTED, "A game margin") == ["80% bucket 3: 0.862"]
    assert study.misses(COMMITTED, "B season-end rating") == [
        "80% pooled 2024-2025: 0.764",
        "80% season 2024: 0.743",
        "90% pooled 2024-2025: 0.869",
    ]


def test_a_test_season_never_reaches_its_own_range(games: pl.DataFrame, ratings: pl.DataFrame) -> None:
    """Wrecking 2025's results leaves every 2025 half-width as it was, and wrecking 2024's does not."""
    base = study.score(games, ratings).filter(season=2025, method="conformal")

    def halves(year: int) -> np.ndarray:
        hit = pl.col("season") == year
        g = games.with_columns(pl.when(hit).then(pl.col("margin") * 5).otherwise("margin").alias("margin"))
        r = ratings.with_columns(pl.when(hit).then(pl.col("resid") * 5).otherwise("resid").alias("resid"))
        return study.score(g, r).filter(season=2025, method="conformal")["half"].to_numpy()

    assert np.array_equal(halves(2025), base["half"].to_numpy())
    assert not np.array_equal(halves(2024), base["half"].to_numpy())


def test_conformal_quantile_is_the_finite_sample_rank() -> None:
    scores = np.arange(1.0, 100.0)  # 99 scores: rank ceil(100 * level)
    assert study.conformal_quantile(scores, 0.80) == 80.0
    assert study.conformal_quantile(scores, 0.90) == 90.0
    assert study.conformal_quantile(scores[:8], 0.90) == math.inf  # 8 scores cannot promise 90%
