"""``tools/models/aging_missing_seasons/study.py`` on real NBA seasons and on careers whose answer is known."""

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_aging_curve import build_aging_deltas
from tools.models.aging_missing_seasons import study as s

SEASON_STATS = Path(__file__).parents[1] / "fixtures/nba_draft/season_stats_raw.parquet"


@pytest.fixture(scope="module")
def values() -> pl.DataFrame:
    """The study's season values from real season totals."""
    raw = pl.read_parquet(SEASON_STATS)
    return s.season_values(
        raw.select("player_id", *s.COUNTS, age="player_age", season=pl.col("season_id").str.slice(0, 4).cast(pl.Int64))
    ).unique(["player_id", "age"], keep="first", maintain_order=True)


def test_the_season_average_is_zero_when_weighted_by_minutes(values: pl.DataFrame) -> None:
    raw = pl.read_parquet(SEASON_STATS)
    whole = s.season_values(
        raw.select("player_id", *s.COUNTS, age="player_age", season=pl.col("season_id").str.slice(0, 4).cast(pl.Int64))
    )
    average = whole.group_by("season").agg((pl.col("value") * pl.col("minutes")).sum() / pl.col("minutes").sum())
    assert average["value"].abs().max() == pytest.approx(0, abs=1e-9)
    assert whole["minutes"].min() >= s.MIN_MINUTES


def test_todays_curve_is_the_packages_before_its_rescaling(values: pl.DataFrame) -> None:
    ages = np.arange(22, 33)
    seen = values.filter(pl.col("age").is_between(22, 32))
    shipped = build_aging_deltas(seen.rename({"value": "season_value"}), min_minutes=s.MIN_MINUTES)
    curve = s.chained(*s.grid(values, ages), weighted=True)
    assert shipped["age"].to_list() == ages.tolist()
    unit = (curve - curve.min()) / (curve.max() - curve.min())
    assert 0.4 + 0.6 * unit == pytest.approx(shipped["rel_value"].to_numpy())


def _careers(rng: np.random.Generator, players: int = 600) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Careers on one curved path with a level each, and which seasons follow a bad one that ended the career."""
    ages = np.arange(24.0, 35.0)
    path = -0.08 * (ages - 27) ** 2
    whole = path + rng.normal(0, 3, (players, 1)) + rng.normal(0, 2, (players, len(ages)))
    gone = np.cumsum((whole[:, :-1] < -2) & (rng.random((players, len(ages) - 1)) < 0.6), axis=1) > 0
    return ages, whole, np.concatenate([np.zeros((players, 1), dtype=bool), gone], axis=1)


def test_filling_in_recovers_a_path_that_leaving_players_hide() -> None:
    rng = np.random.default_rng(3)
    ages, whole, gone = _careers(rng)
    seen = np.where(gone, np.nan, whole)
    curve, cov = s.filled(seen, ages, rng)
    truth = whole.mean(axis=0)
    left = np.nanmean(seen, axis=0)
    assert gone[:, -1].mean() > 0.3
    assert np.sqrt(np.mean((curve - truth) ** 2)) < 0.3 * np.sqrt(np.mean((left - truth) ** 2))
    # The last age is mostly filled in, so its average is less certain than the first, which everyone has.
    assert cov[-1, -1] > cov[0, 0] == pytest.approx(whole[:, 0].var() / len(whole))


def test_seasons_not_marked_to_fill_stay_out() -> None:
    rng = np.random.default_rng(4)
    ages, whole, gone = _careers(rng, 200)
    seen = np.where(gone, np.nan, whole)
    curve, _ = s.filled(seen, ages, rng, fill=np.zeros_like(gone))
    assert curve == pytest.approx(np.nanmean(seen, axis=0))


@pytest.mark.parametrize("unseen", [False, True])
def test_the_shift_matches_the_share_that_leaves(values: pl.DataFrame, unseen: bool) -> None:
    value, minutes = s.grid(values, np.arange(s.FIRST, s.LAST + 1))
    whole = ~np.isnan(value).any(axis=1)
    leaving = s.fit_leaving(values.with_columns(season=pl.col("season") + 1))
    shift = s.matching_shift(leaving, value[whole], minutes[whole], 0.7, unseen)
    chance = s.chances(leaving, value[whole], minutes[whole], shift, unseen)
    assert whole.sum() > 20
    assert 1 - np.prod(1 - chance, axis=1).mean() == pytest.approx(0.7)
