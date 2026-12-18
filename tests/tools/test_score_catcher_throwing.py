"""The catcher-throwing pass mark can't be met by a table it wasn't set on."""

import importlib.util
import math
from pathlib import Path

import numpy as np
import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "score_catcher_throwing", ROOT / "tools" / "models" / "mlb_fielding" / "score_catcher_throwing.py"
)
sct = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sct)


def _table(noise: float = 0.3, catchers: int = 60) -> pl.DataFrame:
    """Every season for the same catchers: steady skill, attempts as Savant counts them."""
    rng = np.random.default_rng(1)
    skill = rng.normal(0, 2, catchers)
    frames = []
    for season in sct.SEASONS:
        savant = skill + rng.normal(0, 0.5, catchers)
        attempts = rng.integers(20, 80, catchers)
        frames.append(
            pl.DataFrame(
                {
                    "season": season,
                    "catcher_id": [str(n) for n in range(catchers)],
                    "sb_attempts": attempts,
                    "catcher_stealing_runs": savant,
                    "attempts": attempts,
                    "throwing_runs": savant + rng.normal(0, noise, catchers),
                    "absent": False,
                }
            )
        )
    return pl.concat(frames)


@pytest.fixture(autouse=True)
def _pairs(monkeypatch):
    monkeypatch.setattr(sct, "SAVANT_PAIRS", 60 * (len(sct.SEASONS) - 1))


def _verdict(table: pl.DataFrame) -> bool:
    return sct.verdict(*sct.score(table))


def test_a_good_table_passes():
    assert _verdict(_table())


@pytest.mark.parametrize(
    "worse",
    [
        pl.lit(0.0).alias("throwing_runs"),  # constant: r is NaN, which compares as larger than 0.70
        (pl.col("throwing_runs") * 1.5).alias("throwing_runs"),  # spread
        (pl.col("throwing_runs") * 0.4).alias("throwing_runs"),
        (pl.col("attempts") * 1.12).alias("attempts"),  # total
        pl.col("attempts").reverse().alias("attempts"),  # attempts per catcher
        pl.col("throwing_runs").reverse().alias("throwing_runs"),  # runs per catcher
    ],
)
def test_one_bad_season_is_a_miss(worse):
    table = _table()
    bad = table["season"] == 2024
    broken = pl.concat([table.filter(~bad), table.filter(bad).with_columns(worse).cast(table.schema)]).sort("season")
    assert not _verdict(broken)


def test_unsteady_runs_are_a_miss_even_when_every_season_passes():
    seasons, yoy = sct.score(_table())
    assert seasons["passes"].all()
    assert not sct.verdict(seasons, {**yoy, "model": 0.249})
    assert not sct.verdict(seasons, {**yoy, "model": math.nan})


def test_the_short_season_has_its_own_marks():
    seasons, _ = sct.score(_table())
    row = seasons.filter(season=2020)
    assert row["passes"].item()
    wide = _table().with_columns(
        pl.when(pl.col("season") == 2020)
        .then(pl.col("throwing_runs") * 2)
        .otherwise("throwing_runs")
        .alias("throwing_runs")
    )
    assert sct.score(wide)[0].filter(season=2020)["passes"].item()


def test_a_missing_season_or_other_pairs_give_no_verdict(monkeypatch):
    with pytest.raises(AssertionError, match="every season"):
        _verdict(_table().filter(pl.col("season") != 2023))
    monkeypatch.setattr(sct, "SAVANT_PAIRS", 457)
    with pytest.raises(AssertionError, match="pairs"):
        _verdict(_table())


def test_a_board_with_a_blank_is_refused(tmp_path):
    board = (
        _table()
        .filter(season=2019)
        .select(pl.col("catcher_id").cast(pl.Int64).alias("player_id"), "sb_attempts", "catcher_stealing_runs")
    )
    attempts = pl.DataFrame(
        {"catcher_id": ["1", "2"], "base": "2B", "outcome": ["caught", "success"], "catcher_throw": True}
    )
    path = tmp_path / "mlb_savant_catcher_throwing_2019.parquet"
    board.write_parquet(path)
    out = sct.season_table(2019, attempts, tmp_path)
    assert out.height == 60 and out["absent"].sum() == 58 and out["throwing_runs"].null_count() == 0
    board.with_columns(
        pl.when(pl.col("player_id") == 3).then(None).otherwise("catcher_stealing_runs").alias("catcher_stealing_runs")
    ).write_parquet(path)
    with pytest.raises(AssertionError, match="without Savant"):
        sct.season_table(2019, attempts, tmp_path)


def test_the_cache_name_follows_the_inputs(tmp_path):
    feed = tmp_path / "2019" / "1.json.gz"
    feed.parent.mkdir()
    feed.write_bytes(b"one")
    first = sct.cache_key(2019, tmp_path, tmp_path)
    assert sct.cache_key(2019, tmp_path, tmp_path) == first
    feed.write_bytes(b"other")
    assert sct.cache_key(2019, tmp_path, tmp_path) != first
