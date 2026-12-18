"""Score ``mlb_catcher_throwing`` on StatsAPI attempts against Savant's throwing leaderboard.

Offline: reads stored files only. The pass mark was fixed before the model was run on this
input (2026-12-16) and is not to be moved:

* attempts per catcher vs Savant's ``sb_attempts``: r at least 0.95, total within 10%;
* ``throwing_runs`` vs ``catcher_stealing_runs``: r at least 0.70 (0.60 in 2020);
* year-over-year r of ``throwing_runs`` over Savant's own catcher-season pairs: at least 0.25;
* SD of ``throwing_runs`` over Savant's: 0.60 to 1.25 (2020 exempt).

Regular season, every catcher on Savant's board; one this model has no attempt for counts
as 0. All four must pass over all of 2016-2026 (457 catcher-season pairs), or the exit code
is 1. A run on fewer seasons prints the numbers and gives no verdict.

Usage::

    uv run python tools/models/mlb_fielding/score_catcher_throwing.py \\
        --feeds <baseballr-mlb-raw>/mlb/raw/statsapi \\
        --pitches <baseballr-data>/mlb/statcast_raw \\
        --boards <baseballr-data>/mlb/savant_leaderboards/catcher_throwing \\
        --cache <dir for the extracted attempts>
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.mlb import mlb_stolen_base
from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_statsapi

SEASONS = tuple(range(2016, 2027))
SHORT_SEASON = 2020
SAVANT_PAIRS = 457
MIN_YEAR_OVER_YEAR = 0.25
PITCH_COLUMNS = [
    "game_pk",
    "at_bat_number",
    "pitch_number",
    "pitcher",
    "fielder_2",
    "on_3b",
    "game_date",
    "game_type",
]


def cache_key(season: int, feeds: Path, pitches: Path) -> str:
    """A name that changes with the code, the folders, and the size or time of any input file."""
    digest = hashlib.sha256()
    for module in (mlb_stolen_base.__file__, __file__):
        digest.update(Path(module).read_bytes().replace(b"\r\n", b"\n"))
    for path in sorted((feeds / str(season)).glob("*.json.gz")) + sorted((pitches / str(season)).glob("*.parquet")):
        stat = path.stat()
        digest.update(f"{path.resolve()}|{stat.st_size}|{stat.st_mtime_ns}".encode())
    return f"attempts_{season}_{digest.hexdigest()[:12]}.parquet"


def season_attempts(season: int, feeds: Path, pitches: Path, cache: Path) -> pl.DataFrame:
    """Every regular-season attempt, extracted once for the same code and inputs."""
    out = cache / cache_key(season, feeds, pitches)
    if not out.exists():
        files = sorted((pitches / str(season)).glob("*.parquet"))
        months = [pl.read_parquet(f, columns=PITCH_COLUMNS) for f in files]
        regular = pl.concat(months, how="vertical_relaxed").filter(pl.col("game_type") == "R")

        def stored() -> Iterator[tuple[int, dict[str, Any]]]:
            for path in sorted((feeds / str(season)).glob("*.json.gz")):
                with gzip.open(path, "rt", encoding="utf-8") as fh:
                    yield int(path.name.split(".")[0]), json.load(fh)

        sb_attempts_from_statsapi(stored(), regular).write_parquet(out)
    return pl.read_parquet(out)


def season_table(season: int, attempts: pl.DataFrame, board: Path) -> pl.DataFrame:
    """Savant's board with this model's attempts and runs beside it (0 for a catcher it lacks)."""
    savant = pl.read_parquet(board / f"mlb_savant_catcher_throwing_{season}.parquet").select(
        pl.lit(season).alias("season"),
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id"),
        "sb_attempts",
        "catcher_stealing_runs",
    )
    mine = mlb_catcher_throwing(attempts.filter("catcher_throw")).select("catcher_id", "attempts", "throwing_runs")
    assert savant.schema["catcher_id"] == mine.schema["catcher_id"], "catcher_id dtype mismatch"
    assert savant["catcher_id"].is_unique().all() and savant.height >= 55, f"{season}: short or repeated board"
    assert savant.null_count().sum_horizontal().item() == 0, f"{season}: a catcher without Savant's numbers"
    joined = savant.join(mine, on="catcher_id", how="left").with_columns(pl.col("attempts").is_null().alias("absent"))
    return joined.with_columns(pl.col("attempts", "throwing_runs").fill_null(0))


def score(table: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, float]]:
    """Per-season checks and the year-over-year reliability."""
    seasons = (
        table.group_by("season")
        .agg(
            pl.len().alias("catchers"),
            pl.col("absent").sum(),
            pl.corr("attempts", "sb_attempts").alias("attempts_r"),
            (pl.col("attempts").sum() / pl.col("sb_attempts").sum()).alias("attempts_total"),
            pl.corr("throwing_runs", "catcher_stealing_runs").alias("runs_r"),
            (pl.col("throwing_runs").std() / pl.col("catcher_stealing_runs").std()).alias("sd_ratio"),
        )
        .sort("season")
        .with_columns(
            (
                # NaN, the r of a constant column, compares as larger than any number
                pl.all_horizontal(pl.col("attempts_r", "attempts_total", "runs_r", "sd_ratio").is_finite())
                & (pl.col("attempts_r") >= 0.95)
                & pl.col("attempts_total").is_between(0.90, 1.10)
                & (pl.col("runs_r") >= pl.when(pl.col("season") == SHORT_SEASON).then(0.60).otherwise(0.70))
                & (pl.col("sd_ratio").is_between(0.60, 1.25) | (pl.col("season") == SHORT_SEASON))
            ).alias("passes")
        )
    )
    later = table.with_columns(pl.col("season") - 1)
    pairs = table.join(later, on=["season", "catcher_id"], suffix="_next")
    yoy = {
        "pairs": float(pairs.height),
        "model": pairs.select(pl.corr("throwing_runs", "throwing_runs_next")).item(),
        "savant": pairs.select(pl.corr("catcher_stealing_runs", "catcher_stealing_runs_next")).item(),
    }
    return seasons, yoy


def check_complete(seasons: pl.DataFrame, yoy: dict[str, float]) -> None:
    """Raise unless the table is the one the pass mark was set on. Says nothing about the scores."""
    assert seasons["season"].to_list() == list(SEASONS), "the pass mark covers every season 2016-2026"
    assert yoy["pairs"] == SAVANT_PAIRS, "not the catcher-season pairs the pass mark was set on"


def verdict(seasons: pl.DataFrame, yoy: dict[str, float]) -> bool:
    """Whether every season and the year-over-year check pass."""
    check_complete(seasons, yoy)
    steady = math.isfinite(yoy["model"]) and yoy["model"] >= MIN_YEAR_OVER_YEAR
    return bool(seasons["passes"].fill_null(False).all()) and steady


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    for name in ("feeds", "pitches", "boards", "cache"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--seasons", type=int, nargs="+", default=list(SEASONS))
    args = ap.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    table = pl.concat(
        season_table(s, season_attempts(s, args.feeds, args.pitches, args.cache), args.boards)
        for s in sorted(args.seasons)
    )
    seasons, yoy = score(table)
    whole = set(args.seasons) == set(SEASONS)
    if whole:
        check_complete(seasons, yoy)  # before anything is printed: the holdout is looked at once
    with pl.Config(tbl_rows=-1, tbl_cols=-1, float_precision=3, ascii_tables=True, tbl_width_chars=160):
        print(seasons)
    if yoy["pairs"] < 2:
        print("year over year: no pairs")
        return 0
    print(f"year over year: model {yoy['model']:.3f}, Savant {yoy['savant']:.3f}, {yoy['pairs']:.0f} pairs")
    if not whole:
        print("no verdict: the pass mark covers every season 2016-2026")
        return 0
    passed = verdict(seasons, yoy)
    print("PASS" if passed else "MISS")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
