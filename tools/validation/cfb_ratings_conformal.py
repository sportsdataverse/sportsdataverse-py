"""Split-conformal ranges on ``cfb_ratings``, scored on seasons they never saw (a study: nothing is published).

Two ranges, each checked against something observed later: **A**, the home margin predicted from the last
``cfb_ratings_weekly`` snapshot before the game, and **B**, a team's published season-end ``adj_net`` against its weekly
snapshots. For test season Y the absolute residuals of Y-3 to Y-1, by games-played bucket (A) or ``through_week`` (B), are
cut at rank ``ceil((n + 1)(1 - alpha))``; A's slopes are fitted on 2014 to Y-4 only. Rules, levels and the pass line were
fixed in ``tools/validation/specs/2026-12-22-stabilization-and-conformal-prereg.md`` before the first run.

Usage::

    uv run python -m tools.validation.cfb_ratings_conformal --data /tmp/conformal --write
"""

from __future__ import annotations

import argparse
import math
from collections.abc import Callable
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import norm

from sportsdataverse.cfb.cfb_game_predict import _slope_buckets, slope_for_games
from sportsdataverse.cfb.cfb_prediction_constants import get_constants
from tools.fit_football_hockey_stabilization import _read

SEASONS = range(2014, 2026)
TESTS = range(2020, 2026)
HEADLINE = (2024, 2025)
LEVELS = (0.80, 0.90)
CALIBRATION_YEARS = 3
LATE_WEEK = 9
#: Pre-registered tolerances on 2024-2025 coverage: pooled, each season, each bucket.
TOLERANCE = {"pooled": 0.03, "season": 0.05, "bucket": 0.06}
WEEK_BANDS = ((1, 4), (5, 8), (9, 12), (13, 99))
FIXTURE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "conformal"


def conformal_quantile(scores: np.ndarray, level: float) -> float:
    """The split-conformal cut: the ``ceil((n + 1) * level)``-th smallest score, ``inf`` when ``n`` is too small."""
    s = np.sort(np.asarray(scores, dtype=float))
    k = math.ceil(round((s.size + 1) * level, 9))
    return float(s[k - 1]) if 0 < k <= s.size else math.inf


def weekly(data: Path) -> pl.DataFrame:
    return pl.concat(
        [
            _read(data, "cfb_ratings_weekly", f"cfb_ratings_weekly_{y}.parquet").select(
                pl.col("season", "team_id", "through_week").cast(pl.Int64), "adj_net", pl.col("games").cast(pl.Int64)
            )
            for y in SEASONS
        ]
    )


def game_rows(data: Path) -> pl.DataFrame:
    """One row per FBS-vs-FBS regular-season game both teams were rated for: ``diff``, ``margin``, ``bucket``."""
    snap = weekly(data).with_columns((pl.col("through_week") + 1).alias("week"))
    games = pl.concat(
        [
            _read(data, "cfb_schedules", f"cfb_schedules_{y}.parquet")
            .filter(
                (pl.col("season_type") == "regular")
                & (pl.col("home_division") == "fbs")
                & (pl.col("away_division") == "fbs")
                & (pl.col("completed") == True)
            )
            .select(
                pl.col("game_id", "season", "week", "home_id", "away_id").cast(pl.Int64),
                pl.col("home_points", "away_points").cast(pl.Float64),
                pl.col("neutral_site").cast(pl.Boolean),
            )
            for y in SEASONS
        ]
    ).drop_nulls()
    for side in ("home", "away"):
        r = snap.select(
            "season", "week", pl.col("team_id").alias(f"{side}_id"),
            pl.col("adj_net").alias(f"{side}_net"), pl.col("games").alias(f"{side}_games"),
        )  # fmt: skip
        games = games.join(r, on=["season", "week", f"{side}_id"], how="inner", validate="m:1")
    cuts = [lo for lo, _, _ in _slope_buckets()][1:]
    least = pl.min_horizontal("home_games", "away_games")
    return games.select(
        "game_id", "season", "week", "neutral_site",
        (pl.col("home_net") - pl.col("away_net")).alias("diff"),
        (pl.col("home_points") - pl.col("away_points")).alias("margin"),
        least.alias("games"),
        pl.sum_horizontal(*[(least >= c).cast(pl.Int64) for c in cuts]).alias("bucket"),
    ).sort("season", "week", "game_id")  # fmt: skip


def rating_rows(data: Path) -> pl.DataFrame:
    """One row per team and snapshot: ``resid`` = the published season-end ``adj_net`` minus the snapshot's."""
    final = pl.concat(
        [
            _read(data, "cfb_ratings", f"cfb_ratings_{y}.parquet").select(
                pl.col("season", "team_id").cast(pl.Int64), pl.col("adj_net").alias("final")
            )
            for y in SEASONS
        ]
    )
    band = pl.lit(None, dtype=pl.Int64)
    for i, (lo, hi) in enumerate(WEEK_BANDS):
        band = pl.when(pl.col("through_week").is_between(lo, hi)).then(i).otherwise(band)
    return (
        weekly(data)
        .join(final, on=["season", "team_id"], how="inner", validate="m:1")
        .select(
            "season", "team_id", pl.col("through_week").alias("week"),
            (pl.col("final") - pl.col("adj_net")).alias("resid"), band.alias("bucket"),
        )
        .sort("season", "week", "team_id")
    )  # fmt: skip


def _margin_model(train: pl.DataFrame) -> Callable[[pl.DataFrame], np.ndarray]:
    """Least squares of the margin on the rating gap (one slope per games-played bucket) and home field."""

    def design(d: pl.DataFrame) -> np.ndarray:
        b = d["bucket"].to_numpy()
        gap = d["diff"].to_numpy()
        slopes = [np.where(b == k, gap, 0.0) for k in range(len(_slope_buckets()))]
        matrix: np.ndarray = np.column_stack([*slopes, 1.0 - d["neutral_site"].cast(pl.Float64).to_numpy()])
        return matrix

    beta, *_ = np.linalg.lstsq(design(train), train["margin"].to_numpy(), rcond=None)
    return lambda d: design(d) @ beta


def _shipped_margin(d: pl.DataFrame) -> np.ndarray:
    slope = np.array([slope_for_games(g) for g in d["games"]])
    margin: np.ndarray = slope * d["diff"].to_numpy() + get_constants().hfa_points * (~d["neutral_site"].to_numpy())
    return margin


def _ranges(calib: pl.DataFrame, test: pl.DataFrame, group: str | None, level: float) -> np.ndarray:
    """Half-width per test row: the conformal cut of its own ``group`` (or of all of ``calib``)."""
    if group is None:
        pooled: np.ndarray = np.full(test.height, conformal_quantile(calib["resid"].abs().to_numpy(), level))
        return pooled
    # a week no calibration season reached takes the last one that was
    last = calib[group].max()
    cut = {
        g: conformal_quantile(calib.filter(pl.col(group) == g)["resid"].abs().to_numpy(), level)
        for g in calib[group].unique()
    }
    widths: np.ndarray = np.array([cut[min(g, last)] for g in test[group]])
    return widths


def score(games: pl.DataFrame, ratings: pl.DataFrame) -> pl.DataFrame:
    """One row per (target, method, level, test row): the range's half-width and whether it covered."""
    out = []

    def add(target: str, method: str, level: float, test: pl.DataFrame, half: np.ndarray) -> None:
        out.append(
            test.select(
                pl.lit(target).alias("target"), pl.lit(method).alias("method"), pl.lit(level).alias("level"),
                "season", "week", "bucket", pl.Series("half", half),
                pl.Series("covered", np.abs(test["resid"].to_numpy()) <= half),
            )
        )  # fmt: skip

    for y in TESTS:
        calib_seasons = pl.col("season").is_between(y - CALIBRATION_YEARS, y - 1)
        late = (pl.col("season") == y - 1) & (pl.col("week") >= LATE_WEEK)
        predict = _margin_model(games.filter(pl.col("season") < y - CALIBRATION_YEARS))
        g = games.with_columns(resid=pl.Series(games["margin"].to_numpy() - predict(games)))
        shipped = games.filter(season=y)
        shipped = shipped.with_columns(resid=pl.Series(shipped["margin"].to_numpy() - _shipped_margin(shipped)))
        for level in LEVELS:
            for target, d, group in (("A game margin", g, "bucket"), ("B season-end rating", ratings, "week")):
                test = d.filter(season=y)
                add(target, "conformal", level, test, _ranges(d.filter(calib_seasons), test, group, level))
                add(target, "late weeks only", level, test, _ranges(d.filter(late), test, None, level))
            sd = get_constants().margin_sd * float(norm.ppf(0.5 + level / 2))
            add("A game margin", "shipped margin_sd", level, shipped, np.full(shipped.height, sd))
    return pl.concat(out)


def summarize(s: pl.DataFrame) -> pl.DataFrame:
    """Coverage and median half-width by ``scope``: every test season, and on 2024-2025 pooled and by bucket."""
    key = ["target", "method", "level"]
    agg = [pl.len().alias("n"), pl.col("covered").mean().alias("coverage"), pl.col("half").median().alias("half")]
    head = s.filter(pl.col("season").is_in(HEADLINE))
    parts = [
        head.group_by(key).agg(agg).with_columns(scope=pl.lit("pooled"), part=pl.lit("2024-2025")),
        s.group_by(*key, "season").agg(agg).with_columns(scope=pl.lit("season"), part=pl.col("season").cast(pl.Utf8)),
        head.group_by(*key, "bucket")
        .agg(agg)
        .with_columns(scope=pl.lit("bucket"), part=pl.col("bucket").cast(pl.Utf8)),
    ]
    return pl.concat([p.select(*key, "scope", "part", "n", "coverage", "half") for p in parts]).sort(
        *key, "scope", "part"
    )


def misses(summary: pl.DataFrame, target: str, method: str = "conformal") -> list[str]:
    """The pre-registered tolerances ``target`` breaks on 2024-2025; empty means "ready to propose"."""
    out = []
    for r in summary.filter(target=target, method=method).iter_rows(named=True):
        if r["scope"] == "season" and int(r["part"]) not in HEADLINE:
            continue
        if abs(r["coverage"] - r["level"]) > TOLERANCE[r["scope"]] + 1e-12:
            out.append(f"{r['level']:.0%} {r['scope']} {r['part']}: {r['coverage']:.3f}")
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--data", type=Path, required=True, help="cache folder for the release files")
    ap.add_argument("--write", action="store_true", help=f"write the inputs and the coverage table to {FIXTURE}")
    args = ap.parse_args()
    games, ratings = game_rows(args.data), rating_rows(args.data)
    summary = summarize(score(games, ratings))
    if args.write:
        FIXTURE.mkdir(parents=True, exist_ok=True)
        games.write_parquet(FIXTURE / "cfb_games.parquet", compression_level=19)
        ratings.write_parquet(FIXTURE / "cfb_ratings_moves.parquet", compression_level=19)
        summary.write_csv(FIXTURE / "cfb_ratings_coverage.csv", float_precision=6)
    with pl.Config(tbl_rows=-1, tbl_width_chars=160, fmt_str_lengths=40):
        print(summary)
    for target in ("A game margin", "B season-end rating"):
        m = misses(summary, target)
        print(target, "ready to propose" if not m else f"not ready: {'; '.join(m)}")


if __name__ == "__main__":
    main()
