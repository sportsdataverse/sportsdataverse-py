"""Replay proposed NBA/WNBA player-impact minimums without changing published ranks.

Run python -m tools.impact_minimums [--releases DIRECTORY]. A refresh takes
{league}_player_impact_{year}.parquet from the matching sportsdataverse-data
release for 2025 and 2026. The offline projection contains only sample sizes
and flags for available metrics and published ranks, one row per player-season.
"""

from __future__ import annotations

import argparse
import csv
import math
from pathlib import Path

import polars as pl

DATA = Path(__file__).resolve().parents[1] / "tests/fixtures/bb_refit_reliability"
ERAS = {"nba": "2016-2026 rotation lineups", "wnba": "2006-2026"}
METRICS = {
    (metric, side): prefix + metric
    for metric in ("rapm", "adj_rapm", "spm")
    for side, prefix in (
        ("off", "o" if metric == "spm" else "o_"),
        ("def", "d" if metric == "spm" else "d_"),
        ("total", ""),
    )
}


def sample(directory: Path) -> pl.DataFrame:
    """Verify the four release slices and omit identity and metric values."""
    frames = []
    for league in ERAS:
        for year in (2025, 2026):
            path = directory / f"{league}_player_impact_{year}.parquet"
            frame = pl.read_parquet(path).filter(pl.col("season_type") == "Regular Season")
            if (
                not frame.height
                or frame["season"].unique().to_list() != [year]
                or frame["player_id"].n_unique() != frame.height
            ):
                raise ValueError(f"Expected a single regular-season row per player in {path}")
            frames.append(
                frame.sort("player_id").select(
                    pl.lit(league).alias("league"),
                    "season",
                    "off_poss",
                    "def_poss",
                    *[pl.col(metric).is_finite().fill_null(False) for metric in METRICS.values()],
                    *[pl.col(metric + "_rank").is_not_null() for metric in METRICS.values()],
                )
            )
    return pl.concat(frames, how="vertical_relaxed")


def candidate(train: dict[str, str]) -> int | None:
    """Round training half-signal up to two significant figures within observed support."""
    m = float(train["half_signal"] or "nan")
    if not math.isfinite(m) or m <= 0 or not train["observed_n"]:
        return None
    step = 10 ** max(0, math.floor(math.log10(m)) - 1)
    n = math.ceil(m / step) * step
    return n if n <= float(train["largest_n"]) else None


def report(players: pl.DataFrame) -> pl.DataFrame:
    """Compare training-only proposals with independent 2025–26 refits and published ranks."""
    with (DATA / "minimums.csv").open(encoding="utf8") as source:
        fits = {
            (r["league"], r["metric"], r["part"], r["span"]): r
            for r in csv.DictReader(source)
            if r["provider"] == "NBA Stats" and r["era"] == ERAS.get(r["league"])
        }
    rows = []
    for league in ERAS:
        for (metric, part), column in METRICS.items():
            train = fits[league, metric, part, "through 2024"]
            test = fits[league, metric, part, "test"]
            n = candidate(train)
            m = float(test["half_signal"] or "nan")
            supported = math.isfinite(m) and m > 0 and bool(test["observed_n"])
            r = n / (n + m) if n is not None and supported and n <= float(test["largest_n"]) else None
            for year in (2025, 2026):
                group = players.filter((pl.col("league") == league) & (pl.col("season") == year))
                if group.is_empty():
                    raise ValueError(f"Missing {league} {year}")
                size = {
                    "off": group["off_poss"],
                    "def": group["def_poss"],
                    "total": group["off_poss"] + group["def_poss"],
                }[part]
                published = group[column + "_rank"]
                eligible = group[column] & (size >= n) if n is not None else None
                rows.append(
                    {
                        "league": league,
                        "season": year,
                        "metric": column,
                        "current": int(float(train["minimum"])),
                        "candidate": n,
                        "holdout_r": None if r is None else round(r, 4),
                        "decision": "unsupported" if r is None else "review" if r >= 0.5 else "below half signal",
                        "ranked": published.sum(),
                        "added": (eligible & ~published).sum() if eligible is not None else None,
                        "removed": (published & ~eligible).sum() if eligible is not None else None,
                    }
                )
    return pl.DataFrame(rows, infer_schema_length=None)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--releases", type=Path)
    args = parser.parse_args()
    fixture = DATA / "impact_samples.parquet"
    if args.releases:
        sample(args.releases).write_parquet(fixture)
    report(pl.read_parquet(fixture)).write_csv(DATA / "impact_candidates.csv")


if __name__ == "__main__":
    main()
