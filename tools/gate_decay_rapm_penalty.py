"""Check which ridge penalty predicts later games better in a dated ``nba_decay_rapm`` fit.

``nba_decay_rapm(asof=...)`` cross-validated a penalty grid that grows with the number of possessions
(``oracle_rapm_alphas``). The alternative is plain RAPM's fixed league penalty (``rapm_penalty``). Each fit below stops
before the games it is scored on, then predicts the points of every regular-season possession from the ten players on
the floor (a player the fit has not seen counts as average).

Cells, each pooled over its seasons:

* next season: every game since 2016-17 (NBA) or 2016 (WNBA) before a season, then that season. The three latest
  complete seasons, half-lives of 90, 180, 365 and 550 days.
* rest of season: one season's games up to its middle date, then the rest of it. Every complete season since 2016-17
  (NBA) or 2016 (WNBA), half-lives of 90 and 180 days.

The gain is the variance explained by the fixed penalty minus the grid's, with a 95% range from resampling whole games.

Rule, written on 2026-12-26 before any cell but one had been scored (NBA, next season, 550 days, which had raised the
question). The fixed penalty becomes the default for dated fits only if

1. no cell's range lies wholly below zero,
2. no cell loses more than 5% of the variance the grid explains, and
3. at the default half-life of 180 days, the next-season range lies wholly above zero in both leagues.

Result, scored once on 2026-12-26 (gain in variance explained, times 10,000; 95% range):

====== ================ ========= ====== ===== ==========================
League Test             Half-life Games  Grid  Gain of the fixed penalty
====== ================ ========= ====== ===== ==========================
NBA    rest of season          90  6,040 11.02 +0.09 (+0.04 to +0.15)
NBA    rest of season         180  6,040 11.27 +0.04 (-0.02 to +0.10)
NBA    next season             90  3,690  6.21 +3.74 (+3.10 to +4.35)
NBA    next season            180  3,690  8.51 +3.52 (+2.79 to +4.22)
NBA    next season            365  3,690 10.78 +3.10 (+2.34 to +3.82)
NBA    next season            550  3,690 11.96 +2.52 (+1.77 to +3.24)
WNBA   rest of season          90  1,239 19.82 +0.35 (-1.16 to +1.92)
WNBA   rest of season         180  1,239 19.58 +0.99 (-0.60 to +2.61)
WNBA   next season             90    856 12.68 -0.12 (-0.45 to +0.22)
WNBA   next season            180    856 15.78 -0.17 (-0.53 to +0.18)
WNBA   next season            365    856 18.58 -0.08 (-0.45 to +0.30)
WNBA   next season            550    856 19.26 +0.07 (-0.31 to +0.45)
====== ================ ========= ====== ===== ==========================

Parts 1 and 2 hold everywhere. Part 3 holds for the NBA and fails for the WNBA, so the rule as written was not met. The
maintainer then chose the fixed penalty for both leagues, to keep one rule: the NBA's gain is clear, and no WNBA gain or
loss was shown. The fixed penalties were fitted on seasons that include the ones scored here, so they carry some
hindsight; the grid does not.

    uv run python tools/gate_decay_rapm_penalty.py --league nba --out nba.json
    uv run python tools/gate_decay_rapm_penalty.py --league wnba --out wnba.json
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_rapm import rapm_penalty
from sportsdataverse.nba.nba_rapm_variants import nba_decay_rapm, oracle_rapm_alphas
from sportsdataverse.wnba.wnba_loaders import load_wnba_stats_possessions, load_wnba_stats_schedules

OFF = [f"off_player_{i}" for i in range(1, 6)]
DEF = [f"def_player_{i}" for i in range(1, 6)]
TRAIN_TYPES = ["regular-season", "playoffs", "play-in", "nba-cup"]
#: Release file years: the NBA's name the starting year, the WNBA's the season itself.
SEASONS = {"nba": range(2016, 2026), "wnba": range(2016, 2027)}
NEXT_SEASON_HALF_LIVES = (90.0, 180.0, 365.0, 550.0)
REST_OF_SEASON_HALF_LIVES = (90.0, 180.0)
MAX_LOSS = 0.05


def load(league: str) -> pl.DataFrame:
    """Possessions of every season with their game's date and season type; ``file_year`` is the release file's year."""
    possessions, schedules = (
        (load_nba_stats_possessions, load_nba_stats_schedules)
        if league == "nba"
        else (load_wnba_stats_possessions, load_wnba_stats_schedules)
    )
    frames = []
    for year in SEASONS[league]:
        games = (
            schedules(year)
            .select(
                pl.col("game_id").cast(pl.Utf8).str.zfill(10),
                pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),
                "season_type",
            )
            .unique("game_id")
        )
        frame = possessions(year).with_columns(pl.col("game_id").cast(pl.Utf8).str.zfill(10))
        joined = frame.join(games, on="game_id", how="inner")
        lost = frame["game_id"].n_unique() - joined["game_id"].n_unique()
        print(league, year, "games", joined["game_id"].n_unique(), "without a date", lost, flush=True)
        frames.append(
            joined.filter(pl.col("season_type").is_in(TRAIN_TYPES))
            .drop_nulls(["points", *OFF, *DEF])
            .select(
                "game_id",
                "game_date",
                "season_type",
                pl.col("points").cast(pl.Float64),
                pl.col(OFF + DEF).cast(pl.Int64),
                pl.lit(year).alias("file_year"),
            )
        )
    return pl.concat(frames)


def errors(train: pl.DataFrame, test: pl.DataFrame, half_life: float, alphas: np.ndarray) -> tuple[np.ndarray, float]:
    """Squared errors of the centered predictions on *test*, and the slope of points on them."""
    fit = nba_decay_rapm(train, asof=train["game_date"].max(), half_life_days=half_life, alphas=alphas)
    off = dict(zip(fit["player_id"], fit["o_decay_rapm"]))
    dfn = dict(zip(fit["player_id"], fit["d_decay_rapm"]))

    def side(columns: list[str], ratings: dict[int, float]) -> pl.Series:
        return test.select(
            pl.sum_horizontal(
                pl.col(c).replace_strict(ratings, default=0.0, return_dtype=pl.Float64) for c in columns
            ).alias("s")
        )["s"]

    z = (side(OFF, off) - side(DEF, dfn)).to_numpy() / 100.0
    z = z - z.mean()
    y = test["points"].to_numpy()
    y = y - y.mean()
    return (y - z) ** 2, float((y @ z) / (z @ z))


def cell(league: str, name: str, half_life: float, splits: list[tuple[int, pl.DataFrame, pl.DataFrame]]) -> dict:
    """Score one cell over its seasons."""
    games, seasons = [], []
    for year, train, test in splits:
        grid, fixed = oracle_rapm_alphas(train.height), np.asarray([rapm_penalty(train)])
        e_grid, s_grid = errors(train, test, half_life, grid)
        e_fixed, s_fixed = errors(train, test, half_life, fixed)
        y = test["points"].to_numpy()
        base = (y - y.mean()) ** 2
        frame = pl.DataFrame({"g": test["game_id"], "base": base, "grid": e_grid, "fixed": e_fixed})
        games.append(frame.group_by("g", maintain_order=True).agg(pl.col("base", "grid", "fixed").sum()))
        seasons.append(
            {
                "file_year": year,
                "train_possessions": train.height,
                "grid": [round(a) for a in grid],
                "explained_grid": 1e4 * (1 - e_grid.sum() / base.sum()),
                "explained_fixed": 1e4 * (1 - e_fixed.sum() / base.sum()),
                "slope_grid": s_grid,
                "slope_fixed": s_fixed,
            }
        )
    g = pl.concat(games)
    base, a, b = (g[c].to_numpy() for c in ("base", "grid", "fixed"))
    rng = np.random.default_rng(20261226)
    draws = [rng.integers(0, len(base), len(base)) for _ in range(2000)]
    gains = [1e4 * (a[i].sum() - b[i].sum()) / base[i].sum() for i in draws]
    lo, hi = np.percentile(gains, [2.5, 97.5])
    explained = 1e4 * (1 - a.sum() / base.sum())
    out = {
        "league": league,
        "cell": name,
        "half_life_days": half_life,
        "games": len(base),
        "explained_grid": explained,
        "gain": 1e4 * (a.sum() - b.sum()) / base.sum(),
        "gain_95": [float(lo), float(hi)],
        "seasons": seasons,
    }
    out["not_worse"] = bool(hi >= 0 and out["gain"] >= -MAX_LOSS * max(explained, 0.0))
    out["better"] = bool(lo > 0)
    print({k: v for k, v in out.items() if k != "seasons"}, flush=True)
    return out


def main() -> None:
    """Score every cell of one league and write them as JSON."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--league", choices=("nba", "wnba"), required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    data = load(args.league)
    regular = pl.col("season_type") == "regular-season"
    years = list(SEASONS[args.league])
    nexts, rests = [], []
    for year in years:
        season = data.filter(pl.col("file_year") == year)
        opener: dt.date = season.filter(regular)["game_date"].min()
        if year in years[-3:]:
            nexts.append((year, data.filter(pl.col("game_date") < opener), season.filter(regular)))
        dates = season.filter(regular).unique("game_id")["game_date"].sort()
        middle = dates[len(dates) // 2]
        rests.append(
            (
                year,
                season.filter(pl.col("game_date") < middle),
                season.filter(regular, pl.col("game_date") >= middle),
            )
        )
    cells = [cell(args.league, "rest of season", h, rests) for h in REST_OF_SEASON_HALF_LIVES]
    cells += [cell(args.league, "next season", h, nexts) for h in NEXT_SEASON_HALF_LIVES]
    default = next(c for c in cells if c["cell"] == "next season" and c["half_life_days"] == 180.0)
    passed = all(c["not_worse"] for c in cells) and default["better"]
    args.out.write_text(json.dumps({"league": args.league, "passed": passed, "cells": cells}, indent=1))
    print(args.league, "PASS" if passed else "FAIL")


if __name__ == "__main__":
    main()
