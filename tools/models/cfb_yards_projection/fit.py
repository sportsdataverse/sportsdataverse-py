"""Fit the settings behind ``sportsdataverse.cfb.project_cfb_yards``, 2021 to 2024.

Writes ``sportsdataverse/cfb/models/cfb_yards_projection.json``. The team fits leave each season out in
turn to choose how hard an average is pulled toward the league's; the player settings are a grid search
on the same out-of-season team numbers; the ranges are the middle 80% of those errors by size of
projection. 2025 and 2026 were held out and are now used up for this question, so do not add them here
and call the result tested: the next fair test is the 2027 season, graded week by week.

Usage: uv run python tools/models/cfb_yards_projection/fit.py [--data-dir DIR] [--out FILE]

``--data-dir`` reads ``box_YYYY``, ``cfb_schedules_YYYY`` and ``cfb_ratings_weekly_YYYY`` parquet files
instead of downloading the releases. Rebuilt play-by-play or box scores can move the result slightly.
"""

from __future__ import annotations

import argparse
import itertools
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.cfb import cfb_yards_projection as yards
from sportsdataverse.cfb.cfb_loaders import load_cfb_player_box, load_cfb_ratings_weekly, load_cfb_schedule

SEASONS = (2021, 2022, 2023, 2024)
PRIOR_GAMES = (0.5, 1, 2, 3, 5, 8)
# recency weight per game back, volume left for "anyone else", tries of league-average yards added
SPLIT_GRID = tuple(itertools.product((0.4, 0.55, 0.7, 0.85, 1.0), (0, 2, 5, 10, 20), (5, 15, 30, 60, 120)))


def _load(season: int, data_dir: Path | None) -> list[yards._ProjectionRow]:
    if data_dir is None:
        frames = (load_cfb_schedule(season), load_cfb_player_box(season), load_cfb_ratings_weekly(season))
    else:
        frames = (
            pl.read_parquet(data_dir / f"cfb_schedules_{season}.parquet"),
            pl.read_parquet(data_dir / f"box_{season}.parquet"),
            pl.read_parquet(data_dir / f"cfb_ratings_weekly_{season}.parquet"),
        )
    # a game without both box scores has no result to fit on
    return [row for row in yards._projection_rows(yards._team_games(*frames)) if row.game.totals]


def _actual(rows: Sequence[yards._ProjectionRow], stat: str) -> np.ndarray[tuple[int], np.dtype[np.float64]]:
    """One observed total per feature row. Never drop an incomplete row or fill it with zero."""
    targets: np.ndarray[tuple[int], np.dtype[np.float64]] = np.asarray(
        [row.game.totals[stat] for row in rows], dtype=np.float64
    )
    if targets.shape != (len(rows),) or not np.isfinite(targets).all():
        raise ValueError(f"Expected one finite {stat} total per team-game")
    return targets


def _bands(projection: np.ndarray, error: np.ndarray, bins: int = 8) -> dict[str, list[float]]:
    edges = np.quantile(projection, np.linspace(0, 1, bins + 1))
    which = np.clip(np.searchsorted(edges, projection, side="right") - 1, 0, bins - 1)
    return {
        "mid": [float(projection[which == i].mean()) for i in range(bins)],
        "lo": [float(np.quantile(error[which == i], 0.1)) for i in range(bins)],
        "hi": [float(np.quantile(error[which == i], 0.9)) for i in range(bins)],
    }


def _fit_team(rows: Sequence[yards._ProjectionRow], stat: str) -> tuple[dict[str, Any], np.ndarray]:
    """The team settings, and each row's projection from a fit without its own season."""
    season, actual = np.array([row.game.season for row in rows]), _actual(rows, stat)
    best: tuple[float, float, np.ndarray] = (np.inf, 0.0, actual)
    for prior in PRIOR_GAMES:
        projection = np.empty(len(rows))
        for held_out in SEASONS:
            train = [row for row in rows if row.game.season != held_out]
            targets = _actual(train, stat)
            average = float(np.mean(targets))
            coef = np.linalg.lstsq(yards._team_features(train, stat, prior, average), targets, rcond=None)[0]
            test = [row for row in rows if row.game.season == held_out]
            projection[season == held_out] = yards._team_features(test, stat, prior, average) @ coef
        error = float(np.mean((projection - actual) ** 2))
        if error < best[0]:
            best = (error, prior, projection)
    _, prior, projection = best
    average = float(np.mean(actual))
    coef = np.linalg.lstsq(yards._team_features(rows, stat, prior, average), actual, rcond=None)[0]
    fit = {
        "prior_games": prior,
        "league_average": average,
        "coef": coef.tolist(),
        "range": _bands(projection, actual - projection),
    }
    print(f"team {stat}: prior_games={prior} squared error {best[0]:.1f}")
    return fit, projection


def _fit_player(rows: Sequence[yards._ProjectionRow], category: str, team_yards: np.ndarray) -> dict[str, Any]:
    columns = yards._CATEGORIES[category]
    volume = sum(row.game.totals[f"{category}_volume"] for row in rows)
    per_try = sum(row.game.totals[columns.team_yards] for row in rows) / volume
    players = [yards._player_history(row, category) for row in rows]
    lines = [
        [row.game.lines[category].get(a) for a in p.athlete_ids[p.projected].tolist()] for row, p in zip(rows, players)
    ]
    flat = [line for game in lines for line in game]
    has_line = np.array([line is not None for line in flat])
    actual = np.array([0.0 if line is None else line[1] for line in flat])
    best: tuple[float, dict[str, float], np.ndarray] = (np.inf, {}, actual)
    for decay, other, prior in SPLIT_GRID:
        split = {"decay": decay, "other_volume": other, "prior_volume": prior, "yards_per_try": per_try}
        projection = np.concatenate(
            [yards._split_team_yards(p, t, **split)[p.projected] for p, t in zip(players, team_yards)]
        )
        error = float(np.mean((projection - actual) ** 2))
        if error < best[0]:
            best = (error, split, projection)
    error, split, projection = best
    print(f"player {category}: n={len(actual)} {split} squared error {error:.1f}")
    return {"split": split, "range_if_plays": _bands(projection[has_line], (actual - projection)[has_line])}


def fit(data_dir: Path | None = None) -> dict[str, Any]:
    """Return the settings file's contents."""
    rows = [row for season in SEASONS for row in _load(season, data_dir)]
    team, projections = {}, {}
    for stat in yards._TEAM_YARDS:
        team[stat], projections[stat] = _fit_team(rows, stat)
    player = {c: _fit_player(rows, c, projections[columns.team_yards]) for c, columns in yards._CATEGORIES.items()}
    return {
        "trained_seasons": list(SEASONS),
        "n_team_games": len(rows),
        "held_out": "2025 and 2026 (projections), 2016 to 2019 (range_if_plays); all used up",
        "data": "espn_cfb_player_box, cfb_schedules and cfb_ratings_weekly releases as of 2026-12-24",
        "team": team,
        "player": player,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--out", type=Path, default=yards._PARAMS_PATH)
    args = parser.parse_args()
    args.out.write_text(json.dumps(fit(args.data_dir), indent=1) + "\n", encoding="utf-8")
