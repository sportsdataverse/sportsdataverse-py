# tools/fit_nhl_goals_per_win.py
"""Fit ``LEAGUE_CONSTANTS["nhl"].goals_per_win``: the goals of season goal differential that go with one more win.

One row per club and season, ``wins = a + b * goal_diff`` by ordinary least squares, ``goals_per_win = 1 / b``.
Wins count overtime and shootout wins, and a shootout adds its one goal to the winner, as in the standings.

The shipped 6.596 was fitted on 2026-07-08 on the 2024-25 season by a script that is lost
(``dev/nhl_player_impact/fit_goals_per_win.py``). It grouped by the schedule's team name, which then held only
the city, so the Rangers and the Islanders became one "New York" club of 164 games. ``reproduce`` repeats that and
gives 6.596 again; ``fit`` keeps the 32 clubs apart and prints each season and the pooled slope (one intercept per
season). Neither changes the constant: the choice is a decision, because every published WAR divides by it.

Reads the ``nhl_schedules`` release (network, a few seconds), or the committed 2024-25 results with ``--results``.

Usage::

    uv run python tools/fit_nhl_goals_per_win.py reproduce
    uv run python tools/fit_nhl_goals_per_win.py fit --seasons 2022 2023 2024 2025 2026
    uv run python tools/fit_nhl_goals_per_win.py fit --seasons 2025 --results tests/fixtures/nhl_player_impact/results_2025.parquet
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.nhl.nhl_player_impact_constants import get_constants

SHIPPED_SEASON = 2025
#: The two clubs the lost script could not tell apart.
NEW_YORK = {"NYR": "New York", "NYI": "New York"}
RESULT_COLUMNS = ("game_id", "season", "home_team_abbr", "away_team_abbr", "home_score", "away_score")


@dataclass(frozen=True)
class GoalsPerWin:
    """One fit: ``value`` with its standard error (delta method), over ``rows`` club seasons."""

    value: float
    se: float
    rows: int


def regular_season_results(schedule: pl.DataFrame) -> pl.DataFrame:
    """The finished regular-season games of a ``load_nhl_schedule`` frame, ``RESULT_COLUMNS`` only."""
    games = schedule.filter(
        (pl.col("game_type") == "R")
        & pl.col("game_state").is_in(["OFF", "FINAL"])
        & (pl.col("home_score") != pl.col("away_score"))
    )
    return games.select(RESULT_COLUMNS).unique("game_id").sort("game_id")


def club_seasons(results: pl.DataFrame, *, merge_new_york: bool = False) -> pl.DataFrame:
    """Games, wins and goal differential of every club and season (``merge_new_york``: as the lost script)."""
    sides = [
        results.select(
            "season",
            club=pl.col(f"{side}_team_abbr"),
            goal_diff=(pl.col(f"{side}_score") - pl.col(f"{other}_score")).cast(pl.Int64),
        )
        for side, other in (("home", "away"), ("away", "home"))
    ]
    games = pl.concat(sides)
    if merge_new_york:
        games = games.with_columns(pl.col("club").replace(NEW_YORK))
    return (
        games.group_by("season", "club")
        .agg(games=pl.len(), wins=(pl.col("goal_diff") > 0).sum().cast(pl.Int64), goal_diff=pl.col("goal_diff").sum())
        .sort("season", "club")
    )


def goals_per_win(clubs: pl.DataFrame) -> GoalsPerWin:
    """``1 / b`` of wins on goal differential, with one intercept per season.

    Raises:
        ValueError: with fewer than three club seasons beyond the intercepts, or a slope that is not positive.
    """
    seasons = clubs["season"].n_unique()
    dof = clubs.height - seasons - 1
    if dof < 1:
        raise ValueError(f"{clubs.height} club seasons over {seasons} season(s) are too few to fit")
    centered = clubs.select(
        (pl.col(c) - pl.col(c).mean().over("season")).cast(pl.Float64) for c in ("goal_diff", "wins")
    )
    x, y = centered["goal_diff"].to_numpy(), centered["wins"].to_numpy()
    sxx = float(x @ x)
    slope = float(x @ y) / sxx if sxx else 0.0
    if slope <= 0:
        raise ValueError("wins do not rise with goal differential in these results")
    residual = y - slope * x
    se_slope = float(np.sqrt(residual @ residual / dof / sxx))
    return GoalsPerWin(1.0 / slope, se_slope / slope**2, clubs.height)


def _line(label: str, fit: GoalsPerWin, shipped: float) -> str:
    gap = fit.value - shipped
    return f"{label}: {fit.value:.3f} (SE {fit.se:.3f}, {fit.rows} club seasons), {gap:+.3f} from the shipped {shipped:.3f}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("command", choices=["fit", "reproduce"])
    ap.add_argument("--seasons", type=int, nargs="+", default=None, help="END years, e.g. 2025 = 2024-25 (fit only)")
    ap.add_argument("--results", type=Path, default=None, help="parquet of RESULT_COLUMNS instead of the release")
    args = ap.parse_args(argv)
    if args.command == "reproduce" and args.seasons:
        ap.error("reproduce always reads the season the shipped value was fitted on")
    seasons = [SHIPPED_SEASON] if args.command == "reproduce" else sorted(set(args.seasons or [SHIPPED_SEASON]))
    shipped = get_constants("nhl").goals_per_win

    if args.results is not None:
        results = pl.read_parquet(args.results).filter(pl.col("season").is_in(seasons))
    else:
        from sportsdataverse.nhl.nhl_loaders import load_nhl_schedule

        results = regular_season_results(load_nhl_schedule(seasons))
    missing = sorted(set(seasons) - set(results["season"].to_list()))
    if missing:  # a season left out would quietly change the pooled number
        print(f"no regular-season results for {missing}", file=sys.stderr)
        return 1

    if args.command == "reproduce":
        fit = goals_per_win(club_seasons(results, merge_new_york=True))
        print(_line(f"{SHIPPED_SEASON}, New York merged", fit, shipped))
        return 0 if round(fit.value, 3) == shipped else 1
    clubs = club_seasons(results)
    for season in seasons:
        print(_line(str(season), goals_per_win(clubs.filter(pl.col("season") == season)), shipped))
    if len(seasons) > 1:
        print(_line(f"pooled {seasons[0]}-{seasons[-1]}", goals_per_win(clubs), shipped))
    return 0


if __name__ == "__main__":
    sys.exit(main())
