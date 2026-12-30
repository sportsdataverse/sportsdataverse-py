"""Fit the NFL player-prop constants, or show that the shipped ones come out again.

Rewritten on December 30, 2026 for ``dev/nfl_prediction/fit_props.py`` (July 2026), which was never committed, from the
note beside ``PROP_CONSTANTS``. The player games are the committed fixture ``player_stats_2023.parquet`` (nflverse, the
2023 season with its playoffs).

    priors   2023 means by position, per game and per attempt, carry or target
    kappas   shrinkage of each stat family: least error on next week's yards over 2, 3, 4, 5, 6, 8 and 10 games
    spreads  standard deviation of the finished projection's errors, weeks 6 to 18 (reads nflverse's 2023 plays and
             schedule for the opponent ratings, so it needs the network)

    uv run python tools/models/nfl_prediction/fit_props.py            # all three
    uv run python tools/models/nfl_prediction/fit_props.py priors kappas

Exits 1 when a shipped value is not what the rule gives. Nothing is written: a refit whose numbers change is the owner's
decision. The error keeps falling below 2 games (by under 1.6%), and 2 was kept as the floor of the grid.
"""

from __future__ import annotations

import argparse
import importlib
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

import polars as pl

from sportsdataverse.nfl.nfl_prediction_constants import PROP_CONSTANTS, PropConfig

props = importlib.import_module("sportsdataverse.nfl.nfl_player_props")  # the package exports a function by this name

FIXTURE = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "nfl_prediction" / "player_stats_2023.parquet"
SHIPPED = PROP_CONSTANTS["modern"]
WEEKS = range(6, 19)
KAPPAS = (2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0)
#: family: (positions, usage, rate, yards)
FAMILIES = {
    "shrink_pass": (("QB",), "exp_attempts", "ypa", "passing_yards"),
    "shrink_rush": (("RB",), "exp_carries", "ypc", "rushing_yards"),
    "shrink_rec": (("WR", "TE"), "exp_targets", "ypt", "receiving_yards"),
}
#: nflverse has revised its expected points since the July fit, so the ratings behind the spreads moved a little:
#: 87.39, 28.20 and 28.96 on December 30, 2026 against 87.82, 28.22 and 29.02.
SPREAD_TOLERANCE = 0.01


def fit_priors(games: pl.DataFrame) -> bool:
    """League means of 2023 by position."""
    ok = True
    for pos, ships in SHIPPED.pos_priors.items():
        rows = games.filter(pl.col("position") == pos)
        total = {c: float(rows[c].sum()) for c in rows.columns if rows[c].dtype.is_numeric()}
        fit = {
            "attempts": total["attempts"] / rows.height,
            "ypa": total["passing_yards"] / total["attempts"],
            "pass_td_rate": total["passing_tds"] / total["attempts"],
            "carries": total["carries"] / rows.height,
            "ypc": total["rushing_yards"] / total["carries"],
            "rush_td_rate": total["rushing_tds"] / total["carries"],
            "targets": total["targets"] / rows.height,
            "ypt": total["receiving_yards"] / total["targets"],
            "rec_td_rate": total["receiving_tds"] / total["targets"],
        }
        same = {k: round(v, 4) for k, v in fit.items()} == ships
        ok &= same
        print(f"priors {pos}: {rows.height} player games {'ok' if same else f'DIFFER: {fit} ships {ships}'}")
    return ok


def _next_week_error(games: pl.DataFrame, family: str, config: PropConfig) -> float:
    positions, usage, rate, yards = FAMILIES[family]
    missed = []
    with mock.patch.dict(PROP_CONSTANTS, {"modern": config}):
        for week in WEEKS:
            told = props.player_usage_efficiency(games, as_of_week=week).filter(pl.col("position").is_in(positions))
            came = games.filter(pl.col("week") == week).select("player_id", came=yards)
            missed.append(
                told.select("player_id", said=pl.col(usage) * pl.col(rate))
                .join(came, on="player_id")
                .select((pl.col("said") - pl.col("came")).abs())
            )
    return float(pl.concat(missed).to_series().mean())


def fit_kappas(games: pl.DataFrame) -> bool:
    """Shrinkage with the least error on the next week, from games before it only."""
    ok = True
    for family in FAMILIES:
        trials: dict[float, dict[str, Any]] = {k: {family: k} for k in KAPPAS}
        errors = {k: _next_week_error(games, family, replace(SHIPPED, **trial)) for k, trial in trials.items()}
        best, ships = min(errors, key=errors.__getitem__), getattr(SHIPPED, family)
        ok &= best == ships
        print(
            f"kappas {family}: fit {best} ships {ships} {'ok' if best == ships else 'DIFFERS'} "
            f"{ ({k: round(v, 3) for k, v in errors.items()}) }"
        )
    return ok


def fit_spreads(games: pl.DataFrame) -> bool:
    """Spread of the errors of the projection as served: usage, rate, opponent and game script."""
    with mock.patch.object(props, "load_nfl_player_stats", lambda *_, **__: games):
        told = props.nfl_player_props(2023).filter(pl.col("week").is_between(WEEKS[0], WEEKS[-1]))
    ok = True
    for stat, ships in SHIPPED.proj_sds.items():
        came = games.select("player_id", "week", came=stat)
        pairs = told.filter(pl.col("stat") == stat).join(came, on=["player_id", "week"])
        spread = float((pairs["came"] - pairs["proj_mean"]).std())
        same = abs(spread / ships - 1) <= SPREAD_TOLERANCE
        ok &= same
        print(f"spreads {stat}: fit {spread:.4f} n={pairs.height}; ships {ships} {'ok' if same else 'DIFFERS'}")
    return ok


FITS = {"priors": fit_priors, "kappas": fit_kappas, "spreads": fit_spreads}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("fits", nargs="*", help=f"which to run: {', '.join(FITS)} (default all)")
    chosen = parser.parse_args(argv).fits or list(FITS)
    if unknown := set(chosen) - set(FITS):
        parser.error(f"unknown: {', '.join(sorted(unknown))}")
    games = pl.read_parquet(FIXTURE)
    return 0 if all([FITS[name](games) for name in chosen]) else 1


if __name__ == "__main__":
    sys.exit(main())
