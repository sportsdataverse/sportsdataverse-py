"""Fit the NFL season-projection constants, or show that the shipped ones come out again.

Rewritten on December 30, 2026 for four scripts of July 8, 2026 that were never committed
(``dev/nfl_projection/fit_{shrinkage,availability,fantasy_calibration,draft_lambda}.py``), from the notes beside the
constants. It reads the committed fixtures in ``tests/fixtures/nfl_projection`` (nflverse, 2020-2023, regular season,
and the draft classes of 2000-2019), so it needs no network. The 2024 holdout is never read.

    shrinkage     recency weights, aging damping and shrinkage k of each position
    availability  base availability, EB_PRIOR_SEASONS and AVAIL_RECAL
    fantasy       fp_calibration (uses the shrinkage constants as shipped)
    draft         DEFAULT_LAM of the draft model

    uv run python tools/models/nfl_projection/fit_constants.py            # all four, about two minutes
    uv run python tools/models/nfl_projection/fit_constants.py fantasy draft

Each step prints what it fits beside what ships and exits 1 when the shipped value is not what the rule gives. Nothing
is written: a refit whose numbers change is the owner's decision.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import replace
from pathlib import Path
from unittest import mock

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar

from sportsdataverse.nfl import nfl_availability, nfl_draft_model, nfl_projection
from sportsdataverse.nfl.nfl_projection_constants import (
    POSITION_CONSTANTS,
    PositionConstants,
    as_of_season_split,
    spearman_corr,
)

FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "nfl_projection"
POSITIONS = ("QB", "RB", "WR", "TE")
#: Each fold projects a season from the ones before it: 2022 from 2020-21, 2023 from 2020-22.
FOLDS = (2022, 2023)
MIN_GAMES = 8
TEAM_GAMES = 17

RECENCY_WEIGHTS = (
    (5.0, 4.0, 3.0),
    (3.0, 2.0, 1.0),
    (4.0, 2.0, 1.0),
    (2.0, 1.0, 0.0),
    (3.0, 1.0, 0.0),
    (1.0, 0.0, 0.0),
)
AGING_DAMPING = (0.0, 0.5, 1.0)
K_BOUNDS = (0.01, 400.0)
#: The error is flat near its minimum, so k is held to its error, not to its digits (WR: 3.18 and 3.26 differ by 0.0001).
MAE_TOLERANCE = 0.001

EB_PRIOR_GRID = (0.1, 0.25, 0.485, 0.75, 1.0, 1.5)
LAMBDA_GRID = (1.0, 10.0, 30.0, 100.0, 300.0, 1000.0)
DRAFT_CLASSES = range(2008, 2015)
#: Take the smallest lambda within this much of the best rank correlation: a stronger one flattens hit_prob. The lost
#: script called 100 the knee of this curve without giving its rule (0.5490 at 100 and 0.5522 at 1000 then, 0.5510 and
#: 0.5548 here).
LAMBDA_PLATEAU = 0.005


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / name)


def _realized(weekly: pl.DataFrame, season: int) -> pl.DataFrame:
    return (
        weekly.filter(pl.col("season") == season)
        .group_by("player_id")
        .agg(games=pl.col("week").n_unique(), points=pl.col("fantasy_points_ppr").sum())
        .filter(pl.col("games") >= MIN_GAMES)
        .with_columns(ppg=pl.col("points") / pl.col("games"))
    )


def fit_shrinkage() -> bool:
    """Least pooled as-of error of points per game, over the weights and damping above and k from 0.01 to 400."""
    weekly = _read("player_stats_2020_2023.parquet")
    rates = nfl_projection.season_player_rates(weekly, _read("rosters_2020_2023.parquet"))
    ok = True
    for pos in POSITIONS:
        folds = []
        for target in FOLDS:
            seen = as_of_season_split(rates, target).filter(pl.col("position_group") == pos)
            curve = nfl_projection.aging_curve(seen, position_group=pos)
            folds.append((target, seen, curve, _realized(weekly, target)))
        shipped = POSITION_CONSTANTS[pos]

        def error(consts: PositionConstants, folds: list = folds) -> float:
            missed = []
            for target, seen, curve, realized in folds:
                blend = nfl_projection._aging_ratio(
                    nfl_projection._marcel_blend(seen, value_cols=["ppg"], consts=consts),
                    curve,
                    base_age=consts.aging_base_age,
                    target_season=target,
                    damping=consts.aging_damping,
                )
                told = blend.select("player_id", said=pl.col("_blend_ppg") * pl.col("aging_mult"))
                missed.append(told.join(realized, on="player_id").select((pl.col("said") - pl.col("ppg")).abs()))
            return float(pl.concat(missed).to_series().mean())  # type: ignore[arg-type]

        best = (np.inf, shipped)
        for weights in RECENCY_WEIGHTS:
            for damping in AGING_DAMPING:
                trial = replace(shipped, recency_weights=weights, aging_damping=damping)
                fit = minimize_scalar(
                    lambda k, trial=trial: error(replace(trial, shrinkage_k=float(k))),
                    bounds=K_BOUNDS,
                    method="bounded",
                )
                if fit.fun < best[0]:
                    best = (float(fit.fun), replace(trial, shrinkage_k=float(fit.x)))
        ships, found = error(shipped), best[1]
        same = ships - best[0] <= MAE_TOLERANCE
        ok &= same
        print(
            f"shrinkage {pos}: fit w={found.recency_weights} damping={found.aging_damping} k={found.shrinkage_k:.2f} "
            f"MAE {best[0]:.4f}; ships w={shipped.recency_weights} damping={shipped.aging_damping} "
            f"k={shipped.shrinkage_k} MAE {ships:.4f} {'ok' if same else 'DIFFERS'}"
        )
    return ok


def fit_availability() -> bool:
    """Position means of 2021-2023, then the prior strength by leave-one-fold-out error and a line over both folds."""
    seasons = nfl_availability.season_availability(
        _read("snap_counts_2020_2023.parquet"),
        _read("rosters_2020_2023.parquet"),
        team_games=TEAM_GAMES,
        player_ids=_read("ff_playerids_bridge.parquet"),
    )
    ok = True
    recent = seasons.filter(pl.col("season") >= 2021)
    for pos in POSITIONS:
        rate = float(recent.filter(pl.col("position") == pos)["availability_rate"].mean())  # type: ignore[arg-type]
        ships = POSITION_CONSTANTS[pos].base_availability
        ok &= round(rate, 4) == ships
        print(f"availability {pos}: base {rate:.4f}, ships {ships}")

    def folds(prior: float) -> list[pl.DataFrame]:
        """Raw rate and what came, for players with 8 or more games in the last season a fold sees."""
        out = []
        for target in FOLDS:
            seen = as_of_season_split(seasons, target).sort("season")
            players = seen.group_by("player_id").agg(
                pl.col("games_available").sum().alias("played"),
                pl.len().alias("seasons"),
                pl.col("position").drop_nulls().last(),
                pl.col("season").last(),
                pl.col("games_available").last().alias("latest"),
            )
            players = players.filter((pl.col("season") == target - 1) & (pl.col("latest") >= MIN_GAMES))
            base = pl.Series(
                [
                    POSITION_CONSTANTS.get(p, POSITION_CONSTANTS["DEFAULT"]).base_availability
                    for p in players["position"]
                ]
            )
            raw = (players["played"] + prior * base * TEAM_GAMES) / ((players["seasons"] + prior) * TEAM_GAMES)
            came = seasons.filter(pl.col("season") == target).select("player_id", came="availability_rate")
            out.append(players.select("player_id", raw=raw).join(came, on="player_id"))
        return out

    scores: dict[float, float] = {}
    for prior in EB_PRIOR_GRID:
        pair = folds(prior)
        missed = []
        for i, fold in enumerate(pair):
            slope, start = np.polyfit(pair[1 - i]["raw"], pair[1 - i]["came"], 1)
            missed.append(TEAM_GAMES * np.abs(start + slope * fold["raw"].to_numpy() - fold["came"].to_numpy()))
        scores[prior] = float(np.concatenate(missed).mean())
    prior = min(scores, key=scores.__getitem__)
    pooled = pl.concat(folds(prior))
    slope, start = np.polyfit(pooled["raw"], pooled["came"], 1)
    recal = (round(float(start), 4), round(float(slope), 4))
    same = prior == nfl_availability.EB_PRIOR_SEASONS and np.allclose(recal, nfl_availability.AVAIL_RECAL, atol=2e-4)
    print(f"availability prior: games MAE by k { ({k: round(v, 4) for k, v in scores.items()}) }")
    print(
        f"availability prior: fit {prior} and line {recal}; ships {nfl_availability.EB_PRIOR_SEASONS} and "
        f"{nfl_availability.AVAIL_RECAL} {'ok' if same else 'DIFFERS'}"
    )
    return bool(ok and same)


def fit_fantasy() -> bool:
    """Least-squares line from raw projected season points to the points that came, 8 or more games, both folds."""
    weekly, rosters = _read("player_stats_2020_2023.parquet"), _read("rosters_2020_2023.parquet")
    with (
        mock.patch.object(nfl_projection, "load_nfl_player_stats", lambda *_, **__: weekly),
        mock.patch.object(nfl_projection, "load_nfl_rosters", lambda *_, **__: rosters),
    ):
        pairs = pl.concat(
            nfl_projection.nfl_fantasy_projection(list(range(2020, t)), t, calibrate=False).join(
                _realized(weekly, t), on="player_id"
            )
            for t in FOLDS
        )
    ok = True
    for pos in POSITIONS:
        rows = pairs.filter(pl.col("position_group") == pos)
        slope, start = np.polyfit(rows["proj_fantasy_points"], rows["points"], 1)
        ships = POSITION_CONSTANTS[pos].fp_calibration
        same = bool(np.allclose((start, slope), ships, atol=2e-4))
        ok &= same
        print(
            f"fantasy {pos}: fit ({start:.4f}, {slope:.4f}) n={rows.height}; ships {ships} {'ok' if same else 'DIFFERS'}"
        )
    return ok


def fit_draft() -> bool:
    """Smallest ridge strength on the plateau of the pooled rank correlation, draft classes 2008 to 2014."""
    classes = _read("draft_matured.parquet").with_columns(
        pl.col(c).is_null().cast(pl.Int8).alias(f"{c}_imputed") for c in nfl_draft_model.MEASURABLES
    )
    scores: dict[float, float] = {}
    for lam in LAMBDA_GRID:
        scored = pl.concat(nfl_draft_model.project_draft_class(classes, year, lam=lam) for year in DRAFT_CLASSES)
        pairs = scored.join(classes.select("gsis_id", "season", "car_av").unique("gsis_id"), on="gsis_id")
        scores[lam] = float(spearman_corr(pairs["car_av"].to_numpy(), pairs["pred_car_av"].to_numpy()))
    knee = min(lam for lam, r in scores.items() if r >= max(scores.values()) - LAMBDA_PLATEAU)
    same = knee == nfl_draft_model.DEFAULT_LAM
    print(f"draft: pooled Spearman by lambda { ({k: round(v, 4) for k, v in scores.items()}) }")
    print(f"draft: plateau starts at {knee}; ships {nfl_draft_model.DEFAULT_LAM} {'ok' if same else 'DIFFERS'}")
    return same


FITS = {"shrinkage": fit_shrinkage, "availability": fit_availability, "fantasy": fit_fantasy, "draft": fit_draft}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("fits", nargs="*", help=f"which to run: {', '.join(FITS)} (default all)")
    chosen = parser.parse_args(argv).fits or list(FITS)
    if unknown := set(chosen) - set(FITS):
        parser.error(f"unknown: {', '.join(sorted(unknown))}")
    return 0 if all([FITS[name]() for name in chosen]) else 1


if __name__ == "__main__":
    sys.exit(main())
