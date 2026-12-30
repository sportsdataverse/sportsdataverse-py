"""Fit the chance-of-playing trees behind ``nba_projected_box`` (``nba/models/nba_play_chance.npz``).

The rows and inputs are the ones the package builds when it projects, so there is one definition of
each: players on a team's last roster, after the team's third game, not listed Out on the last report
before tip-off. The target is whether the player played.

    uv run --with scikit-learn python tools/models/nba_projected_box/train_play_chance.py --out trees.npz

reads the ``nba_stats_player_game_logs`` and ``nba_stats_injury_report`` releases, fits 2021-22 to
2023-24 and prints the Brier score of the fresh trees and of the shipped ones on ``--score`` seasons.
Without ``--out`` nothing is written.

The settings (400 trees, rate 0.03, 31 leaves, 50 rows a leaf, L2 1) were picked on the training
seasons. 2024-25 and 2025-26 were scored once with them and can't pick anything again.

The shipped file is the fit those two seasons scored, so it is not byte-for-byte what this writes. That
fit also counted the old team's game on the day a traded player first played for the new one as missed.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import TypedDict

import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingClassifier

from sportsdataverse.nba.nba_loaders import load_nba_stats_injury_report, load_nba_stats_player_game_logs
from sportsdataverse.nba.nba_projected_box import (
    _final_reports,
    _play_inputs,
    _play_prob,
    _player_games,
    _regular_season,
    _rotation,
)

TRAIN = (2022, 2023, 2024)
SETTINGS = {
    "max_iter": 400,
    "learning_rate": 0.03,
    "max_leaf_nodes": 31,
    "min_samples_leaf": 50,
    "l2_regularization": 1.0,
    "early_stopping": False,
    "random_state": 0,
}


def season_rows(season: int) -> tuple[np.ndarray, np.ndarray]:
    """Inputs and target of one season, named by the year it ends."""
    logs = _regular_season(load_nba_stats_player_game_logs([season - 1]))
    reports = _final_reports(load_nba_stats_injury_report([season - 1]))
    d = _rotation(_player_games(logs, {}, reports, []))
    return _play_inputs(d), d.select(pl.col("actual_min").is_not_null()).to_series().to_numpy()


class _TreeArrays(TypedDict):
    baseline: np.ndarray
    offset: np.ndarray
    feature: np.ndarray
    threshold: np.ndarray
    left: np.ndarray
    right: np.ndarray
    leaf: np.ndarray
    missing_left: np.ndarray
    value: np.ndarray


def trees(model: HistGradientBoostingClassifier) -> _TreeArrays:
    """The fitted trees as flat arrays: ``offset`` is where each tree starts, children count from there."""
    nodes = [stage[0].nodes for stage in model._predictors]
    flat = np.concatenate(nodes)
    return {
        "baseline": np.asarray(model._baseline_prediction, dtype=float).ravel(),
        "offset": np.r_[0, np.cumsum([len(n) for n in nodes])].astype(np.int32),
        "feature": flat["feature_idx"].astype(np.int8),
        "threshold": flat["num_threshold"].astype(float),
        "left": flat["left"].astype(np.int16),
        "right": flat["right"].astype(np.int16),
        "leaf": flat["is_leaf"].astype(bool),
        "missing_left": flat["missing_go_to_left"].astype(bool),
        "value": flat["value"].astype(float),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, help="write the fitted trees here")
    ap.add_argument("--score", type=int, nargs="*", default=[], help="seasons to score, by the year they end")
    args = ap.parse_args()
    x, y = (np.concatenate(part) for part in zip(*(season_rows(s) for s in TRAIN), strict=True))
    model = HistGradientBoostingClassifier(**SETTINGS).fit(x, y)
    print(f"fitted on {len(y):,} rows of {TRAIN}, share who played {y.mean():.4f}")
    shipped = _play_prob(x)
    print(
        f"largest change from the shipped trees on those rows: {np.abs(model.predict_proba(x)[:, 1] - shipped).max():.4f}"
    )
    for season in args.score:
        xs, ys = season_rows(season)
        fresh = ((model.predict_proba(xs)[:, 1] - ys) ** 2).mean()
        print(f"{season}: {len(ys):,} rows, Brier {fresh:.5f}, shipped {((_play_prob(xs) - ys) ** 2).mean():.5f}")
    if args.out:
        np.savez_compressed(args.out, **trees(model))


if __name__ == "__main__":
    main()
