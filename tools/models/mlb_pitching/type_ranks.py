"""Describe signed Plus ranks by type on previously scored holdouts. Never promotes a model.

Run python -m tools.models.mlb_pitching.type_ranks DOWNLOADS CANDIDATES > ranks.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl
from scipy.sparse import csr_matrix

from tools.models.mlb_pitching import evaluate as ev
from tools.models.mlb_pitching import forward_review as review
from tools.models.mlb_pitching import refit


def _summary(values: np.ndarray) -> dict:
    if not np.isfinite(values).all():
        raise ValueError("Undefined game-resampled rank")
    return {"rho": float(values[0]), "interval": np.quantile(values[1:], [0.025, 0.975]).tolist()}


def _weighted_totals(
    values: np.ndarray,
    pitcher_index: np.ndarray,
    game_index: np.ndarray,
    n_pitchers: int,
    weights: np.ndarray,
) -> np.ndarray[tuple[int, int], np.dtype[np.float64]]:
    """Aggregate pitcher-by-game values into draw-by-pitcher totals, including the observed draw."""
    matrix = csr_matrix((values, (pitcher_index, game_index)), shape=(n_pitchers, weights.shape[0]))
    totals: np.ndarray[tuple[int, int], np.dtype[np.float64]] = np.asarray(matrix @ weights, dtype=np.float64).T
    return totals


def by_type(rows: pl.DataFrame, board: pl.DataFrame) -> dict:
    """Resample whole games jointly across pitchers, keeping the external season board fixed."""
    if rows.n_unique(refit.KEY) != rows.height or rows.drop_nulls(refit.KEY).height != rows.height:
        raise ValueError("Expected a unique game and event identity for each pitch")
    if rows["pitch_type"].n_unique() > 1:
        raise ValueError("Expected a single pitch type")
    paired = ev._arsenals(rows).join(board, on=ev.KEYS, validate="1:1")
    matched = paired.filter(pl.col("n") == pl.col("pitches"), pl.col("n") == pl.col("source_n")).sort(ev.KEYS)
    report: dict = {"matched": paired.height, "equal_counts": matched.height}
    if matched.height < 3:
        return report
    if not matched["run_value_per_100"].is_finite().fill_null(False).all():
        raise ValueError("Expected one pitch type and finite pitcher rates")

    games = (
        rows.join(matched.select(ev.KEYS), on=ev.KEYS, how="semi")
        .group_by("pitcher", "game_pk")
        .agg(pl.len().alias("n"), pl.col(*ev.SIDES, "run_value").sum())
        .sort("pitcher", "game_pk")
    )
    pitchers, i = np.unique(games["pitcher"].to_numpy(), return_inverse=True)
    labels, j = np.unique(games["game_pk"].to_numpy(), return_inverse=True)
    # The dense Savant vector below must have exactly the same axis as each sparse product.
    if not np.array_equal(pitchers, matched["pitcher"].to_numpy()):
        raise ValueError("Pitcher order must match the paired rates")
    if len(labels) < 2:
        raise ValueError("Expected multiple games")
    rng = np.random.default_rng(1093)
    draws = rng.multinomial(len(labels), np.full(len(labels), 1 / len(labels)), size=2000)
    weights = np.vstack((np.ones(len(labels)), draws)).T

    def total(key: str) -> np.ndarray:
        return _weighted_totals(games[key].to_numpy(), i, j, len(pitchers), weights)

    n = total("n")
    report["incomplete_draws"] = int((n == 0).any(axis=1).sum())
    if report["incomplete_draws"]:
        # Never discard a failed draw or silently change the pitchers used for a rank.
        return report
    old, new = (total(side) / n for side in ev.SIDES)
    report["games"] = len(labels)
    targets = {
        "savant": np.broadcast_to(matched["run_value_per_100"].to_numpy(), n.shape),
        "event_prevention": -100 * total("run_value") / n,
    }
    for name, target in targets.items():
        shipped, candidate = (review._rho(side, target) for side in (old, new))
        report[name] = {
            "shipped": _summary(shipped),
            "candidate": _summary(candidate),
            "change": _summary(candidate - shipped),
        }
    return report


def centering(early: pl.DataFrame, late: pl.DataFrame) -> dict:
    """Partition change in the candidate mean using midpoint weights on shared types."""

    def weights(frame: pl.DataFrame) -> tuple[dict, dict]:
        share = {k: n / frame["n"].sum() for k, n in frame.select("pitch_type", "n").iter_rows()}
        mean = dict(frame.select("pitch_type", "candidate").iter_rows())
        return share, mean

    a, x = weights(early)
    b, y = weights(late)
    shared = a.keys() & b.keys()
    mix = sum((b[k] - a[k]) * ((x[k] + y[k]) / 2 - 100) for k in shared)
    within = sum((a[k] + b[k]) * (y[k] - x[k]) / 2 for k in shared)
    entered = sum(b[k] * (y[k] - 100) for k in b.keys() - shared)
    exited = sum(a[k] * (x[k] - 100) for k in a.keys() - shared)
    return {"mix": mix, "within": within, "entry_minus_exit": entered - exited}


def audit(downloads: Path, candidates: Path) -> dict:
    """Verify registered model cards and the original full-sample checks before subsetting."""
    cards = review._registered(candidates)
    results: dict = {}
    groups = {}
    for year, path in review._references(ev.FIX).items():
        raw = review._load(downloads, year)
        board = pl.read_parquet(path).join(
            raw.group_by(ev.KEYS).len(name="source_n"), on=ev.KEYS, how="left", validate="1:1"
        )
        reports = {}
        for model, features in refit.FEATURES.items():
            eligible = refit.complete(raw, features).sort(refit.KEY)
            card = cards[model]
            if (
                "ordered_inputs_sha256" in card
                and refit.input_digests(eligible, features) != card["ordered_inputs_sha256"][str(year)]
            ):
                raise ValueError("Changed ordered holdout inputs")
            scored = ev.score(eligible, model, candidates)
            full = review._season(model, year, scored, board, card)
            groups[model, year] = scored.group_by("pitch_type").agg(pl.len().alias("n"), pl.col("candidate").mean())
            types = {
                kind: by_type(scored.filter(pitch_type=kind), board) for kind in sorted(board["pitch_type"].unique())
            }
            if sum(row["matched"] for row in types.values()) != full["matched"]:
                raise ValueError("Pitch types do not reconcile to the registered sample")
            reports[model] = {"candidate_sha256": card["sha256"], "overall": full, "types": types}
        results[year] = reports
    shifts = {}
    for model in refit.FEATURES:
        movement = centering(groups[model, 2025], groups[model, 2026])
        means = [results[year][model]["overall"]["candidate"]["mean_plus"] for year in review.YEARS]
        np.testing.assert_allclose(sum(movement.values()), means[1] - means[0], atol=1e-10, rtol=0)
        shifts[model] = movement
    return {"seasons": results, "candidate_mean_change": shifts}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("downloads", type=Path)
    parser.add_argument("candidates", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit(args.downloads, args.candidates), indent=2, allow_nan=False))
