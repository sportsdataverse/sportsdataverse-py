"""Assess published and proposed basketball gates on held-out split-half refits.

Run python -m tools.impact_intervals --data SDV_ROOT --releases DOWNLOADS --out DIRECTORY.
The alternate split is the original review. The seeded split reassigns games
before every fit including the prior. It reuses seasons and is a sensitivity
check, not another independent sample of players or years.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import polars as pl

from tools import evaluate_impact_gates as gates

refit = gates.refit
FIX = refit.RESULTS
MIN_PLAYERS = 30


def project(frame: pl.DataFrame) -> pl.DataFrame:
    """Retain cross-season player clusters without publishing the source identifiers."""
    return (
        frame.sort("league", "metric", "part", "split", "season", "player_id")
        .with_columns(cluster=pl.col("player_id").rank("dense").over("league"))
        .drop("player_id")
    )


def collect(data: Path, releases: Path) -> pl.DataFrame:
    rows = []
    hashes = json.loads((FIX / "impact_sources.json").read_bytes())
    for league in gates.START:
        priors: dict[str, list[pl.DataFrame]] = {"alternate": [], "seeded": []}
        for year in (2024, *refit.TEST_SEASONS):
            path = releases / f"{league}_possessions_{year}.parquet"
            if hashlib.sha256(path.read_bytes()).hexdigest() != hashes[league]["releases"][str(year)]:
                raise ValueError(f"Digest mismatch for {path}")
            source = refit.load_pro(data, league, year, path)
            if source.poss["season"].unique().to_list() != [year] or not source.games:
                raise ValueError(f"Invalid season in {path}")
            for split, seed in (("alternate", None), ("seeded", refit.SEED)):
                pairs, priors[split] = gates.season(source, priors[split], seed=seed)
                if year != 2024:
                    rows.append(pairs)
            print(league, year, len(source.games), flush=True)
    return project(pl.concat(rows))


def interval(frame: pl.DataFrame) -> dict:
    """Resample whole players, carrying both seasons together. Condition on the fitted halves."""
    players, ids = np.unique(frame["cluster"].to_numpy(), return_inverse=True)
    row = {"pairs": frame.height, "players": len(players), "r": None, "lower": None, "upper": None}
    if len(players) < MIN_PLAYERS:
        return row
    x, y = frame["refit_0"].to_numpy(), frame["refit_1"].to_numpy()
    # Sufficient statistics let one player contribute multiple seasons to every draw.
    moments = np.stack([np.bincount(ids, weights=v) for v in (np.ones(len(x)), x, y, x * x, y * y, x * y)], axis=1)
    rng = np.random.default_rng(refit.SEED)
    draws = rng.integers(0, len(players), size=(refit.N_BOOT, len(players)))
    stats = np.vstack([moments.sum(axis=0), moments[draws].sum(axis=1)])
    n, sx, sy, xx, yy, xy = stats.T
    with np.errstate(divide="ignore", invalid="ignore"):
        rho = (n * xy - sx * sy) / np.sqrt((n * xx - sx**2) * (n * yy - sy**2))
    if not np.isfinite(rho).all():
        raise ValueError("Degenerate split-half resample")
    lo, hi = np.quantile(rho[1:], [0.025, 0.975])
    return {**row, "r": rho[0], "lower": lo, "upper": hi}


def assess(pairs: pl.DataFrame, curves: pl.DataFrame, *, defensive_seasons: bool = False) -> pl.DataFrame:
    """Estimate observed correlation above the floor, distinct from the fitted value at the floor."""
    keys = ["league", "metric", "part", "split", "season", "cluster"]
    if pairs.n_unique(keys) != pairs.height or set(pairs["season"]) != set(refit.TEST_SEASONS):
        raise ValueError("Expected unique players for each held-out league, metric, side, split and season")
    if (
        pairs.drop_nulls().height != pairs.height
        or set(pairs["provider"]) != {"NBA Stats"}
        or pairs.filter(pl.min_horizontal("n_0", "n_1") < 0).height
        or not pairs.select(pl.all_horizontal(pl.col("n_0", "n_1", "refit_0", "refit_1").is_finite()).all()).item()
    ):
        raise ValueError("Missing or non-finite player evidence")
    rows = []
    groups = pairs.partition_by(keys[:4], as_dict=True)
    for gate in gates.evaluate(curves).iter_rows(named=True):
        metric, part = next(
            (m, s)
            for m, (o, d) in gates.SIDES.items()
            for s, c in (("off", o), ("def", d), ("total", m))
            if c == gate["metric"]
        )
        minimum = gate["candidate"] or gate["published"]
        for split in ("alternate", "seeded"):
            key = gate["league"], metric, part, split
            frame = groups.pop(key, None)
            if frame is None or set(frame["season"]) != set(refit.TEST_SEASONS):
                raise ValueError(f"Missing split or season for {key}")
            eligible = frame.filter(pl.min_horizontal("n_0", "n_1") >= 25)
            centered = eligible.with_columns(
                (pl.col(c) - pl.col(c).mean().over("season")).alias(c) for c in ("refit_0", "refit_1")
            )
            selected = centered.filter(pl.min_horizontal("n_0", "n_1") >= minimum)
            if defensive_seasons:
                if part == "def":
                    for year in sorted(refit.TEST_SEASONS):
                        sample = selected.filter(season=year)
                        stats = interval(sample)
                        rows.append(
                            {
                                "league": gate["league"],
                                "metric": gate["metric"],
                                "split": split,
                                "threshold": minimum,
                                "season": year,
                                **stats,
                                "players_needed": max(0, MIN_PLAYERS - stats["players"]),
                            }
                        )
                continue
            rows.append(
                {
                    **gate,
                    "split": split,
                    "part": part,
                    "threshold": minimum,
                    "basis": "candidate" if gate["candidate"] else "published only",
                    **{"all_" + k: v for k, v in interval(centered).items()},
                    **interval(selected),
                }
            )
    if groups:
        raise ValueError("Unrecognized split-half groups")
    return pl.DataFrame(rows, infer_schema_length=None)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("data", "releases", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    pairs = collect(args.data, args.releases)
    curves = pl.read_csv(FIX / "impact_refits.csv")
    report = assess(pairs, curves)
    seasons = assess(pairs, curves, defensive_seasons=True)
    args.out.mkdir(parents=True, exist_ok=True)
    seasons.write_csv(args.out / "defensive_seasons.csv", float_precision=8)
    pairs.write_parquet(args.out / "impact_pairs.parquet")
    report.write_csv(args.out / "impact_intervals.csv", float_precision=8)


if __name__ == "__main__":
    main()
