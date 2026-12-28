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

from tools import check_refit_reliability as refit
from tools import evaluate_impact_gates as gates

FIX = refit.RESULTS
MIN_PLAYERS = 30


def project(frame: pl.DataFrame) -> pl.DataFrame:
    """Retain cross-season player clusters without publishing the source identifiers."""
    return (
        frame.sort("league", "metric", "part", "split", "season", "player_id")
        .with_columns(cluster=pl.col("player_id").rank("dense").over("league"))
        .drop("player_id")
    )


def _verify_period(source: refit.ProData, partial_nba: Path) -> None:
    """Verify the producer's snapshot and the complete-lineup sample separately."""
    from tools.verified_nba_release import load

    manifest = json.loads((FIX / "defensive_sources.json").read_bytes())
    for name, digest in manifest["partial_nba"].items():
        if hashlib.sha256((partial_nba / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Partial-season digest mismatch for {name}")
    verified, games, _ = load(partial_nba, 2027, published=True)
    # load_pro uses complete lineups throughout the study, including this period.
    eligible = verified.drop_nulls(["points", *refit.OFF, *refit.DEF])
    if source.poss.height != eligible.height or set(source.games) != set(games["game_id"]):
        raise ValueError("Verified game or possession sample changed")
    for logs in (source.players, source.teams):
        if set(source.games).difference(logs["game_id"]):
            raise ValueError("Missing game in NBA logs")


def _role_pairs(pairs: pl.DataFrame, bio: pl.DataFrame) -> pl.DataFrame:
    """Keep unmatched player-index rows in their own group."""
    position = pl.col("position_num")
    roles = bio.select(
        "player_id",
        role=pl.when(position <= 2.5)
        .then(pl.lit("backcourt"))
        .when(position >= 3.5)
        .then(pl.lit("frontcourt"))
        .otherwise(pl.lit("unknown")),
    )
    return (
        pairs.filter(part="def")
        .join(roles, on="player_id", how="left", validate="m:1")
        .with_columns(pl.col("role").fill_null("unknown"))
    )


def collect(data: Path, releases: Path, *, partial_nba: Path | None = None, wnba_history: bool = False) -> pl.DataFrame:
    """The optional defense study uses a verified in-season snapshot and player-index positions."""
    rows = []
    if wnba_history and partial_nba is not None:
        raise ValueError("Keep historical WNBA diagnostics separate from the holdout")
    manifest = "wnba_history_sources.json" if wnba_history else "impact_sources.json"
    hashes = json.loads((FIX / manifest).read_bytes())
    for league in ["wnba"] if wnba_history else gates.START:
        priors: dict[str, list[pl.DataFrame]] = {"alternate": [], "seeded": []}
        years = [2020, 2021, 2022, 2023] if wnba_history else [2024, *refit.TEST_SEASONS]
        if partial_nba is not None and league == "nba":
            years.append(2027)
        for year in years:
            path = releases / f"{league}_possessions_{year}.parquet"
            if year == 2027 and partial_nba is not None:
                path = partial_nba / path.name
            elif hashlib.sha256(path.read_bytes()).hexdigest() != hashes[league]["releases"][str(year)]:
                raise ValueError(f"Digest mismatch for {path}")
            source = refit.load_pro(data, league, year, path)
            if source.poss["season"].unique().to_list() != [year] or not source.games:
                raise ValueError(f"Invalid season in {path}")
            if year == 2027 and partial_nba is not None:
                _verify_period(source, partial_nba)
            for split, seed in (("alternate", None), ("seeded", refit.SEED)):
                pairs, priors[split] = gates.season(source, priors[split], seed=seed)
                if year != years[0]:
                    rows.append(_role_pairs(pairs, source.bio) if wnba_history or partial_nba is not None else pairs)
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


GROUPS = ["league", "metric", "part", "split"]
ROLES = ("backcourt", "frontcourt", "unknown")


def _validate(pairs: pl.DataFrame, years: set[int]) -> None:
    keys = [*GROUPS, "season", "cluster"]
    if pairs.n_unique(keys) != pairs.height or set(pairs["season"]) != years:
        raise ValueError("Expected unique players for each requested league, metric, side, split and season")
    if (
        pairs.drop_nulls().height != pairs.height
        or set(pairs["provider"]) != {"NBA Stats"}
        or pairs.filter(pl.min_horizontal("n_0", "n_1") < 0).height
        or not pairs.select(pl.all_horizontal(pl.col("n_0", "n_1", "refit_0", "refit_1").is_finite()).all()).item()
    ):
        raise ValueError("Missing or non-finite player evidence")


def _select(frame: pl.DataFrame, minimum: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Center by season before any floor or role selection."""
    eligible = frame.filter(pl.min_horizontal("n_0", "n_1") >= 25)
    centered = eligible.with_columns(
        (pl.col(c) - pl.col(c).mean().over("season")).alias(c) for c in ("refit_0", "refit_1")
    )
    selected = centered.filter(pl.min_horizontal("n_0", "n_1") >= minimum)
    return centered, selected


def defensive_roles(pairs: pl.DataFrame, curves: pl.DataFrame, *, wnba_history: bool = False) -> pl.DataFrame:
    """Compute each role, split and period separately. Historical data cannot qualify a holdout."""
    _validate(pairs, {2021, 2022, 2023} if wnba_history else {*refit.TEST_SEASONS, 2027})
    if wnba_history and set(pairs["league"]) != {"wnba"}:
        raise ValueError("Historical diagnostics only cover WNBA")
    if set(pairs["role"]).difference(ROLES):
        raise ValueError("Unknown player role")
    groups = pairs.partition_by(GROUPS, as_dict=True)
    defense = {d: m for m, (_, d) in gates.SIDES.items()}
    rows = []
    for gate in gates.evaluate(curves).iter_rows(named=True):
        metric = defense.get(gate["metric"])
        if not metric:
            continue
        minimum = gate["candidate"] or gate["published"]
        league = gate["league"]
        if wnba_history and league != "wnba":
            continue
        years = {2021, 2022, 2023} if wnba_history else set(refit.TEST_SEASONS)
        if league == "nba":
            years.add(2027)
        for split in ("alternate", "seeded"):
            key = league, metric, "def", split
            frame = groups.pop(key, None)
            if frame is None or set(frame["season"]) != years:
                raise ValueError(f"Missing or unexpected defensive period for {key}")
            _, selected = _select(frame, minimum)
            for year in sorted(years):
                period = selected.filter(season=year)
                for role in ("all", *ROLES):
                    sample = period if role == "all" else period.filter(role=role)
                    stats = interval(sample)
                    rows.append(
                        {
                            "league": league,
                            "metric": gate["metric"],
                            "split": split,
                            "season": year,
                            "partial": year == 2027,
                            "role": role,
                            "threshold": minimum,
                            **stats,
                            "players_needed": max(0, MIN_PLAYERS - stats["players"]),
                        }
                    )
    if groups:
        raise ValueError("Unexpected defense groups")
    return pl.DataFrame(rows, infer_schema_length=None)


def assess(pairs: pl.DataFrame, curves: pl.DataFrame, *, defensive_seasons: bool = False) -> pl.DataFrame:
    """Estimate observed correlation above the floor, distinct from the fitted value at the floor."""
    _validate(pairs, set(refit.TEST_SEASONS))
    rows = []
    groups = pairs.partition_by(GROUPS, as_dict=True)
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
            centered, selected = _select(frame, minimum)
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
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--partial-nba", type=Path, help="Run the defense study with the verified 2027 snapshot")
    mode.add_argument(
        "--wnba-history", action="store_true", help="Describe earlier WNBA seasons separately from held-out evidence"
    )
    args = parser.parse_args()
    if args.partial_nba is not None or args.wnba_history:
        pairs = collect(args.data, args.releases, partial_nba=args.partial_nba, wnba_history=args.wnba_history)
        roles = defensive_roles(pairs, pl.read_csv(FIX / "impact_refits.csv"), wnba_history=args.wnba_history)
        args.out.mkdir(parents=True, exist_ok=True)
        name = "wnba_history" if args.wnba_history else "defensive"
        pairs.write_parquet(args.out / f"{name}_pairs.parquet")
        roles.write_csv(args.out / f"{name}_roles.csv", float_precision=8)
        return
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
