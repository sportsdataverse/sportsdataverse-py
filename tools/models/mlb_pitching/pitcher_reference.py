"""Verify the sign of MLB pitcher ranks on frozen Savant arsenals.

Run python -m tools.models.mlb_pitching.pitcher_reference [--downloads DIRECTORY].
The default is an offline release check. With the pinned Statcast releases, it
also reproduces the two later season projections. Any failed floor exits 1.
"""

from __future__ import annotations

import argparse
import math
import json
from pathlib import Path

import polars as pl
from scipy.stats import spearmanr

from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
from sportsdataverse.mlb.mlb_pitch_features import pitch_features
from sportsdataverse.mlb.mlb_stuff_plus import mlb_stuff_plus
from tools.models.mlb_pitching import refit
from tools.models.mlb_pitching.evaluate import FIX, FLOORS, KEYS, SHIPPED

YEARS = (2025, 2026)
PINNED = {
    "mlb_stuff_plus": "24d75a830838824a44391952bec10f4754f7baa2e833cda0a07bf172e24bc4e1",
    "mlb_command_plus": "5aed3519c031fea50804471c13cf6cb07424d38c651ea70e7933c9af720cca9a",
}
SCORERS = {"mlb_stuff_plus": mlb_stuff_plus, "mlb_command_plus": mlb_command_plus}


def leaderboard(year: int) -> pl.DataFrame:
    board = pl.read_parquet(FIX / f"savant_pitch_arsenal_stats_{year}.parquet").select(
        *KEYS, "run_value_per_100", "pitches"
    )
    if board.drop_nulls().height != board.height or not board["run_value_per_100"].is_finite().all():
        raise ValueError(f"Invalid Savant reference for {year}")
    if board.is_empty() or (board["pitches"] <= 0).any():
        raise ValueError(f"Missing Savant pitch counts for {year}")
    if board.n_unique(KEYS) != board.height:
        raise ValueError(f"Duplicate Savant arsenal in {year}")
    return board


def measure(raw: pl.DataFrame, year: int, board: pl.DataFrame) -> pl.DataFrame:
    """Keep official pitcher rates untouched. Aggregate the public scorers on their own eligible pitches."""
    if raw["game_year"].unique().to_list() != [year]:
        raise ValueError("Expected one full season")
    regular = raw.filter(pl.col("game_type") == "R")
    values = (
        regular.group_by(KEYS)
        .agg(pl.len().alias("count"), (100 * pl.col("delta_run_exp").mean()).alias("batting"))
        .filter(pl.col("count") >= 10)
    )
    reference = board.join(values, on=KEYS, validate="1:1")
    features = pitch_features(raw)
    for name, score in SCORERS.items():
        col = name.removeprefix("mlb_")
        rated = score(features, level="pitch")
        grouped = (
            rated.group_by(KEYS)
            .agg(pl.len().alias(name + "_n"), pl.col(col).mean().alias(name))
            .filter(pl.col(name + "_n") >= 10)
        )
        reference = reference.join(grouped, on=KEYS, how="left", validate="1:1")
    return reference.sort(KEYS)


def largest_rank_gaps(paired: pl.DataFrame, model: str) -> list[dict]:
    """Show which pitcher and pitch combinations disagree most with the signed leaderboard."""
    reference = "run_value_per_100"
    # Rank one is best for Plus and Savant. For batting value, a smaller number favors the pitcher.
    ranked = paired.select(
        *KEYS,
        "count",
        *(["pitches"] if "pitches" in paired.columns else []),
        model + "_n",
        pl.col(model).rank(descending=True).alias("plus_rank"),
        pl.col(reference).rank(descending=True).alias("pitcher_rank"),
        pl.col("batting").rank().alias("event_rank"),
    ).with_columns((pl.col("plus_rank") - pl.col("pitcher_rank")).abs().alias("gap"))
    largest = ranked.sort(["gap", *KEYS], descending=[True, False, False]).head(5)
    return list(largest.iter_rows(named=True))


def pitch_groups(paired: pl.DataFrame, model: str) -> list[dict]:
    """Compare matching arsenals against pitcher value and the opposite batting sign."""
    rows = []
    for frame in paired.sort(KEYS).partition_by("pitch_type"):

        def rank(column: str, values: pl.DataFrame = frame) -> float | None:
            if min(values[model].n_unique(), values[column].n_unique()) < 2:
                return None
            return float(spearmanr(values[model], values[column]).statistic)

        rows.append(
            {
                "pitch_type": frame["pitch_type"][0],
                "pitchers": frame.height,
                "event_pitches": frame["count"].sum(),
                "scored_pitches": frame[model + "_n"].sum(),
                "different_counts": (frame["count"] != frame[model + "_n"]).sum(),
                "pitcher_rho": rank("run_value_per_100"),
                "batting_rho": rank("batting"),
            }
        )
    return rows


def denominator_review(paired: pl.DataFrame, model: str) -> dict:
    """Isolate count discrepancies without replacing the registered full-sample decision.

    Equal counts need not imply identical pitch identities. Rank the independent
    Statcast events with their batting sign reversed (higher favors the pitcher).
    """
    for key in ("count", "pitches", model + "_n"):
        if paired[key].null_count() or (paired[key] <= 0).any():
            raise ValueError(f"Expected positive {key} for every paired arsenal")
    same_source = pl.col("count") == pl.col("pitches")
    same_scored = pl.col("count") == pl.col(model + "_n")
    matched = paired.filter(same_source & same_scored)

    def signed_correlations(frame: pl.DataFrame) -> dict:
        def rank(target: pl.Series) -> float | None:
            if min(frame[model].n_unique(), target.n_unique()) < 2:
                return None
            return float(spearmanr(frame[model], target).statistic)

        return {
            "arsenals": frame.height,
            "savant_rho": rank(frame["run_value_per_100"]),
            "event_prevention_rho": rank(-frame["batting"]),
        }

    return {
        "savant_vs_statcast": paired.filter(~same_source).height,
        "statcast_vs_scored": paired.filter(~same_scored).height,
        "all": signed_correlations(paired),
        "equal_counts": signed_correlations(matched),
    }


def report(reference: pl.DataFrame) -> dict:
    """Both Plus and Savant score run prevention positively. Only batting value points the other way."""
    if reference.height < 20 or reference.n_unique(KEYS) != reference.height:
        raise ValueError("Too few or duplicate arsenals")
    rate = "run_value_per_100"
    rho = float(spearmanr(reference["batting"], reference[rate]).statistic)
    if not math.isfinite(rho) or rho >= 0:
        raise ValueError("Savant reference does not oppose batting value")
    results = {}
    for name, floor in FLOORS.items():
        paired = reference.drop_nulls(name)
        if paired.height < 20 or not paired[name].is_finite().all():
            raise ValueError(f"Insufficient or invalid {name} predictions")
        rank = float(spearmanr(paired[name], paired[rate]).statistic)
        if not math.isfinite(rank):
            raise ValueError(f"Undefined rank for {name}")
        results[name] = {
            "arsenals": paired.height,
            "rho": rank,
            "floor": floor,
            "passes": rank >= floor,
            "pitch_groups": pitch_groups(paired, name),
            "largest_gaps": largest_rank_gaps(paired, name),
        }
        if "pitches" in paired.columns:
            results[name]["denominators"] = denominator_review(paired, name)
    return {"batting_rho": rho, "models": results}


def holdout(downloads: Path, year: int) -> pl.DataFrame:
    entry = json.loads(refit.PARTITION.read_bytes())[str(year)]
    path = downloads / f"mlb_statcast_{year}.parquet"
    if entry["split"] != "holdout" or refit.digest(path) != entry["sha256"]:
        raise ValueError(f"Expected pinned holdout for {year}")
    raw = pl.read_parquet(path, columns=refit.RAW).filter(pl.col("game_type") == "R").sort(refit.KEY)
    return measure(raw, year, leaderboard(year))


def audit(downloads: Path | None = None) -> dict:
    from polars.testing import assert_frame_equal

    models = {name: refit.digest(SHIPPED / f"{name}.ubj") for name in FLOORS}
    if models != PINNED:
        raise ValueError("Rebuild the historical projections for the changed incumbents")
    raw = pl.read_parquet(FIX / "pitcher_holdout_season_2024.parquet")
    results = {2024: report(measure(raw, 2024, leaderboard(2024)))}
    for year in YEARS:
        recorded = pl.read_parquet(FIX / f"incumbent_arsenals_{year}.parquet")
        board = leaderboard(year)
        observed = recorded.select(*KEYS, "run_value_per_100")
        assert_frame_equal(board.drop("pitches").join(observed.select(KEYS), on=KEYS, how="semi").sort(KEYS), observed)
        if downloads is not None:
            assert_frame_equal(holdout(downloads, year).drop("pitches"), recorded, abs_tol=1e-10, rel_tol=0)
        counts = board.select(*KEYS, "pitches")
        results[year] = report(recorded.join(counts, on=KEYS, how="left", validate="1:1"))
    return {
        "models": models,
        "years": results,
        "passed": all(m["passes"] for year in results.values() for m in year["models"].values()),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--downloads", type=Path)
    results = audit(parser.parse_args().downloads)
    print(json.dumps(results, indent=2, allow_nan=False))
    raise SystemExit(0 if results["passed"] else 1)
