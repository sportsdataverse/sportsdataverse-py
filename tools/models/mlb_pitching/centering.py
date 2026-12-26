"""Measure the candidate centering miss on training data only.

python -m tools.models.mlb_pitching.centering DOWNLOADS CANDIDATES OUTPUT.csv

The 2024 oracle pitchers are a subset of the final training year. Compare
their scores to the entire training season and isolate the effect of pitch mix.
This is descriptive. Do not recenter candidates on a validation population.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl

from tools.models.mlb_pitching import refit
from tools.models.mlb_pitching.evaluate import FIX, score

YEAR = 2024


def collect(downloads: Path, candidates: Path) -> pl.DataFrame:
    source = downloads / f"mlb_statcast_{YEAR}.parquet"
    season = json.loads(refit.PARTITION.read_bytes())[str(YEAR)]
    if season["split"] != "training" or refit.digest(source) != season["sha256"]:
        raise ValueError("Expected the registered final training season")
    full = refit.prepare(pl.read_parquet(source, columns=refit.RAW), YEAR)
    fixture = pl.read_parquet(FIX / f"pitcher_holdout_season_{YEAR}.parquet", columns=refit.RAW)
    panel = refit.prepare(fixture, YEAR)
    if panel.join(full, on=refit.KEY, how="anti").height:
        raise ValueError("Missing oracle event from the training release")
    tables = []
    for name, features in refit.FEATURES.items():
        card = json.loads((candidates / f"{name}.card.json").read_bytes())
        eligible = refit.complete(full, features)
        if (
            YEAR not in card["training_seasons"]
            or refit.input_digests(eligible, features) != card["ordered_inputs_sha256"][str(YEAR)]
        ):
            raise ValueError(f"Training inputs changed for {name}")
        sample = eligible.join(panel, on=refit.KEY, how="semi").sort(refit.KEY)
        cols = [*refit.KEY, "pitcher", "pitch_type", *features]
        # Run values may have been revised. Compare event identity and all
        # predictor inputs, never pull labels from the oracle into the fit.
        if not sample.select(cols).equals(refit.complete(panel, features).select(cols)):
            raise ValueError(f"Oracle population or features changed for {name}")
        scored = score(eligible, name, candidates).join(
            panel.select(*refit.KEY, pl.lit(True).alias("sample")), on=refit.KEY, how="left", validate="1:1"
        )
        tables.append(
            scored.group_by("pitch_type")
            .agg(
                pl.len().alias("n"),
                pl.col("candidate").mean().alias("mean"),
                pl.col("sample").count().alias("sample_n"),
                pl.col("candidate").filter(pl.col("sample")).mean().alias("sample_mean"),
            )
            .with_columns(pl.lit(name).alias("model"))
        )
    return pl.concat(tables).sort("model", "pitch_type")


def decompose(grouped: pl.DataFrame) -> dict:
    """Use full-year type means as the reference for both populations."""
    results = {}
    for name in refit.FEATURES:
        rows = grouped.filter(model=name)
        sample = rows.filter(pl.col("sample_n") > 0)
        if (
            rows.select("pitch_type", "n", "sample_n").drop_nulls().height != rows.height
            or rows["pitch_type"].n_unique() != rows.height
            or sample.is_empty()
            or (rows["n"] <= 0).any()
            or (rows["sample_n"] < 0).any()
            or (rows["sample_n"] > rows["n"]).any()
            or not rows["mean"].is_finite().fill_null(False).all()
            or not sample["sample_mean"].is_finite().fill_null(False).all()
        ):
            raise ValueError(f"Invalid pitch-type summary for {name}")
        baseline = float(np.average(rows["mean"], weights=rows["n"]))
        mixed = float(np.average(sample["mean"], weights=sample["sample_n"]))
        observed = float(np.average(sample["sample_mean"], weights=sample["sample_n"]))
        results[name] = {
            "full_mean": baseline,
            "sample_mean": observed,
            "pitch_mix_shift": mixed - baseline,
            "within_type_shift": observed - mixed,
        }
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("downloads", "candidates", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    grouped = collect(args.downloads, args.candidates)
    report = decompose(grouped)
    with args.output.open("xb") as stream:
        grouped.write_csv(stream)
    print(json.dumps(report, allow_nan=False, indent=2))
