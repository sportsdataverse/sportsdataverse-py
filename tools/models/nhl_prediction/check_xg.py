"""Replay the NHL xG release against play_by_play_{end_year}.parquet from nhl_pbp_full.

Run python -m tools.models.nhl_prediction.check_xg DIRECTORY with both release
downloads in DIRECTORY. Outputs shot-weighted calibration evidence, not a holdout.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_xg import load_xg_models, nhl_xg

COLUMNS = """game_id event_id season event_type secondary_type period period_type game_seconds
event_team_abbr home_abbr away_abbr strength_state home_skaters away_skaters x x_fixed y
shot_angle shot_distance empty_net xg""".split()


def verify(directory: Path) -> str:
    """An explicit model_dir bypasses cache refresh. Check all pins before scoring."""
    manifest = json.loads((directory / "xg_model_meta.json").read_bytes())
    version = manifest.get("version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError("Expected a nonempty xG release version")
    for name in ("feats_5v5.txt", "feats_st.txt", "xg_model_5v5.json", "xg_model_st.json"):
        if hashlib.sha256((directory / name).read_bytes()).hexdigest() != manifest["files"][name]:
            raise ValueError(f"Digest mismatch for {name}")
    models = load_xg_models(directory)
    for variant in ("5v5", "st"):
        if (directory / f"feats_{variant}.txt").read_text().splitlines() != models[f"feats_{variant}"]:
            raise ValueError(f"Feature order mismatch for {variant}")
    return version


def calibration(scored: pl.DataFrame, year: int) -> pl.DataFrame:
    if scored["season"].cast(pl.String).drop_nulls().unique().to_list() != [f"{year - 1}{year}"]:
        raise ValueError(f"Wrong season for {year}")
    eligible = scored.filter(
        pl.col("event_type").is_in(["SHOT", "GOAL", "MISSED_SHOT"]),
        pl.col("period_type") != "SHOOTOUT",
        pl.col("secondary_type").ne_missing("Penalty Shot"),
    )
    shots = eligible.filter(pl.col("xg").is_not_null())
    if shots.height != eligible["release_xg"].count():
        raise ValueError("Published score coverage differs")
    if not shots["xg"].is_between(0.0, 1.0).all():
        raise ValueError("Invalid scored shots")
    result = (
        shots.group_by(
            variant=pl.when(pl.col("strength_state").fill_null("5v5") == "5v5")
            .then(pl.lit("5v5"))
            .otherwise(pl.lit("st"))
        )
        .agg(
            shots=pl.len(),
            misses=(pl.col("event_type") == "MISSED_SHOT").sum(),
            goals=(pl.col("event_type") == "GOAL").sum(),
            expected=pl.col("xg").sum(),
            published=pl.col("release_xg").sum(),
            paired=pl.col("release_xg").count(),
            mae=(pl.col("release_xg") - pl.col("xg")).abs().mean(),
        )
        .with_columns(year=pl.lit(year), ratio=pl.col("goals") / pl.col("expected"))
    )
    if result.height != 2 or result["misses"].min() == 0 or result["expected"].min() <= 0:
        raise ValueError("Incomplete Fenwick sample")
    if not (result["paired"] == result["shots"]).all() or not (result["mae"] == 0).all():
        raise ValueError(f"Published probabilities differ {result.to_dicts()}")
    return result.sort("variant")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    directory = parser.parse_args().directory
    version = verify(directory)
    for year in range(2010, 2027):
        path = directory / f"play_by_play_{year}.parquet"
        pbp = pl.read_parquet(path, columns=COLUMNS).rename({"xg": "release_xg"})
        scored = nhl_xg(pbp, model_dir=directory)
        if scored.height != pbp.height:
            raise ValueError(f"Row count changed for {year}")
        result = calibration(scored, year).with_columns(
            version=pl.lit(version), sha256=pl.lit(hashlib.sha256(path.read_bytes()).hexdigest())
        )
        print(result.write_csv(include_header=year == 2010), end="", flush=True)


if __name__ == "__main__":
    main()
