"""Compare local candidate and packaged UBJs without promoting or writing either model.

python -m tools.models.mlb_pitching.evaluate DOWNLOADS CANDIDATES
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import cast

import numpy as np
import polars as pl
import xgboost as xgb
from scipy.stats import rankdata

from sportsdataverse.mlb import mlb_pitching_constants as constants
from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
from sportsdataverse.mlb.mlb_stuff_plus import _to_plus, mlb_stuff_plus
from tools.models.mlb_pitching import refit

ROOT = Path(__file__).resolve().parents[3]
FIX = ROOT / "tests/fixtures/mlb_pitching"
SHIPPED = ROOT / "sportsdataverse/mlb/models"
FLOORS = {"mlb_stuff_plus": 0.20, "mlb_command_plus": 0.04}
SIDES = ["shipped", "candidate"]
KEYS = ["pitcher", "pitch_type"]


def score(frame: pl.DataFrame, model: str, candidates: Path) -> pl.DataFrame:
    """Use one ordered DMatrix for both boosters and each fit's own normalization."""
    features = refit.FEATURES[model]
    matrix = xgb.DMatrix(frame.select(features).to_numpy().astype(np.float32), feature_names=features, nthread=2)
    for side, directory in zip(SIDES, [SHIPPED, candidates], strict=True):
        path = directory / f"{model}.ubj"
        card = json.loads((directory / f"{model}.card.json").read_bytes())
        if card["sha256"] != refit.digest(path) or card["features"] != features:
            raise ValueError(f"Artifact or feature mismatch for {path}")
        if side == "candidate":
            if card["partition_sha256"] != refit.partition_digest() or card["target"] != "delta_run_exp":
                raise ValueError("Candidate partition or target mismatch")
            center, scale = card["training_prediction_mean"], card["training_prediction_sd"]
        elif model == "mlb_stuff_plus":
            center, scale = constants.STUFF_LEAGUE_MEAN_RV, constants.STUFF_LEAGUE_SD_RV
        else:
            center, scale = constants.COMMAND_LEAGUE_MEAN_RV, constants.COMMAND_LEAGUE_SD_RV
        booster = xgb.Booster()
        booster.load_model(path)
        booster.set_param({"nthread": 2})
        raw = booster.predict(matrix).astype(float)
        if not np.isfinite(raw).all() or not np.isfinite(center) or not np.isfinite(scale) or scale <= 0:
            raise ValueError(f"Non-finite prediction or invalid normalization for {path}")
        frame = frame.with_columns(pl.Series(side + "_rv", raw), pl.Series(side, _to_plus(raw, center, scale)))
    return frame


def _rho(df: pl.DataFrame, first: str, second: str) -> float:
    return float(constants.spearman_corr(df[first].to_numpy(), df[second].to_numpy()))


def _arsenals(frame: pl.DataFrame) -> pl.DataFrame:
    return (
        frame.group_by(KEYS)
        .agg(pl.len().alias("n"), pl.col(*SIDES).mean(), (-100 * pl.col("run_value").mean()).alias("saved"))
        .filter(pl.col("n") >= 10)
    )


def orientation(raw: pl.DataFrame, savant: pl.DataFrame) -> dict:
    """Determine the rate direction from captured plays, independently of either model."""
    regular = raw.filter(pl.col("game_type") == "R")
    means = {
        event: regular.filter(pl.col("events") == event)["delta_run_exp"].mean()
        for event in ("home_run", "strikeout", "walk")
    }
    observed = regular.group_by(KEYS).agg(pl.len().alias("n"), (100 * pl.col("delta_run_exp").mean()).alias("batting"))
    paired = observed.filter(pl.col("n") >= 10).join(savant, on=KEYS, validate="1:1")
    return {
        "event_means": means,
        "arsenals": paired.height,
        "batting_rho": _rho(paired, "batting", "run_value_per_100"),
        "by_type": {
            t: _rho(g, "batting", "run_value_per_100")
            for (t,), g in paired.group_by("pitch_type")
            if t is not None and g.height >= 20
        },
    }


def oracle(raw: pl.DataFrame, savant: pl.DataFrame, model: str, candidates: Path) -> dict:
    """Replay the 2024 runtime population and compare to the unnegated Savant pitcher rate."""
    feats = refit.pitch_features(raw)
    production = mlb_stuff_plus if model == "mlb_stuff_plus" else mlb_command_plus
    expected = production(feats, level="pitch")
    sample = refit._encode_categoricals(feats.filter(pl.col("game_type") == "R")).drop_nulls(refit.FEATURES[model])
    scored = score(sample, model, candidates)
    np.testing.assert_array_equal(expected[model[4:]].to_numpy(), scored["shipped"].to_numpy())
    joined = _arsenals(scored).join(savant, on=KEYS, validate="1:1")
    result: dict = {"pitches": scored.height, "arsenals": joined.height}
    for side in SIDES:
        mean = cast(float, scored[side].mean())
        rho = _rho(joined, side, "run_value_per_100")
        result[side] = {
            "mean_plus": mean,
            "pitcher_rho": rho,
            "legacy_negated_rho": -rho,
            "calibrated": abs(mean - 100) <= 0.5,
            "passes_signed_floor": joined.height >= 20 and rho >= FLOORS[model],
        }
    return result


def pitchers(frame: pl.DataFrame, model: str) -> pl.DataFrame:
    """Follow baseballr-data's summary. Stuff+ weights types equally, Command+ weights pitches."""
    pitches = frame.group_by("pitcher").agg(pl.len().alias("n"), (-100 * pl.col("run_value").mean()).alias("saved"))
    if model == "mlb_stuff_plus":
        frame = frame.group_by(KEYS).agg(pl.col(*SIDES).mean())
    return pitches.join(frame.group_by("pitcher").agg(pl.col(*SIDES).mean()), on="pitcher", validate="1:1")


def movement(group: pl.DataFrame) -> dict:
    """Rank the identical set of pitchers from best to worst. Use average ranks for ties."""
    old, new = [rankdata(-group[s].to_numpy()) for s in SIDES]
    delta = abs(new - old)
    return {
        "pitchers": group.height,
        "pitches": group["n"].sum(),
        "rank_rho": _rho(group, *SIDES),
        "median_shift": float(np.median(delta)),
        "p90_shift": float(np.quantile(delta, 0.9)),
        "top10_retained": int(((old <= 10) & (new <= 10)).sum()),
        "same_year_rho": {s: _rho(group, s, "saved") for s in SIDES},
    }


def forward(first: pl.DataFrame, second: pl.DataFrame) -> dict:
    paired = first.join(second, on="pitcher", suffix="_next", validate="1:1")
    return {
        "returners": paired.height,
        "stability_rho": {s: _rho(paired, s, s + "_next") for s in SIDES},
        "forward_rho": {s: _rho(paired, s, "saved_next") for s in [*SIDES, "saved"]},
    }


def rates(group: pl.DataFrame) -> dict:
    return {"arsenals": group.height, **{s: _rho(group, s, "saved") for s in SIDES}}


def evaluate(downloads: Path, candidates: Path) -> dict:
    split = json.loads(refit.PARTITION.read_bytes())
    savant = pl.read_parquet(FIX / "savant_pitch_arsenal_stats_2024.parquet")
    fixture = pl.read_parquet(FIX / "pitcher_holdout_season_2024.parquet")
    results: dict = {"orientation": orientation(fixture, savant)}
    held = {}
    for year in (2024, 2025, 2026):
        path = downloads / f"mlb_statcast_{year}.parquet"
        if refit.digest(path) != split[str(year)]["sha256"]:
            raise ValueError(f"Digest mismatch for {path}")
        if year == 2024:
            results["league_orientation"] = orientation(
                pl.read_parquet(path, columns=[*KEYS, "game_type", "events", "delta_run_exp"]), savant
            )
        else:
            held[year] = refit.prepare(pl.read_parquet(path, columns=refit.RAW), year)
    for model, features in refit.FEATURES.items():
        card = json.loads((candidates / f"{model}.card.json").read_bytes())
        if (
            card["model_type"] != model
            or card["training_seasons"] != list(range(2015, 2025))
            or card["holdout_seasons"] != list(held)
        ):
            raise ValueError(f"Model or split mismatch for {model}")
        report: dict = {"oracle": oracle(fixture, savant, model, candidates)}
        seasons = []
        for year, frame in held.items():
            sample = score(refit.complete(frame, features), model, candidates)
            seasons.append(pitchers(sample, model))
            ars = _arsenals(sample)
            report[year] = {
                "pitches": sample.height,
                "mean_plus": {s: sample[s].mean() for s in SIDES},
                "rmse": {
                    s: constants.rmse(sample[s + "_rv"].to_numpy(), sample["run_value"].to_numpy()) for s in SIDES
                },
                "all_types": rates(ars),
                "by_type": {t: rates(g) for (t,), g in ars.group_by("pitch_type") if t is not None and g.height >= 20},
            }
            if sample.height != card["coverage"][str(year)]["usable"]:
                raise ValueError(f"Coverage mismatch for {model} in {year}")
            np.testing.assert_allclose(
                report[year]["rmse"]["candidate"], card["holdout_metrics"][str(year)]["rmse"], rtol=0, atol=1e-12
            )
        for minimum in (1, 500, 1000):
            groups = [df.filter(pl.col("n") >= minimum) for df in seasons]
            report[f"minimum_{minimum}"] = {
                2025: movement(groups[0]),
                2026: movement(groups[1]),
                "forward": forward(*groups),
            }
        results[model] = report
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("downloads", type=Path)
    parser.add_argument("candidates", type=Path)
    args = parser.parse_args()
    print(json.dumps(evaluate(args.downloads, args.candidates), indent=2, allow_nan=False))
