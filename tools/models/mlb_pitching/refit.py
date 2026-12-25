"""Fit local pitching candidates on digest-pinned mlb_statcast releases. No publication.

python -m tools.models.mlb_pitching.refit DOWNLOADS NEW_OUTPUT_DIRECTORY
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import cast

import numpy as np
import polars as pl
import xgboost as xgb

from sportsdataverse.mlb.mlb_command_plus import _encode_categoricals, _model_feature_names
from sportsdataverse.mlb.mlb_pitch_features import _STD_ZNAME, pitch_features
from sportsdataverse.mlb.mlb_stuff_plus import STUFF_FEATURES

PARTITION = Path(__file__).with_name("partition.json")
FEATURES = {"mlb_stuff_plus": STUFF_FEATURES, "mlb_command_plus": _model_feature_names()}
KEY = ["game_pk", "at_bat_number", "pitch_number"]
RAW = [
    *KEY,
    "game_year",
    "game_type",
    "pitcher",
    "delta_run_exp",
    *_STD_ZNAME,
    "plate_x",
    "plate_z",
    "sz_top",
    "sz_bot",
    "stand",
    "p_throws",
    "pitch_type",
    "balls",
    "strikes",
]
PARAMS = {
    "objective": "reg:squarederror",
    "max_depth": 4,
    "learning_rate": 0.05,
    "subsample": 0.8,
    "tree_method": "hist",
    "nthread": 2,
    "seed": 1093,
}
ROUNDS = 400


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def partition_digest() -> str:
    return hashlib.sha256(PARTITION.read_text(encoding="utf8").encode()).hexdigest()


def prepare(raw: pl.DataFrame, year: int) -> pl.DataFrame:
    regular = raw.filter(pl.col("game_type") == "R")
    if regular["game_year"].unique().to_list() != [year]:
        raise ValueError(f"Missing or mislabeled season {year}")
    if regular.drop_nulls(KEY + ["pitcher"]).height != regular.height or regular.n_unique(KEY) != regular.height:
        raise ValueError(f"Missing or duplicate pitch identity in {year}")
    enriched = _encode_categoricals(pitch_features(regular.sort(KEY)))
    return enriched.select(*KEY, "pitcher", "pitch_type", "run_value", *STUFF_FEATURES, *FEATURES["mlb_command_plus"])


def complete(frame: pl.DataFrame, features: list[str]) -> pl.DataFrame:
    return frame.filter(pl.all_horizontal(pl.col(f).is_finite() for f in [*features, "run_value"]))


def input_digests(frame: pl.DataFrame, features: list[str]) -> dict[str, str]:
    """Identify event, feature and target drift separately in the ordered fit inputs."""

    def fingerprint(columns: list[str], dtype: str) -> str:
        values = np.ascontiguousarray(frame.select(columns).to_numpy(), dtype=dtype)
        return hashlib.sha256(values).hexdigest()

    return {
        "events": fingerprint(KEY, "<i8"),
        "features": fingerprint(features, "<f4"),
        "target": fingerprint(["run_value"], "<f4"),
    }


def matrix(frame: pl.DataFrame, features: list[str]) -> xgb.DMatrix:
    return xgb.DMatrix(
        frame.select(features).to_numpy().astype(np.float32),
        label=frame["run_value"].to_numpy(),
        feature_names=features,
        nthread=2,
    )


def fit(name: str, frames: dict[int, pl.DataFrame], train: list[int], holdout: list[int], output: Path) -> dict:
    if not train or not holdout or max(train) >= min(holdout) or sorted(train + holdout) != sorted(frames):
        raise ValueError("Expected a complete, chronological season split")
    # Row subsampling depends on the sequence handed to XGBoost. Normalize
    # both dimensions even when a caller provides a different partition order.
    train, holdout = sorted(train), sorted(holdout)
    for year, frame in frames.items():
        if frame.select(KEY).null_count().sum_horizontal().item() or frame.n_unique(KEY) != frame.height:
            raise ValueError(f"Missing or duplicate prepared pitch identity in {year}")
    path = output / f"{name}.ubj"
    if path.exists() or path.resolve().is_relative_to(Path(__file__).resolve().parents[3] / "sportsdataverse"):
        raise ValueError("Choose a new output outside the package")
    features = FEATURES[name]
    usable = {y: complete(frames[y], features).sort(KEY) for y in train + holdout}
    if any(d.is_empty() for d in usable.values()):
        raise ValueError("No eligible pitches in a season")
    training = pl.concat([usable[y].select(*features, "run_value") for y in train], how="vertical_relaxed")
    dm = matrix(training, features)
    booster = xgb.train(PARAMS, dm, num_boost_round=ROUNDS)
    prediction = booster.predict(dm).astype(float)
    baseline = cast(float, training["run_value"].mean())
    booster.save_model(path)
    saved = xgb.Booster({"nthread": 2})
    saved.load_model(path)
    metrics = {}
    for year in holdout:
        sample = usable[year]
        test = matrix(sample, features)
        y = sample["run_value"].to_numpy()
        pred = saved.predict(test).astype(float)
        np.testing.assert_array_equal(pred, booster.predict(test))
        metrics[year] = {
            "rmse": float(np.sqrt(np.mean((pred - y) ** 2))),
            "mae": float(np.mean(abs(pred - y))),
            "mean_error": float(np.mean(pred - y)),
            "training_mean_rmse": float(np.sqrt(np.mean((baseline - y) ** 2))),
        }
    return {
        "model_type": name,
        "status": "candidate",
        "sha256": digest(path),
        "features": features,
        "num_boost_round": ROUNDS,
        "params": PARAMS,
        "training_seasons": train,
        "holdout_seasons": holdout,
        "fitting_script": "tools/models/mlb_pitching/refit.py",
        "source": "mlb_statcast regular season",
        "ordered_inputs_sha256": {year: input_digests(frame, features) for year, frame in usable.items()},
        "numpy": np.__version__,
        "partition_sha256": partition_digest(),
        "xgboost": xgb.__version__,
        "polars": pl.__version__,
        "target": "delta_run_exp",
        "training_mean": baseline,
        "training_prediction_mean": float(prediction.mean()),
        "training_prediction_sd": float(prediction.std()),
        "coverage": {
            y: {"regular": frames[y].height, "usable": d.height, "pitchers": d["pitcher"].n_unique()}
            for y, d in usable.items()
        },
        "holdout_metrics": metrics,
    }


def verify_repeat(name: str, first: Path, second: Path) -> None:
    """Fail before forward comparisons and identify which fit input changed."""
    if first.resolve() == second.resolve():
        raise ValueError("Two separate fit directories are required")
    cards = []
    for folder in (first, second):
        card = json.loads((folder / f"{name}.card.json").read_bytes())
        if card["model_type"] != name or card["sha256"] != digest(folder / f"{name}.ubj"):
            raise ValueError(f"Artifact mismatch for {name} in {folder}")
        if not card.get("ordered_inputs_sha256"):
            raise ValueError(f"Missing ordered input evidence for {name}")
        cards.append(card)
    a, b = cards
    for key in (
        "partition_sha256",
        "training_seasons",
        "holdout_seasons",
        "params",
        "features",
        "num_boost_round",
        "numpy",
        "polars",
        "xgboost",
    ):
        if a[key] != b[key]:
            raise ValueError(f"{name}: differing {key}")
    for year in a["training_seasons"] + a["holdout_seasons"]:
        for key in ("events", "features", "target"):
            left, right = (card["ordered_inputs_sha256"][str(year)][key] for card in cards)
            if left != right:
                raise ValueError(f"{name}: differing {year} {key}")
    for key in ("sha256", "training_prediction_mean", "training_prediction_sd", "holdout_metrics"):
        if a[key] != b[key]:
            raise ValueError(f"{name}: differing {key} despite identical fit inputs")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("downloads", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verify-against", type=Path, help="First fit directory to compare before evaluation")
    args = parser.parse_args(argv)
    if args.verify_against is not None:
        if args.verify_against.resolve() == args.output.resolve():
            parser.error("Two separate fit directories are required")
        if not args.verify_against.is_dir():
            parser.error("The first fit directory must already exist")
        for model in FEATURES:
            for suffix in (".ubj", ".card.json"):
                if not (args.verify_against / (model + suffix)).is_file():
                    parser.error(f"Incomplete first fit for {model}")
    partition = json.loads(PARTITION.read_bytes())
    expected = {str(y): "training" if y <= 2024 else "holdout" for y in range(2015, 2027)}
    if {year: r["split"] for year, r in partition.items()} != expected:
        raise ValueError("Season partition drift")
    frames = {}
    for key, record in partition.items():
        path = args.downloads / f"mlb_statcast_{key}.parquet"
        if digest(path) != record["sha256"]:
            raise ValueError(f"Digest mismatch for {path}")
        frames[int(key)] = prepare(pl.read_parquet(path, columns=RAW), int(key))
        print(key, frames[int(key)].height, flush=True)
    args.output.mkdir(parents=True, exist_ok=False)
    train, held = ([int(y) for y, r in partition.items() if r["split"] == label] for label in ("training", "holdout"))
    for name in FEATURES:
        print("Fitting", name, flush=True)
        card = fit(name, frames, train, held, args.output)
        (args.output / f"{name}.card.json").write_text(
            json.dumps(card, indent=2, allow_nan=False) + "\n", encoding="utf8"
        )
    if args.verify_against is not None:
        for name in FEATURES:
            verify_repeat(name, args.verify_against, args.output)


if __name__ == "__main__":
    main()
