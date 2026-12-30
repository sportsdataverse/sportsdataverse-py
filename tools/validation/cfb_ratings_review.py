"""Read-only release review for the frozen CFB ratings rehearsal.

Pass the combined pregame_fit.json, its snapshot-only joined games parquet,
the identified weekly ratings parquet, then the independent gop_pregame_fit.json
and its own snapshot-only joined games parquet. See tests/fixtures/cfb_ratings_review/README.md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import warnings
from pathlib import Path

import numpy as np
import polars as pl
from scipy.special import ndtr

from sportsdataverse.cfb.cfb_game_predict import assert_rating_scale

_COLUMNS = ("game_id", "season", "net_adj_epa_home", "net_adj_epa_away", "neutral_site", "margin", "home_won")
# Freeze the recorded producer digests independently of the files being reviewed.
_COMBINED = "1b5b598afa0ccfa72846fc18a7ca23cea121bc942f40f688f382803b0aba8e69"
_INDEPENDENT = "e19d0b4866be1b52aa7e3d5da7bbb0c089766ef1de9a6bc4fe87e3609124e937"
_FROZEN = Path(__file__).resolve().parents[2] / "tests/fixtures/cfb_ratings_review"


def _check_fit(fit: dict, train: list[int], expected: int) -> None:
    if (
        not isinstance(fit, dict)
        or type(fit.get("n_train")) is not int
        or fit["n_train"] != expected
        or fit.get("seasons") != train
        or any(type(year) is not int for year in fit["seasons"])
    ):
        raise ValueError("Training cohort differs from the manifest")
    for key in ("net_points_scale", "hfa_points", "margin_sd"):
        value = fit.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or (key != "hfa_points" and value <= 0):
            raise ValueError(f"Invalid fit coefficient: {key}")


def _check_frozen(frame: pl.DataFrame, filename: str, columns: list[str], keys: list[str], label: str) -> None:
    """Cover columns outside the producer's seven-column GOP fingerprint, independent of row order."""
    reference = pl.read_parquet(_FROZEN / filename, columns=columns)
    if frame.height != reference.height or frame.select(keys).is_duplicated().any():
        raise ValueError(f"Incomplete or repeated {label}")
    if not frame.select(columns).sort(keys).equals(reference.sort(keys)):
        raise ValueError(f"Different frozen {label}")


def _digest(frame: pl.DataFrame) -> str:
    """Same ordered game keys, GOP inputs and outcomes used by the producer."""
    return hashlib.sha256(frame.select(*_COLUMNS).sort("season", "game_id").write_json().encode()).hexdigest()


def _verify(candidate: dict, frame: pl.DataFrame, *, independent: bool) -> pl.DataFrame:
    first = 2014 if independent else 2022
    last = 2023 if independent else 2024
    train = list(range(first, last + 1))
    holdout = list(range(last + 1, 2026))
    expected = 5674 if independent else 1763
    projection = frame.select(*_COLUMNS)
    if projection.null_count().row(0) != (0,) * len(_COLUMNS) or frame["game_id"].n_unique() != frame.height:
        raise ValueError("Missing inputs or duplicate game IDs")
    if _digest(frame) != candidate.get("gop_frame_sha256"):
        raise ValueError("The cached games differ from the fit")
    if candidate["gop_frame_sha256"] != (_INDEPENDENT if independent else _COMBINED):
        raise ValueError("The manifest differs from the frozen GOP fingerprint")
    if (
        sorted(frame["season"].unique()) != train + holdout
        or candidate.get("holdout_seasons") != holdout
        or any(type(year) is not int for year in candidate["holdout_seasons"])
    ):
        raise ValueError("Unexpected seasons or holdout")
    if frame.filter(pl.col("season").is_in(train)).height != expected:
        raise ValueError("Unexpected training sample")
    fits = [candidate.get("gop_net_adj_epa")]
    if not independent:
        fits.append(candidate)
    for fit in fits:
        _check_fit(fit, train, expected)
    held = projection.filter(pl.col("season").is_in(holdout)).sort("season", "game_id")
    if held.height != (1202 if independent else 607):
        raise ValueError("Incomplete evaluation sample")
    return held


def _score(frame: pl.DataFrame, scale: float, hfa: float, sd: float) -> dict:
    if not np.isfinite([scale, hfa, sd]).all() or sd <= 0:
        raise ValueError("Invalid GOP coefficients")
    difference = (frame["net_adj_epa_home"] - frame["net_adj_epa_away"]).to_numpy()
    predicted = scale * difference + np.where(frame["neutral_site"].to_numpy(), 0.0, hfa)
    observed = frame["margin"].to_numpy()
    return {
        "mae": float(np.abs(predicted - observed).mean()),
        "brier": float(((ndtr(predicted / sd) - frame["home_won"].to_numpy()) ** 2).mean()),
        "slope": float(np.polyfit(predicted, observed, 1)[0]),
    }


def review(candidate: dict, frame: pl.DataFrame, ratings: pl.DataFrame, gop: dict, independent: pl.DataFrame) -> dict:
    """Check provenance, sample separation and GOP calibration. Never authorize publication."""
    held = _verify(candidate, frame, independent=False)
    other = _verify(gop, independent, independent=True)
    if not held.equals(other.filter(pl.col("season") == 2025)):
        raise ValueError("GOP and combined 2025 holdouts differ")
    # The producer fingerprint sorts its rows. Independently verify the
    # original paired evaluation order before comparing any predictions.
    ids = frame.filter(pl.col("season") == 2025)["game_id"]
    order = hashlib.sha256(",".join(map(str, ids)).encode()).hexdigest()
    if (
        not ids.equals(independent.filter(pl.col("season") == 2025)["game_id"])
        or order != "56213b14c17bd405d66e06b96f855d4556cb16bc375f820a54af8d4b4eceb3f0"
    ):
        raise ValueError("Shared 2025 holdout order differs from the frozen game IDs")
    engine = candidate["ratings_engine"]
    if not engine or ratings["ratings_engine"].unique().to_list() != [engine]:
        raise ValueError("Weekly ratings must have one known engine")
    snapshot_keys = ["season", "through_week", "team_id"]
    _check_frozen(ratings, "ratings.parquet", [*snapshot_keys, "adj_net"], snapshot_keys, "weekly ratings")
    lookup = ratings.select(
        "season",
        (pl.col("through_week").cast(pl.Int64) + 1).alias("week"),
        pl.col("team_id").cast(pl.Int64),
        "adj_net",
    )
    for side in ("home", "away"):
        if frame[f"_ratings_engine_{side}_metadata"].unique().to_list() != [engine]:
            raise ValueError("Joined rating engine differs")
        games = frame.select("season", "week", team_id=f"{side}_id", observed=f"rt_adj_net_{side}")
        matched = games.join(lookup, on=["season", "week", "team_id"], how="left", validate="m:1")
        if matched["adj_net"].null_count() or not matched["adj_net"].equals(matched["observed"]):
            raise ValueError("Weekly ratings differ from the pregame as-of join")
    _check_frozen(
        frame, "identified.parquet", ["game_id", "week", "home_id", "away_id"], ["game_id"], "pregame matchups"
    )
    if set(ratings["season"].unique()) != {2022, 2023, 2024, 2025} or ratings.height < 30:
        raise ValueError("Insufficient ratings coverage")
    if not ratings["adj_net"].is_finite().all() or ratings["adj_net"].null_count() or not ratings["adj_net"].std():
        raise ValueError("Missing or degenerate ratings")
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        ratio = assert_rating_scale(ratings, strict=True)
    fit = gop["gop_net_adj_epa"]

    def comparison(sample: pl.DataFrame) -> dict:
        return {
            "games": sample.height,
            "gop_frozen_baseline": _score(sample, 48.4590, 2.7110, 17.1697),
            "gop_candidate": _score(sample, fit["net_points_scale"], fit["hfa_points"], fit["margin_sd"]),
        }

    pooled = comparison(other)
    return {
        "decision": "hold",
        "requires": ["independent publication approval", "verified producer and consumer source revisions"],
        "engine": engine,
        "sportsdataverse_sha": candidate.get("sportsdataverse_sha"),
        "consumer_scale_ratio": ratio,
        "training_games": candidate["n_train"],
        "holdout_2025": held.height,
        "holdout_2025_order_sha256": order,
        "gop_training_games": fit["n_train"],
        "gop_holdout_2024_2025": pooled["games"],
        "gop_frozen_baseline": pooled["gop_frozen_baseline"],
        "gop_candidate": pooled["gop_candidate"],
        "gop_by_season": {str(year): comparison(other.filter(pl.col("season") == year)) for year in (2024, 2025)},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("candidate", "games", "ratings", "gop", "gop_games"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    paths = vars(args)
    result = review(
        json.loads(args.candidate.read_bytes()),
        pl.read_parquet(args.games),
        pl.read_parquet(args.ratings),
        json.loads(args.gop.read_bytes()),
        pl.read_parquet(args.gop_games),
    )
    result["sha256"] = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in paths.items()}
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
