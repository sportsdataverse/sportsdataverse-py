"""Attribute the largest 2024 signed rank gaps without fitting or changing a gate.

Run python -m tools.models.mlb_pitching.component_audit from the repository root.
"""

from __future__ import annotations

import json

import numpy as np
import polars as pl
import xgboost as xgb

from sportsdataverse.mlb import mlb_pitching_constants as constants
from sportsdataverse.mlb.mlb_stuff_plus import _to_plus
from tools.models.mlb_pitching import pitcher_reference as reference
from tools.models.mlb_pitching import refit
from tools.models.mlb_pitching.evaluate import FIX, SHIPPED


def _game_interval(games: np.ndarray, plus: np.ndarray) -> list[float]:
    """Resample games, retaining pitch weighting within a replicate."""
    labels, ids = np.unique(games, return_inverse=True)
    if len(labels) < 2:
        raise ValueError("Expected multiple games for a clustered interval")
    count = np.bincount(ids)
    total = np.bincount(ids, weights=plus)
    draws = np.random.default_rng(1093).integers(len(labels), size=(2000, len(labels)))
    means = total[draws].sum(axis=1) / count[draws].sum(axis=1)
    lower, upper = np.quantile(means, [0.025, 0.975])
    return [float(lower), float(upper)]


def explain(frame: pl.DataFrame, model: str) -> dict:
    """Recompose every pitch in Plus points. Positive contributions favor the pitcher."""
    path = SHIPPED / f"{model}.ubj"
    if refit.digest(path) != reference.PINNED[model]:
        raise ValueError(f"Changed shipped artifact for {model}")
    if model == "mlb_stuff_plus":
        center, sd = constants.STUFF_LEAGUE_MEAN_RV, constants.STUFF_LEAGUE_SD_RV
    else:
        center, sd = constants.COMMAND_LEAGUE_MEAN_RV, constants.COMMAND_LEAGUE_SD_RV

    names = refit.FEATURES[model]
    matrix = xgb.DMatrix(frame.select(names).to_numpy(), feature_names=names, nthread=2)
    booster = xgb.Booster()
    booster.load_model(path)
    booster.set_param({"nthread": 2})
    contributions = booster.predict(matrix, pred_contribs=True).astype(float)
    # Only the bias gets the league mean. An increase in batting value costs Plus points.
    bias = _to_plus(contributions[:, -1], center, sd)
    points = -constants.PLUS_SCALE * contributions[:, :-1] / sd
    plus = frame[model.removeprefix("mlb_")].to_numpy()
    np.testing.assert_allclose(bias + points.sum(axis=1), plus, rtol=0, atol=0.0001)
    return {
        "games": frame["game_pk"].n_unique(),
        "mean_plus": float(plus.mean()),
        "game_interval": _game_interval(frame["game_pk"].to_numpy(), plus),
        "bias_plus": float(bias.mean()),
        "points": dict(zip(names, points.mean(axis=0).tolist(), strict=True)),
    }


def audit() -> dict:
    raw = pl.read_parquet(FIX / "pitcher_holdout_season_2024.parquet")
    paired = reference.measure(raw, 2024, reference.leaderboard(2024))
    features = refit.pitch_features(raw)
    result = {}
    for name, scorer in reference.SCORERS.items():
        sample = paired.drop_nulls(name)
        gap = reference.largest_rank_gaps(sample, name)[0]
        # The public pitch output omits game IDs. Select the same events in wire
        # order and verify their scores before resampling entire games.
        selection = features.filter(game_type="R", pitcher=gap["pitcher"], pitch_type=gap["pitch_type"])
        rows = refit._encode_categoricals(selection).drop_nulls(refit.FEATURES[name])
        scored = scorer(selection, level="pitch")
        if rows.n_unique(refit.KEY) != rows.height or rows.height != gap[name + "_n"]:
            raise ValueError("Pitch identities or scored count changed")
        if scored.height != rows.height:
            raise ValueError("Public scorer eligibility differs")
        encoded = rows.with_columns(scored[name.removeprefix("mlb_")])
        result[name] = {**gap, "matched_arsenals": sample.height, **explain(encoded, name)}
    return result


if __name__ == "__main__":
    print(json.dumps(audit(), indent=2, allow_nan=False))
