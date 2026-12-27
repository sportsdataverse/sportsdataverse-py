"""Expected goals for the shots on goal of the AHL, OHL, QMJHL and ECHL.

These feeds have a location for every shot on goal and nothing for the shots that missed or were blocked. The model
gives the chance that a shot on goal beats the goalie. ``tools/fit_hockeytech_xg.py`` fits it, on all four leagues
together with one yes/no input per league: pooled, it did better in every league than a model of that league alone.

What goes in is known when the shot is taken. The feed's ``power_play``, ``short_handed`` and ``empty_net`` marks are
on goals only and are not used. The play before a shot is a shot or a faceoff, never a penalty or a hit: in these feeds
those share a second with a shot only when it scored.
"""

from __future__ import annotations

from functools import lru_cache
from importlib.resources import files
from typing import Any

import numpy as np
import polars as pl


#: The leagues whose feeds locate every shot on goal, each in a fitted input of its own.
SHOT_LEAGUES = ("ahl", "ohl", "qmjhl", "echl")

#: Inputs in the booster's order; ``league_*`` follow.
SHOT_FEATURES = (
    "distance",
    "angle",
    "x",
    "y",
    "seconds_since_last",
    "distance_from_last",
    "last_x",
    "last_y",
    "skaters_for",
    "skaters_against",
    "extra_attacker",
    "by_defenseman",
    "last_same_team",
    "last_was_shot",
    "last_was_faceoff",
    "overtime",
)
FEATURE_NAMES = (*SHOT_FEATURES, *(f"league_{lg}" for lg in SHOT_LEAGUES))

#: Goals per penalty shot, 2024-25 and 2025-26 in the four leagues: 93 of 347.
PENALTY_SHOT_XG = 0.268
#: Goals per shot on goal at an empty net in a game's last four minutes, same seasons: 2,194 of 2,219. The feed marks
#: only the goals, so the 25 stops keep the model's value.
EMPTY_NET_XG = 0.989
_NET_X = 89.0


def shot_inputs(plays: pl.DataFrame) -> pl.DataFrame:
    """The model's inputs for each shot at a goalie.

    Args:
        plays: :func:`~sportsdataverse.hockeytech._strength.game_strength` plays, coordinates in feet.

    Returns:
        polars.DataFrame: ``_row``, ``game_id``, ``goal`` and :data:`SHOT_FEATURES` (Float64), one row per shot on goal
        that was not a goal into an empty net or a penalty shot.
    """
    home = pl.col("_home")
    # every team shoots toward positive x; a shot from behind the center line is one recorded at the wrong end
    way = pl.when(home).then(1.0).otherwise(-1.0)
    at = ["game_id", "_period"]
    seen = (
        plays.with_columns(
            _into_empty=(pl.col("empty_net").shift(-1) == "1").over("game_id")
            & (pl.col("event").shift(-1) == "goal").over("game_id")
        )
        .filter(pl.col("event").is_in(["shot", "faceoff"]))
        .with_columns(_x=pl.col("x_coord_fixed") * way, _y=pl.col("y_coord_fixed") * way)
        .with_columns(_same=home == home.shift().over(at))
        .with_columns(
            _last=pl.col("event").shift().over(at),
            _since=(pl.col("_t") - pl.col("_t").shift().over(at)).cast(pl.Float64),
            # the last play as this shooting team sees the rink, whoever made it
            last_x=pl.col("x_coord_fixed").shift().over(at) * way,
            last_y=pl.col("y_coord_fixed").shift().over(at) * way,
        )
    )
    pulled = pl.when(home).then("_home_net").otherwise("_away_net").is_null().cast(pl.Int64)
    theirs = pl.when(home).then("_away_net").otherwise("_home_net").is_null().cast(pl.Int64)
    shots = seen.filter(
        (pl.col("event") == "shot") & ((pl.col("goal") == True) & pl.col("_into_empty")).not_().fill_null(True)
    )
    x, y = pl.col("_x").abs(), pl.col("_y")
    position = pl.col("player_position") if "player_position" in shots.columns else pl.lit(None, dtype=pl.Utf8)
    return shots.with_columns(
        distance=((_NET_X - x) ** 2 + y**2).sqrt(),
        angle=pl.arctan2(y.abs(), _NET_X - x).degrees(),
        x=x,
        y=y,
        seconds_since_last=pl.col("_since"),
        distance_from_last=((x - pl.col("last_x")) ** 2 + (y - pl.col("last_y")) ** 2).sqrt(),
        skaters_for=pl.when(home).then("skaters_home").otherwise("skaters_away") - pulled,
        skaters_against=pl.when(home).then("skaters_away").otherwise("skaters_home") - theirs,
        extra_attacker=pulled,
        by_defenseman=position.str.contains("D").fill_null(False),
        last_same_team=pl.col("_same"),
        last_was_shot=(pl.col("_last") == "shot").fill_null(False),
        last_was_faceoff=(pl.col("_last") == "faceoff").fill_null(False),
        overtime=pl.col("_period") > 3,
    ).select("_row", "game_id", "goal", *(pl.col(c).cast(pl.Float64) for c in SHOT_FEATURES))


def as_matrix(inputs: pl.DataFrame, league: str) -> np.ndarray:
    """:func:`shot_inputs` of one league as the booster's columns, :data:`FEATURE_NAMES`; a missing value is NaN."""
    own = [np.full(inputs.height, float(lg == league)) for lg in SHOT_LEAGUES]
    matrix: np.ndarray = np.column_stack([*(inputs[c].fill_null(np.nan).to_numpy() for c in SHOT_FEATURES), *own])
    return matrix


@lru_cache(maxsize=1)
def _booster() -> Any:
    import xgboost as xgb

    raw = files("sportsdataverse.hockeytech").joinpath("models", "hockeytech_xg.ubj").read_bytes()
    booster = xgb.Booster()
    booster.load_model(bytearray(raw))
    if tuple(booster.feature_names or ()) != FEATURE_NAMES:
        raise ValueError(f"hockeytech_xg.ubj was fitted on other inputs: {booster.feature_names}")
    return booster


def with_xg(plays: pl.DataFrame, league: str) -> pl.DataFrame:
    """``plays`` with ``_xg`` on every shot on goal and penalty shot.

    Args:
        plays: :func:`~sportsdataverse.hockeytech._strength.game_strength` plays.
        league: one of :data:`SHOT_LEAGUES`.

    Returns:
        polars.DataFrame: ``plays`` and ``_xg`` (Float64), null on the other plays.
    """
    import xgboost as xgb

    inputs = shot_inputs(plays)
    chance = np.zeros(0)
    if inputs.height:  # xgboost warns about an empty matrix
        chance = _booster().predict(xgb.DMatrix(as_matrix(inputs, league), feature_names=list(FEATURE_NAMES)))
    scored = inputs.select("_row", _xg=pl.Series(np.asarray(chance), dtype=pl.Float64))
    rest = (
        pl.when(pl.col("event") == "penaltyshot")
        .then(PENALTY_SHOT_XG)
        .when((pl.col("event") == "shot") & pl.col("_xg").is_null())
        .then(EMPTY_NET_XG)
        .otherwise(pl.col("_xg"))
    )
    return plays.join(scored, on="_row", how="left", maintain_order="left").with_columns(_xg=rest)
