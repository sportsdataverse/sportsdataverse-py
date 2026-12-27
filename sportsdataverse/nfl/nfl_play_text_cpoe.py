"""An estimate of NFL completion percentage over expected (CPOE) while a game has no air yards.

ESPN gives air yards on completions only, so the box score's own ``CPOE`` stays null until the air yards of every
throw are published after the game. This estimate reads what the play text says of every throw as it happens: short or
deep, left, middle or right, and whether the passer was hit. It is less accurate than CPOE from air yards: over 2026's
passer games of 15 or more throws it correlates at 0.92 with nflverse's CPOE, where the box's own reaches 0.99.

The model is ``nfl/models/play_text_cp_model.ubj``, fitted by ``tools/models/nfl_game_state_completion/train.py``;
``RESULT.md`` there holds its tests.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl
import xgboost as xgb

from sportsdataverse.nfl.ep_wp import _load_model
from sportsdataverse.nfl.model_vars import ERA_SEASON_CUTS

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

#: The model's inputs, in order.
PLAY_TEXT_CP_FEATURES: list[str] = [
    "down",
    "distance",
    "yards_to_goal",
    "score_diff",
    "seconds_remaining",
    "is_home",
    "period",
    "passing_down",
    "era_2014_2017",
    "era_since_2018",
    "deep",
    "middle",
    "qb_hit",
]

#: The last seasons before the model's two eras, 2014 to 2017 and 2018 on.
_BEFORE_2014, _BEFORE_2018 = ERA_SEASON_CUTS[2:]

#: A passer needs this share of their attempts scored, as in the published box.
MIN_COVERAGE = 0.7

_NEEDS = [
    "season",
    "pos_team",
    "passer_player_name",
    "pass",
    "scrimmage_play",
    "pass_attempt",
    "completion",
    "qb_spike",
    "down",
    "distance",
    "start.yardsToEndzone",
    "pos_score_diff_start",
    "start.adj_TimeSecsRem",
    "start.is_home",
    "period",
    "pass_length",
    "pass_location",
    "qb_hit",
]


def _attempts(plays: pl.DataFrame) -> pl.DataFrame:
    """The box score's pass attempts, with the model's inputs and whether a throw can be scored.

    A spike is not a throw to score. Neither is a throw whose text names no length: ESPN words a few touchdowns itself
    ("12 Yd pass from ..."), while the model met such rows almost only as incompletions.
    """
    down, togo, season = pl.col("down"), pl.col("distance"), pl.col("season")
    rows = plays.filter(
        pl.col("pass").cast(pl.Boolean),
        pl.col("scrimmage_play").cast(pl.Boolean),
        pl.col("pass_attempt").cast(pl.Boolean),
    )
    features = {
        "down": down,
        "distance": togo,
        "yards_to_goal": pl.col("start.yardsToEndzone"),
        "score_diff": pl.col("pos_score_diff_start"),
        "seconds_remaining": pl.col("start.adj_TimeSecsRem"),
        "is_home": pl.col("start.is_home"),
        "period": pl.col("period"),
        "passing_down": ((down == 2) & (togo >= 8)) | ((down >= 3) & (togo >= 5)),
        "era_2014_2017": (season > _BEFORE_2014) & (season <= _BEFORE_2018),
        "era_since_2018": season > _BEFORE_2018,
        "deep": pl.col("pass_length") == "deep",
        "middle": pl.col("pass_location") == "middle",
        "qb_hit": pl.col("qb_hit"),
    }
    return rows.select(
        "pos_team",
        "passer_player_name",
        pl.col("completion").cast(pl.Float64).alias("_completion"),
        (pl.col("pass_length").is_not_null() & (pl.col("qb_spike").fill_null(0) == 0)).alias("_scored"),
        *(features[name].cast(pl.Float64).alias(name) for name in PLAY_TEXT_CP_FEATURES),
    )


def _score(attempts: pl.DataFrame) -> pl.DataFrame:
    """``attempts`` with ``_cp``, the chance the throw is caught; null on one that can't be scored."""
    if attempts.is_empty():
        return attempts.with_columns(pl.lit(None, dtype=pl.Float64).alias("_cp"))
    data = xgb.DMatrix(attempts.select(PLAY_TEXT_CP_FEATURES).to_numpy(), feature_names=PLAY_TEXT_CP_FEATURES)
    chance = pl.Series("_cp", _load_model("play_text_cp_model.ubj").predict(data), dtype=pl.Float64)
    return attempts.with_columns(chance).with_columns(pl.when("_scored").then("_cp").alias("_cp"))


def nfl_play_text_cpoe(plays: pl.DataFrame, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Estimate each passer's completion percentage over expected (CPOE) from the play text, for a game in progress.

    Use it while the box score's own ``CPOE`` is null, and show it as an estimate: the number moves once the air yards
    replace it. Pass a quarter's or a half's plays to get that window.

    Args:
        plays: The processed plays, ``NFLPlayProcess(...).plays_frame`` after ``run_processing_pipeline()``.
        return_as_pandas: If ``True``, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per team and passer with a pass attempt, keyed like ``advBoxScore["pass"]``. ``xComp``, ``xCompPct`` and
        ``CPOE`` cover the attempts counted in ``CPOE_att``; they are null for a passer with fewer than 70% of their
        attempts scored, which is every passer before week 8 of 2008, when ESPN's text had no lengths.

    Example:
        Quick start::

            from sportsdataverse.nfl import NFLPlayProcess, nfl_play_text_cpoe

            game = NFLPlayProcess(gameId=401873147)
            game.espn_nfl_pbp()
            game.run_processing_pipeline()
            nfl_play_text_cpoe(game.plays_frame)
    """
    missing = [c for c in _NEEDS if c not in plays.columns]
    if missing:
        raise ValueError(f"nfl_play_text_cpoe needs processed plays; missing columns: {missing}")
    out = (
        _score(_attempts(plays))
        .filter(pl.col("passer_player_name").is_not_null())
        .group_by("pos_team", "passer_player_name", maintain_order=True)
        .agg(
            pl.len().cast(pl.Int64).alias("Att"),
            pl.col("_scored").sum().cast(pl.Int64).alias("CPOE_att"),
            pl.col("_cp").sum().alias("xComp"),
            pl.col("_completion").filter(pl.col("_scored")).sum().alias("_comp"),
        )
        .with_columns(pl.when(pl.col("CPOE_att") >= MIN_COVERAGE * pl.col("Att")).then("xComp").alias("xComp"))
        .with_columns((pl.col("xComp") / pl.col("CPOE_att")).alias("xCompPct"))
        .with_columns((pl.col("_comp") / pl.col("CPOE_att") - pl.col("xCompPct")).alias("CPOE"))
        .drop("_comp")
    )
    return out.to_pandas() if return_as_pandas else out
