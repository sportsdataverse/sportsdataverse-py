"""Which shot model the player-impact functions score with (``xg_model="v1"`` or ``"v2"``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_player_impact_constants import DEFAULT_XG_MODEL, get_constants
from sportsdataverse.nhl.nhl_shot_quality import nhl_shot_quality
from sportsdataverse.nhl.nhl_xg import nhl_xg

__all__: list[str] = []


def shot_model(pbp: pl.DataFrame, *, league: str, xg_scored: bool, xg_model: str | None) -> str:
    """The model behind the shots: ``xg_model`` when given, else the league's default.

    Shots that come scored are measured against the rates of the model that scored them. Only ``nhl_shot_quality``
    leaves ``x_on_goal``, so without it the ``xg`` is the first model's, as in the published play-by-play.
    """
    if xg_model is None:
        xg_model = DEFAULT_XG_MODEL.get(league, "v1")
        if xg_scored and "x_on_goal" not in pbp.columns:
            xg_model = "v1"
    get_constants(league, xg_model)  # an unknown league or model is an error, not another model's numbers
    return xg_model


def score_shots(
    pbp: pl.DataFrame,
    *,
    xg_scored: bool,
    xg_model: str | None,
    players: pl.DataFrame | None,
    model_dir: str | Path | None,
    league: str,
) -> pl.DataFrame:
    """``pbp`` with the shot ``xg`` the caller asked for: its own (``xg_scored``), ``nhl_xg`` or ``nhl_shot_quality``."""
    xg_model = shot_model(pbp, league=league, xg_scored=xg_scored, xg_model=xg_model)
    if xg_scored:
        return pbp
    if xg_model == "v2":
        out = nhl_shot_quality(pbp, players, model_dir=model_dir)
        assert isinstance(out, pl.DataFrame)
        return out
    return nhl_xg(pbp, model_dir=str(model_dir) if model_dir is not None else None, league=league)
