"""Which shot model the player-impact functions score with (``xg_model="v1"`` or ``"v2"``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
from sportsdataverse.nhl.nhl_shot_quality import nhl_shot_quality
from sportsdataverse.nhl.nhl_xg import nhl_xg

__all__: list[str] = []


def score_shots(
    pbp: pl.DataFrame,
    *,
    xg_scored: bool,
    xg_model: str,
    players: pl.DataFrame | None,
    model_dir: str | Path | None,
    league: str,
) -> pl.DataFrame:
    """``pbp`` with the shot ``xg`` the caller asked for: its own (``xg_scored``), ``nhl_xg`` or ``nhl_shot_quality``."""
    get_constants(league, xg_model)  # an unknown league or model is an error, not another model's numbers
    if xg_scored:
        return pbp
    if xg_model == "v2":
        out = nhl_shot_quality(pbp, players, model_dir=model_dir)
        assert isinstance(out, pl.DataFrame)
        return out
    return nhl_xg(pbp, model_dir=str(model_dir) if model_dir is not None else None, league=league)
