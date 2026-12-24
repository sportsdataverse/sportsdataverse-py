"""``game_type`` for the MLB play release, which does not carry it."""

from __future__ import annotations

import polars as pl


def _attach_game_type(plays: pl.DataFrame, season: int) -> pl.DataFrame:
    """Add ``game_type`` from the season's schedule release; null for a game the schedule lacks.

    Args:
        plays: One season of the ``mlb_pbp`` release.
        season: That season.

    Returns:
        The same rows in the same order; untouched when the release already ships the column.

    Raises:
        AssetFetchError: the schedule download failed for a reason other than a missing file.
    """
    if "game_type" in plays.columns:
        return plays
    from sportsdataverse.mlb.mlb_loaders import load_mlb_schedule  # deferred: that module calls this one

    games = load_mlb_schedule(season).select("game_pk", "game_type").unique("game_pk")
    return plays.join(games, on="game_pk", how="left", maintain_order="left")
