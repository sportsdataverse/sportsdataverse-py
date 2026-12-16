"""fit_nfl_field_position_ep on real frames (sdv-py lane H findings, 2026-12-15)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess, fit_nfl_field_position_ep

FIX = Path(__file__).resolve().parent / "fixtures"


def test_the_processed_espn_frame_fits_despite_its_own_down_column() -> None:
    """The processed ESPN plays carry start.down and down: renaming start.down raised DuplicateError ('down')."""
    with gzip.open(FIX / "overtime_tries" / "summary_401772931.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    odds = {"gameSpread": 6.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True}
    proc = NFLPlayProcess(gameId=401772931, odds_override=odds)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    assert {"start.down", "down"} <= set(proc.plays_frame.columns)
    curve = fit_nfl_field_position_ep(proc.plays_frame)
    assert curve.height == 99 and curve["ep"].is_sorted()


def test_nflverse_play_by_play_is_refused_not_fit_to_nothing() -> None:
    """nflverse-shaped play-by-play has no ESPN drive fields: every drive dropped out and the curve came back empty."""
    nflverse = pl.read_parquet(FIX / "overtime_tries.parquet")
    with pytest.raises(ValueError, match="needs espn_nfl_pbp columns"):
        fit_nfl_field_position_ep(nflverse)
