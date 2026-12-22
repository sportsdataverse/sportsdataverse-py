"""fit_nfl_field_position_ep on real frames (sdv-py lane H findings, 2026-12-15)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess, fit_nfl_field_position_ep

FIX = Path(__file__).resolve().parent / "fixtures"


def _processed_game() -> pl.DataFrame:
    with gzip.open(FIX / "overtime_tries" / "summary_401772931.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    odds = {"gameSpread": 6.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True}
    proc = NFLPlayProcess(gameId=401772931, odds_override=odds)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def test_the_processed_espn_frame_fits_despite_its_own_down_column() -> None:
    """The processed ESPN plays carry start.down and down: renaming start.down raised DuplicateError ('down')."""
    plays = _processed_game()
    assert {"start.down", "down"} <= set(plays.columns)
    curve = fit_nfl_field_position_ep(plays)
    assert curve.height == 99 and curve["ep"].is_sorted()


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Utf8])
def test_preseason_plays_stay_out_of_the_curve(dtype: type[pl.DataType]) -> None:
    """espn_nfl_pbp holds the preseason from 2026 (season_type 1); a play with no season type is kept."""
    plays = _processed_game()
    first_half = pl.col("period") <= 2

    def typed(first: int | None, second: int) -> pl.DataFrame:
        season_type = pl.when(first_half).then(pl.lit(first)).otherwise(pl.lit(second))
        return plays.with_columns(season_type=season_type.cast(dtype))

    whole = fit_nfl_field_position_ep(plays)
    second_half = fit_nfl_field_position_ep(plays.filter(~first_half))
    assert not second_half.equals(whole)
    assert fit_nfl_field_position_ep(typed(1, 2)).equals(second_half)
    assert fit_nfl_field_position_ep(typed(2, 3)).equals(whole)
    assert fit_nfl_field_position_ep(typed(None, 2)).equals(whole)


def test_nflverse_play_by_play_is_refused_not_fit_to_nothing() -> None:
    """nflverse-shaped play-by-play has no ESPN drive fields: every drive dropped out and the curve came back empty."""
    nflverse = pl.read_parquet(FIX / "overtime_tries.parquet")
    with pytest.raises(ValueError, match="needs espn_nfl_pbp columns"):
        fit_nfl_field_position_ep(nflverse)
