"""Replay of cfbfastR-cfb-data tests/cfb_data_build/fixtures/final_401628455.json.

core_401628455.parquet is the scalar betting row from the archived odds_full
items through CFBPlayProcess (beda69f59ba), cfbfastR-cfb-raw capture_betting
and the cfbfastR-cfb-data Python reshaper. No live quote or manual labels.
"""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_loaders
from tools.validation.cfb_betting_release import verify

CAPTURE = Path(__file__).parents[1] / "cfb" / "core_401628455.parquet"


def test_release_matches_loader_and_empty_schema(monkeypatch):
    capture = pl.read_parquet(CAPTURE)
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda _: capture)
    load = cfb_loaders.load_cfb_betting
    assert list(load([]).schema.items()) == list(capture.schema.items())
    for out in (load([2024]), pl.from_pandas(load([2024], return_as_pandas=True))):
        assert out.select("game_spread", "odds_provider", "odds_line_type").row(0) == (-48.5, "ESPN BET", "close")
        assert verify(out, 2024) == 1


def test_incomplete_release_is_not_ready():
    capture = pl.read_parquet(CAPTURE)
    with pytest.raises(ValueError, match="odds_provider"):
        verify(capture.drop("odds_provider", "odds_line_type"), 2024)
    with pytest.raises(ValueError, match="401628455"):
        verify(capture.with_columns(pl.lit(None, dtype=pl.String).alias("odds_line_type")), 2024)
