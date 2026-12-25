"""Kalshi GET /trade-api/v2/series/{ticker}, retrieved 2026-12-25 UTC.

These single-series responses contain nested scope. Keep the earlier sparse
list capture separate so the difference between the two shapes remains visible.
"""

import json
from pathlib import Path

import polars as pl
import pytest
import yaml
from polars.testing import assert_frame_equal

from sportsdataverse.odds.kalshi_parsers import parse_kalshi

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("ticker,scope", [("KXWNBADRAFTTOP5", "Draft"), ("KXUCL1HSPREAD", "1st Half Spread")])
def test_single_series_supplies_documented_scope(ticker, scope):
    source = json.loads((ROOT / f"tests/fixtures/kalshi/scope-{ticker}.json").read_bytes())
    assert source["series"]["product_metadata"]["scope"] == scope
    series = parse_kalshi(source)
    assert series.select("ticker", "product_metadata_scope").rows() == [(ticker, scope)]
    assert_frame_equal(series, pl.from_pandas(parse_kalshi(source, return_as_pandas=True)), check_exact=True)
    schema = yaml.safe_load((ROOT / "tools/codegen/schemas/native/kalshi/series.yaml").read_bytes())
    kinds = {"integer": pl.Int64, "character": pl.String}
    assert list(series.schema.items()) == [(col["name"], kinds[col["type"]]) for col in schema["columns"]]
