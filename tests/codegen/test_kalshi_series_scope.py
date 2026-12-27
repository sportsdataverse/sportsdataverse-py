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


def test_series_list_with_optional_metadata_matches_the_single_series_contract():
    directory = ROOT / "tests/fixtures/kalshi"
    populated = json.loads((directory / "series-with-metadata.json").read_bytes())
    sparse = json.loads((directory / "series.json").read_bytes())
    schema = yaml.safe_load((ROOT / "tools/codegen/schemas/native/kalshi/series.yaml").read_bytes())
    columns = [field["name"] for field in schema["columns"]]
    result = parse_kalshi(populated)
    assert result.columns == columns
    assert_frame_equal(result, pl.from_pandas(parse_kalshi(populated, return_as_pandas=True)), check_exact=True)
    for index, series in enumerate(populated["series"]):
        ticker = series["ticker"]
        single = json.loads((directory / f"scope-{ticker}.json").read_bytes())
        assert result.schema == parse_kalshi(single).schema
        assert (
            result.row(index, named=True)["product_metadata_scope"]
            == series["product_metadata"]["scope"]
            == single["series"]["product_metadata"]["scope"]
        )
        original = next(row for row in sparse["series"] if row["ticker"] == ticker)
        assert "scope" not in (original.get("product_metadata") or {})
        assert "product_metadata_scope" not in parse_kalshi({"series": [original]}).columns
