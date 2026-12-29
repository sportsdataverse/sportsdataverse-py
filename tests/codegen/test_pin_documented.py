"""``_codegen_runtime._pin_documented`` never raises and never changes a value (task 5.1, R979-4)."""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse import _codegen_runtime as runtime


@pytest.fixture
def table(monkeypatch):
    from sportsdataverse import _returns_schemas

    schema = {"i": pl.Int64, "f": pl.Float64, "n": pl.Int32, "s": pl.String}
    monkeypatch.setitem(_returns_schemas.SCHEMAS, "test/pin", schema)
    return "test/pin"


@pytest.mark.parametrize(
    ("col", "values", "dtype", "pinned"),
    [
        ("i", [1.0, None, 3.0], pl.Float64, True),  # whole numbers the pandas hop widened: back to Int64
        ("i", [1.0, 1.5], pl.Float64, False),  # a fraction would truncate
        ("i", [1.0, float("nan")], pl.Float64, False),  # NaN has no integer
        ("i", [1.0, float("inf")], pl.Float64, False),
        ("i", [1e30], pl.Float64, False),  # outside Int64
        ("i", [2**63], pl.UInt64, False),  # UInt64 overflow
        ("n", [2**40], pl.Int64, False),  # Int32 overflow
        ("f", [2**60 + 1], pl.Int64, False),  # Float64 would round it
        ("f", [5, None], pl.Int64, True),
        ("s", [None, None], pl.Float64, True),  # all null: only a reader's guess
        ("s", [1.0], pl.Float64, False),  # not numeric on both sides: a parser question
    ],
)
def test_pin_documented_casts_only_what_survives(table, col, values, dtype, pinned):
    df = pl.DataFrame({col: pl.Series(values, dtype=dtype)})
    out = runtime._pin_documented(table, df)
    want = runtime._empty_from_schema(table).schema[col]
    assert out.schema[col] == (want if pinned else dtype)
    assert out[col].cast(dtype).equals(df[col]) if pinned else out.equals(df)  # values never change


def test_type_untyped_moves_only_columns_without_a_type(table):
    """A column an asset stores with no type takes the documented dtype; every other column keeps its own."""
    df = pl.DataFrame({"i": [1.0, 2.0], "f": [None, None], "s": [None, None], "extra": [None, None]})
    assert df.schema["f"] == df.schema["s"] == df.schema["extra"] == pl.Null
    out = runtime._type_untyped(table, df)
    assert dict(out.schema) == {"i": pl.Float64, "f": pl.Float64, "s": pl.String, "extra": pl.Null}
    assert out.null_count().equals(df.null_count()) and out["i"].equals(df["i"])
    typed = pl.DataFrame({"f": [1.0]})
    assert runtime._type_untyped(table, typed) is typed


def test_a_season_with_an_empty_column_loads_with_the_documented_dtype(monkeypatch):
    """``adot`` is empty in every college season before 2023, and its assets then store it with no type."""
    from sportsdataverse.cfb import cfb_loaders

    seasons = {"2020": pl.DataFrame({"season": [2020], "adot": [None]}), "2026": pl.DataFrame({"adot": [8.5]})}
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda url: seasons[url[-12:-8]])
    for fn in (cfb_loaders.load_cfb_adv_player_usage, cfb_loaders.load_cfb_adv_position_group_usage):
        assert fn(2020).schema["adot"] == fn([2020, 2026]).schema["adot"] == pl.Float64
