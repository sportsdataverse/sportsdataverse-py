"""Offline contract tests for the ``load_soccer_world_cup_*`` loaders over the ``soccer_world_cup`` release."""

from __future__ import annotations

import inspect

import pandas as pd
import polars as pl
import pytest

import sportsdataverse.soccer as soccer
from sportsdataverse._returns_schemas import SCHEMAS as DOCUMENTED
from sportsdataverse.soccer import soccer_loaders as _mod
from tools.build_soccer_world_cup import SCHEMAS as BUILT

URL = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/{}.parquet"


@pytest.mark.parametrize("table", BUILT)
def test_loader_reads_its_file(monkeypatch, table):
    seen: list[str] = []
    frame = pl.DataFrame(schema=BUILT[table])
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: seen.append(url) or frame)
    fn = getattr(soccer, f"load_soccer_world_cup_{table}")
    assert list(inspect.signature(fn).parameters) == ["return_as_pandas"]
    assert fn().equals(frame)
    assert isinstance(fn(return_as_pandas=True), pd.DataFrame)
    assert seen == [URL.format(table)] * 2


@pytest.mark.parametrize("table", BUILT)
def test_the_documented_columns_are_the_built_ones(table):
    documented = DOCUMENTED[f"loader_schemas:load_soccer_world_cup_{table}"]
    assert list(documented.items()) == list(pl.Schema(BUILT[table]).items())
