"""Offline contract tests for the ``load_mlb_lahman_*`` loaders over the ``mlb_lahman`` release."""

from __future__ import annotations

import inspect

import pandas as pd
import polars as pl
import pytest

import sportsdataverse.mlb as mlb
from sportsdataverse._returns_schemas import SCHEMAS as DOCUMENTED
from sportsdataverse.mlb import mlb_loaders as _mod
from tools.build_lahman import SCHEMAS as BUILT

URL = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/{}.parquet"


@pytest.mark.parametrize("table", BUILT)
def test_loader_reads_its_file(monkeypatch, table):
    seen: list[str] = []
    frame = pl.DataFrame(schema=BUILT[table])
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: seen.append(url) or frame)
    fn = getattr(mlb, f"load_mlb_lahman_{table}")
    assert list(inspect.signature(fn).parameters) == ["return_as_pandas"]
    assert fn().equals(frame)
    assert isinstance(fn(return_as_pandas=True), pd.DataFrame)
    assert seen == [URL.format(table)] * 2


@pytest.mark.parametrize("table", BUILT)
def test_the_documented_columns_are_the_built_ones(table):
    documented = DOCUMENTED[f"loader_schemas:load_mlb_lahman_{table}"]
    assert list(documented.items()) == list(pl.Schema(BUILT[table]).items())


def test_there_is_a_loader_for_every_table_and_no_other():
    assert {n.removeprefix("load_mlb_lahman_") for n in dir(mlb) if n.startswith("load_mlb_lahman_")} == set(BUILT)


@pytest.mark.parametrize("table", BUILT)
def test_an_absent_file_is_an_empty_table_and_a_warning(monkeypatch, table):
    said: list[str] = []
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: None)
    monkeypatch.setattr(_mod, "cli_warn", said.append)
    empty = getattr(mlb, f"load_mlb_lahman_{table}")()
    assert (empty.height, empty.schema) == (0, pl.Schema(BUILT[table]))
    assert said == [f"load_mlb_lahman_{table}: no published asset (returning an empty frame)"]
