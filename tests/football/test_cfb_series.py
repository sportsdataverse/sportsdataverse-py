"""CFB ``series`` / ``series_success`` / ``series_result``: the shared nflfastR port numbered by cfbfastR's ``new_series``.

``add_fixed_drives_series(series_from="new_series")`` starts a CFB series exactly where ``new_series`` is TRUE;
checked on one capture per era (2004, 2014 and 2025 summaries in ``tests/cfb/fixtures``).
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parents[1] / "cfb" / "fixtures"
CAPTURES = ("summary_243040130.json", "summary_400547673_trimmed.json.gz", "summary_401752746.json")
RESULTS = {
    "First down",
    "Touchdown",
    "Opp touchdown",
    "Field goal",
    "Missed field goal",
    "Safety",
    "Punt",
    "Turnover",
    "Turnover on downs",
    "QB kneel",
    "End of half",
}


@cache
def _plays(name: str) -> pl.DataFrame:
    raw = (FIX / name).read_bytes()
    summary = json.loads(gzip.decompress(raw) if name.endswith(".gz") else raw)
    proc = CFBPlayProcess(gameId=int(name.split("_")[1].split(".")[0]), join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.mark.parametrize("name", CAPTURES)
def test_a_cfb_series_starts_exactly_where_new_series_does(name):
    plays = _plays(name)
    starts = plays.select((pl.col("series") != pl.col("series").shift(1)).fill_null(True))[:, 0]
    assert starts.to_list() == plays["new_series"].fill_null(False).to_list()


@pytest.mark.parametrize("name", CAPTURES)
def test_series_outcome_columns(name):
    plays = _plays(name)
    assert set(plays["series_result"].drop_nulls()) <= RESULTS
    # one result per series, and success is exactly a first down or a touchdown
    assert plays.group_by("series").agg(pl.col("series_result").n_unique())["series_result"].max() == 1
    success = plays["series_result"].is_in(["First down", "Touchdown"]).fill_null(False).cast(pl.Int32)
    assert plays["series_success"].cast(pl.Int32).to_list() == success.to_list()
