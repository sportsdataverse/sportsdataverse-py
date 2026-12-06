"""CFB ``series`` / ``series_success`` / ``series_result``: the shared nflfastR port numbered by cfbfastR's ``new_series``.

A CFB series starts where cfbfastR's ``new_series`` does, read past Timeout / End Period rows, which never start
one (ESPN files many mid-drive timeouts under the previous drive's id; on raw ``new_series`` the 2025 capture had 10
timeout-only series). Checked on one capture per era (2004, 2014 and 2025 summaries in ``tests/cfb/fixtures``).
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
# series per capture; numbering from raw new_series gives 10 more timeout-only series on the 2025 one
SERIES = {"summary_243040130.json": 87, "summary_400547673_trimmed.json.gz": 76, "summary_401752746.json": 54}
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
def test_a_cfb_series_starts_where_new_series_does_and_never_on_a_timeout(name):
    plays = _plays(name)
    assert plays.n_unique("series") == SERIES[name]
    skip = pl.col("type.text").is_in(["Timeout", "End Period"])
    starts = (pl.col("series") != pl.col("series").shift(1)).fill_null(True)
    by_timeout = skip | skip.shift(1).fill_null(False)
    # away from timeouts the series follows new_series row for row
    off = plays.with_columns(_start=starts, _by=by_timeout).filter(pl.col("_by") == False)
    assert off["_start"].to_list() == off["new_series"].fill_null(False).to_list()
    assert plays.filter(starts & skip).is_empty()


@pytest.mark.parametrize("name", CAPTURES)
def test_the_cleaning_pipeline_keeps_no_working_column(name):
    raw = (FIX / name).read_bytes()
    proc = CFBPlayProcess(gameId=int(name.split("_")[1].split(".")[0]), join_participants=False)
    proc.espn_cfb_pbp(summary=json.loads(gzip.decompress(raw) if name.endswith(".gz") else raw))
    assert "_series_start" not in proc.run_cleaning_pipeline()["plays"][0]


@pytest.mark.parametrize("name", CAPTURES)
def test_series_outcome_columns(name):
    plays = _plays(name)
    assert set(plays["series_result"].drop_nulls()) <= RESULTS
    # one result per series, and success is exactly a first down or a touchdown
    assert plays.group_by("series").agg(pl.col("series_result").n_unique())["series_result"].max() == 1
    success = plays["series_result"].is_in(["First down", "Touchdown"]).fill_null(False).cast(pl.Int32)
    assert plays["series_success"].cast(pl.Int32).to_list() == success.to_list()
