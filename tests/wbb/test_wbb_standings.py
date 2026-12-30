"""Smoke tests for sportsdataverse.wbb.wbb_standings."""

from __future__ import annotations

import polars as pl

from sportsdataverse.wbb import espn_wbb_standings
from tests.conftest import skip_if_no_live

CORE_COLUMNS: set[str] = {
    "team_id",
    "team_uid",
    "team_location",
    "team_name",
    "team_abbreviation",
    "team_display_name",
    "wins",
    "losses",
    "win_percent",
    "season",
}


@skip_if_no_live
def test_espn_wbb_standings_returns_polars_by_default():
    df = espn_wbb_standings(season=2024, group=50)
    assert isinstance(df, pl.DataFrame)
    assert df.shape[0] > 0
    missing = CORE_COLUMNS - set(df.columns)
    assert not missing, f"missing columns: {missing}"
    assert df["season"].unique().to_list() == [2024]


@skip_if_no_live
def test_espn_wbb_standings_pandas_round_trip():
    import pandas as pd

    df = espn_wbb_standings(season=2024, group=50, return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert len(df) > 0
    missing = CORE_COLUMNS - set(df.columns)
    assert not missing, f"missing columns: {missing}"


@skip_if_no_live
def test_espn_wbb_standings_raw_returns_dict():
    raw = espn_wbb_standings(season=2024, group=50, raw=True)
    assert isinstance(raw, dict)
    # ESPN nests conferences under children[]; tolerate either shape.
    assert "children" in raw or "standings" in raw


def test_malformed_conference_and_team_do_not_erase_other_standings():
    import json
    from pathlib import Path
    from sportsdataverse.wbb.wbb_standings import _iter_rows

    raw = Path(__file__).parents[1] / "fixtures/espn/standings_wbb.json"
    payload = json.loads(raw.read_bytes())
    rows = list(_iter_rows(payload, payload["season"]["year"]))
    assert len(payload["children"]) == 33 and len(rows) == 359
    entries = payload["children"][0]["standings"]["entries"]
    entries.insert(0, {**entries[0], "team": ["unavailable"]})
    payload["children"].insert(0, {"standings": ["unavailable"]})
    assert list(_iter_rows(payload, payload["season"]["year"])) == rows
