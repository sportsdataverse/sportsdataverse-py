"""``load_nhl_depth_charts`` on the producer's real output, offline (fixture README: ``tests/fixtures/nhl_depthcharts``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nhl.nhl_loaders as nhl
from sportsdataverse.espn_snapshots import DEPTHCHART_SNAPSHOT_SCHEMA

ASSET = "espn_nhl_depthcharts/depthcharts_2027.parquet"
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "nhl_depthcharts" / "depthcharts_2027.parquet"


def test_the_loader_returns_the_three_groups_per_team(monkeypatch: pytest.MonkeyPatch) -> None:
    def read(url: str) -> pl.DataFrame:
        assert url.endswith(ASSET), url
        return pl.read_parquet(FIXTURE)

    monkeypatch.setattr(nhl, "_read_release_parquet", read)
    df = nhl.load_nhl_depth_charts(2027)
    assert df.schema == pl.Schema(DEPTHCHART_SNAPSHOT_SCHEMA)
    counts = df.group_by("team_id", "group_id", "group_name").len().sort("team_id", "group_id")
    assert counts.rows() == [
        (1, 1, "Default", 26),
        (1, 91, "Power Play", 10),
        (1, 92, "Penalty Kill", 8),
        (25, 1, "Default", 24),
        (25, 91, "Power Play", 10),
        (25, 92, "Penalty Kill", 8),
    ]
    grain = ("as_of_date", "team_id", "group_id", "position_slot", "depth_rank")
    assert not df.select(grain).is_duplicated().any()
    assert df["athlete_id"].null_count() == 0


def test_seasons_before_the_first_snapshot_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(nhl, "_read_release_parquet", lambda url: pytest.fail(f"requested {url}"))
    with pytest.raises(nhl.SeasonNotFoundError):
        nhl.load_nhl_depth_charts(2026)


def test_an_unpublished_season_is_empty_with_the_documented_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(nhl, "_read_release_parquet", lambda url: None)
    with pytest.warns(UserWarning, match=r"load_nhl_depth_charts: no data for season\(s\) \[2027\]"):
        df = nhl.load_nhl_depth_charts(2027)
    assert df.is_empty() and df.schema == pl.Schema(DEPTHCHART_SNAPSHOT_SCHEMA)
