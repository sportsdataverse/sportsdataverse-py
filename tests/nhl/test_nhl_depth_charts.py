"""``load_nhl_depth_charts`` on the published release, offline (fixture README: ``tests/fixtures/nhl_depthcharts``)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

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
    assert_frame_equal(df, pl.read_parquet(FIXTURE), check_exact=True)
    daily = df.group_by("as_of_date").agg(pl.len(), pl.col("team_id").n_unique()).sort("as_of_date")
    assert daily.rows() == [
        (date(2026, 12, 16), 1391, 32),
        (date(2026, 12, 17), 1388, 32),
        (date(2026, 12, 18), 1390, 32),
    ]
    groups = df.select("as_of_date", "team_id", "group_id", "group_name").unique()
    assert groups.group_by("as_of_date", "team_id").len()["len"].to_list() == [3] * (32 * 3)
    assert set(groups.select("group_id", "group_name").rows()) == {
        (1, "Default"),
        (91, "Power Play"),
        (92, "Penalty Kill"),
    }
    # Anaheim added a default slot on the third day. Keep dates separate.
    sample = df.filter(pl.col("team_id").is_in([1, 25]))
    counts = sample.group_by("team_id", "group_id", "as_of_date").len()
    by_slot = counts.sort("as_of_date").group_by("team_id", "group_id").agg("len")
    assert by_slot.sort("team_id", "group_id").rows() == [
        (1, 1, [26, 26, 26]),
        (1, 91, [10, 10, 10]),
        (1, 92, [8, 8, 8]),
        (25, 1, [24, 24, 25]),
        (25, 91, [10, 10, 10]),
        (25, 92, [8, 8, 8]),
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
    with pytest.warns(UserWarning, match=r"load_nhl_depth_charts: no data for season\(s\) \[2028\]"):
        df = nhl.load_nhl_depth_charts(2028)
    assert df.is_empty() and df.schema == pl.Schema(DEPTHCHART_SNAPSHOT_SCHEMA)
