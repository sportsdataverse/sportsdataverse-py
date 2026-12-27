"""Runtime conversion contracts against WBB Core v2 and PWHL SiteKit captures."""

from __future__ import annotations

import pandas as pd
import polars as pl
from polars.testing import assert_frame_equal

from sportsdataverse._codegen_runtime import _as_pandas, _empty_from_schema, _pandas_ids, _str_or_null
from sportsdataverse._common_espn_parsers import parse_items
from sportsdataverse.hockeytech._parsers import parse_player_stats
from tests.conftest import documented_schema, load_fixture


def test_empty_wbb_futures_keeps_the_documented_table_in_both_backends():
    payload = load_fixture("espn", "season_futures_wbb")
    assert payload["count"] == 0 and payload["items"] == []
    schema = documented_schema("season_futures")
    expected = pl.DataFrame(schema=schema)
    assert_frame_equal(parse_items(payload, documented_table="season_futures"), expected)
    assert_frame_equal(_empty_from_schema("season_futures", arrow=True), expected)

    frame = _empty_from_schema("season_futures", True)
    assert isinstance(frame, pd.DataFrame) and frame.shape == (0, len(schema))
    assert list(frame) == list(schema)
    assert frame["id"].dtype == pd.Int64Dtype()
    page = parse_items(payload, return_as_pandas=True, documented_table="season_futures")
    pd.testing.assert_frame_equal(page, frame.astype({"count": "Int64", "page_count": "Int64"}))

    arrow = _empty_from_schema("season_futures", return_as_pandas=True, arrow=True)
    assert all(isinstance(dtype, pd.ArrowDtype) for dtype in arrow.dtypes)
    assert_frame_equal(pl.from_pandas(arrow), expected)


def test_mixed_season_ids_and_missing_team_ids_survive_the_pandas_boundary():
    payload = load_fixture("hockeytech", "pwhl_player_stats_27")
    player = payload["SiteKit"]["Player"]
    rows = [row for stage in ("regular", "exhibition", "playoff") for row in player[stage]]
    assert {type(row["season_id"]) for row in rows} == {int, str}
    assert sum(row.get("team_id") is None for row in rows) == 3
    frame = parse_player_stats(payload).select("season_id", "team_id", "shooting_percentage")
    target = _as_pandas(frame)
    # Plain conversion makes only the nullable column an extension array.
    # ID conversion also promotes the complete season IDs, preserving every value.
    assert str(target["season_id"].dtype) == "int64"
    assert target["team_id"].dtype == pd.Int64Dtype()
    assert _pandas_ids(frame, out=target) is target
    pd.testing.assert_frame_equal(_pandas_ids(frame), target)
    for col in ("season_id", "team_id"):
        assert target[col].dtype == pd.Int64Dtype()
        assert [_str_or_null(value) for value in target[col]] == [
            str(row[col]) if row.get(col) is not None else None for row in rows
        ]
    assert target["shooting_percentage"].tolist() == [row["shooting_percentage"] for row in rows]
    assert_frame_equal(pl.from_pandas(target), frame)
