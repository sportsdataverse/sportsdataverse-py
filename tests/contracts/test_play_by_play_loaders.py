"""Play-by-play release contracts. Replay real Parquet bytes through the public loaders."""

from io import BytesIO
from pathlib import Path

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from polars.testing import assert_frame_equal, assert_series_equal

from sportsdataverse import _codegen_runtime
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.mbb import load_mbb_pbp
from sportsdataverse.nfl import load_nfl_pbp
from sportsdataverse.wbb import load_wbb_pbp


_TESTS = Path(__file__).resolve().parents[1]
_SDV = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
_NFLVERSE = "https://github.com/nflverse/nflverse-data/releases/download"
_MBB = f"{_SDV}/espn_mens_college_basketball_pbp"
_WBB = f"{_SDV}/espn_womens_college_basketball_pbp"


def _replay(monkeypatch, assets: dict[str, str]) -> None:
    def read(url: str) -> BytesIO:
        return BytesIO((_TESTS / assets[url]).read_bytes())

    monkeypatch.setattr(_codegen_runtime, "_release_bytes", read)


def _check_formats(loader, seasons, **kwargs) -> pl.DataFrame:
    frame = loader(seasons, **kwargs)
    pandas = loader(seasons, return_as_pandas=True, **kwargs)
    assert isinstance(frame, pl.DataFrame)
    assert isinstance(pandas, pd.DataFrame)
    assert all(isinstance(dtype, pd.ArrowDtype) for dtype in pandas.dtypes)
    # Arrow is an interchange format here. The loaders have no separate Arrow switch.
    assert_frame_equal(pl.from_arrow(frame.to_arrow()), frame, check_exact=True)
    assert_frame_equal(pl.from_arrow(pa.Table.from_pandas(pandas, preserve_index=False)), frame, check_exact=True)
    return frame


@pytest.mark.parametrize(
    ("loader", "url", "fixture", "actor"),
    [
        (
            load_mbb_pbp,
            f"{_MBB}/play_by_play_2026.parquet",
            "contracts/fixtures/bball_box_parity/mbb_pbp.parquet",
            "athlete_id_1",
        ),
        (
            load_wbb_pbp,
            f"{_WBB}/play_by_play_2026.parquet",
            "contracts/fixtures/bball_box_parity/wbb_pbp.parquet",
            "athlete_id_1",
        ),
        (
            load_cfb_pbp,
            f"{_SDV}/espn_cfb_pbp/play_by_play_2024.parquet",
            "fixtures/game_story/espn_cfb_pbp_games.parquet",
            "passer_player_id",
        ),
    ],
)
def test_college_play_keys_and_nullable_actors(monkeypatch, loader, url, fixture, actor):
    _replay(
        monkeypatch,
        {
            url: fixture,
            f"{_SDV}/cfb_schedules/cfb_schedules_2024.parquet": "cfb/fixtures/season_type/schedule_2024.parquet",
        },
    )
    capture = pl.read_parquet(_TESTS / fixture)
    assert capture[actor].null_count() > 0
    frame = _check_formats(loader, capture["season"].unique().to_list())
    columns = ["game_id", "id", "game_play_number", actor, "text"]
    assert_frame_equal(frame.select(columns), capture.select(columns), check_exact=True)
    assert_series_equal(frame["play_id"], capture["id"].rename("play_id"))


def test_different_season_schemas_keep_missing_fields_null(monkeypatch):
    older = "fixtures/espn/basketball_pbp/release_mbb_2024_401574445.parquet"
    newer = "contracts/fixtures/bball_box_parity/mbb_pbp.parquet"
    _replay(monkeypatch, {f"{_MBB}/play_by_play_2024.parquet": older, f"{_MBB}/play_by_play_2026.parquet": newer})
    frame = _check_formats(load_mbb_pbp, [2024, 2026])
    before, after = pl.read_parquet(_TESTS / older), pl.read_parquet(_TESTS / newer)
    assert "points_attempted" not in before.columns
    assert_series_equal(frame["id"], pl.concat([before["id"], after["id"]]))
    assert frame["points_attempted"].head(before.height).null_count() == before.height
    assert_series_equal(frame["points_attempted"].tail(after.height), after["points_attempted"])


@pytest.mark.parametrize(
    ("options", "url", "fixture"),
    [
        ({}, f"{_NFLVERSE}/pbp/play_by_play_2022.parquet", "nfl/fixtures/nflverse/2022_01_BUF_LA_full.parquet"),
        (
            {"source": "sdv"},
            f"{_SDV}/nfl_model_pbp/model_pbp_2015.parquet",
            "nfl/fixtures/nfl_player_war/model_pbp_2015.parquet",
        ),
    ],
)
def test_nfl_source_keys_and_gsis_strings(monkeypatch, options, url, fixture):
    _replay(monkeypatch, {url: fixture})
    capture = pl.read_parquet(_TESTS / fixture)
    players = capture["passer_player_id"]
    assert players.null_count() > 0 and players.str.starts_with("00-").any()
    frame = _check_formats(load_nfl_pbp, capture["season"].unique().to_list(), **options)
    columns = ["game_id", "play_id", "passer_player_id"]
    assert_frame_equal(frame.select(columns), capture.select(columns), check_exact=True)


@pytest.mark.parametrize("loader", [load_mbb_pbp, load_wbb_pbp, load_cfb_pbp, load_nfl_pbp])
def test_no_seasons_skips_requests(monkeypatch, loader):
    _replay(monkeypatch, {})
    empty = _check_formats(loader, [])
    assert empty.is_empty()
    if loader is load_nfl_pbp:
        assert empty.columns == []
    else:
        assert empty.schema["play_id"] == pl.Int64
        assert "game_id" in empty.columns
