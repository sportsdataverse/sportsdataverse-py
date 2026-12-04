"""The usage loaders' post hook keeps the rush / target EPA split (#1486) on every result.

Real slices, the release read mocked: Alabama's three most-targeted rows in ``usage_players_{2025,2026}.parquet``
and ``usage_position_groups_{2025,2026}.parquet``. 2025 is the 2026-12-04 rebuild, which carries the split; 2026 was
published 2026-12-01, before it (none of the four columns). See ``tests/cfb/fixtures/README.md``.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._codegen_runtime import _empty_from_schema
from sportsdataverse.cfb import cfb_loaders as _mod

FIX = Path(__file__).parent / "fixtures"
SPLIT = ["rush_epa", "target_epa", "epa_per_rush", "epa_per_target"]


def _frames(monkeypatch, stem: str = "usage_players"):
    """Serve the 2025 slice for a ..._2025 URL and the 2026 slice for a ..._2026 one."""
    by_season = {s: pl.read_parquet(FIX / f"{stem}_{s}_slice.parquet") for s in (2025, 2026)}
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: by_season[int(url.rsplit("_", 1)[1][:4])])


def test_the_slices_are_what_the_hook_is_for():
    assert all(c in pl.read_parquet(FIX / "usage_players_2025_slice.parquet").columns for c in SPLIT)
    assert not any(c in pl.read_parquet(FIX / "usage_players_2026_slice.parquet").columns for c in SPLIT)


def test_a_pre_split_season_alone_still_has_the_split_columns_null(monkeypatch):
    _frames(monkeypatch)
    out = _mod.load_cfb_usage_players(seasons=2026)
    assert out.height == 3
    for c in SPLIT:
        assert out.schema[c] == pl.Float64
        assert out[c].null_count() == 3
    # every documented column, in the documented order
    assert out.columns == _empty_from_schema("loader_schemas:load_cfb_usage_players").columns


# [2025, 2026] is a baseline: diagonal_relaxed already orders that load; [2026, 2025] needs the hook
@pytest.mark.parametrize("seasons", [[2025, 2026], [2026, 2025]])
def test_a_mixed_load_keeps_the_documented_order_whichever_season_comes_first(monkeypatch, seasons):
    _frames(monkeypatch)
    out = _mod.load_cfb_usage_players(seasons=seasons)
    assert out.columns == _empty_from_schema("loader_schemas:load_cfb_usage_players").columns
    by = {s: out.filter(pl.col("season") == s) for s in (2025, 2026)}
    assert by[2026]["target_epa"].null_count() == 3
    # 2025's values pass through untouched: Germie Bernard's 102 targets, 42.46 target EPA
    bernard = by[2025].filter(pl.col("player_name") == "Germie Bernard")
    assert bernard["targets"].item() == 102
    assert bernard["target_epa"].item() == pytest.approx(42.462035, abs=1e-6)
    assert bernard["epa_per_target"].item() == pytest.approx(42.462035 / 102, abs=1e-9)


def test_position_groups_get_the_same_hook(monkeypatch):
    _frames(monkeypatch, "usage_position_groups")
    out = _mod.load_cfb_usage_position_groups(seasons=[2026, 2025])
    assert out.columns == _empty_from_schema("loader_schemas:load_cfb_usage_position_groups").columns
    assert out.filter(pl.col("season") == 2026)["rush_epa"].null_count() == 3
    assert out.filter(pl.col("season") == 2025)["rush_epa"].null_count() == 0


def test_an_empty_load_is_the_documented_frame(monkeypatch):
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: None)
    with pytest.warns(UserWarning):
        out = _mod.load_cfb_usage_players(seasons=2026)
    assert out.height == 0
    assert out.columns == _empty_from_schema("loader_schemas:load_cfb_usage_players").columns


def test_the_pandas_path_carries_the_split_as_nulls(monkeypatch):
    _frames(monkeypatch)
    out = _mod.load_cfb_usage_players(seasons=2026, return_as_pandas=True)
    for c in SPLIT:
        assert str(out[c].dtype) == "double[pyarrow]"
        assert out[c].isna().all()


def test_a_column_the_schema_does_not_document_comes_last(monkeypatch):
    by_season = {s: pl.read_parquet(FIX / f"usage_players_{s}_slice.parquet") for s in (2025, 2026)}
    by_season[2026] = by_season[2026].with_columns(pl.lit(1, pl.Int64).alias("new_in_release"))
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: by_season[int(url.rsplit("_", 1)[1][:4])])
    out = _mod.load_cfb_usage_players(seasons=[2026, 2025])
    documented = _empty_from_schema("loader_schemas:load_cfb_usage_players").columns
    assert out.columns == [*documented, "new_in_release"]


def _serve(monkeypatch, by_season):
    monkeypatch.setattr(_mod, "_read_release_parquet", lambda url: by_season[int(url.rsplit("_", 1)[1][:4])])


def test_a_dropped_documented_column_stays_missing_not_null(monkeypatch):
    # only the split columns are filled: a column a release drops or renames must show up as missing
    by_season = {s: pl.read_parquet(FIX / f"usage_players_{s}_slice.parquet") for s in (2025, 2026)}
    by_season[2026] = by_season[2026].drop("rz_touches")
    _serve(monkeypatch, by_season)
    out = _mod.load_cfb_usage_players(seasons=2026)
    assert "rz_touches" not in out.columns
    documented = _empty_from_schema("loader_schemas:load_cfb_usage_players").columns
    assert out.columns == [c for c in documented if c != "rz_touches"]


def test_an_untyped_documented_column_takes_its_documented_dtype(monkeypatch):
    # 2004-2013's assets store position_group as an all-null column with no type (pl.Null)
    by_season = {s: pl.read_parquet(FIX / f"usage_players_{s}_slice.parquet") for s in (2025, 2026)}
    by_season[2026] = by_season[2026].with_columns(pl.lit(None).alias("position_group"))
    assert by_season[2026].schema["position_group"] == pl.Null
    _serve(monkeypatch, by_season)
    out = _mod.load_cfb_usage_players(seasons=2026)
    assert out.schema["position_group"] == pl.String
    assert out.filter(pl.col("position_group").str.contains("WR")).height == 0
