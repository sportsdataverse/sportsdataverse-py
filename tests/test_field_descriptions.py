"""Offline tests for ``load_field_descriptions``; the fixture is five functions cut from a real build."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse as sdv
from sportsdataverse import discover

_ROOT = Path(__file__).resolve().parents[1]
_ASSET = _ROOT / "tests" / "fixtures" / "field_descriptions" / "field_descriptions.parquet"


@pytest.fixture
def requested(monkeypatch) -> list[str]:
    urls: list[str] = []
    monkeypatch.setattr(discover, "_read_release_parquet", lambda url: urls.append(url) or pl.read_parquet(_ASSET))
    return urls


def test_every_function_by_default(requested):
    out = sdv.load_field_descriptions()
    assert requested == [discover._FIELD_DESCRIPTIONS_URL]
    assert dict(out.schema) == discover._FIELD_DESCRIPTIONS_SCHEMA and out.height == 696
    assert out["league"].null_count() == 20  # rolling_windows belongs to no league


def test_filters_by_league_and_by_function(requested):
    assert set(sdv.load_field_descriptions("NBA")["function"]) == {"espn_nba_summary"}
    pbp = sdv.load_field_descriptions(function="load_nfl_pbp")
    assert pbp.height == 372 and pbp["field"][:3].to_list() == ["play_id", "game_id", "old_game_id"]
    assert sdv.load_field_descriptions("nfl", "load_nfl_pbp").equals(pbp)


def test_an_unknown_name_raises_with_the_closest(requested):
    with pytest.raises(ValueError, match="function 'load_nfl_pbpp'. Closest: load_nfl_pbp"):
        sdv.load_field_descriptions(function="load_nfl_pbpp")
    with pytest.raises(ValueError, match="No documented columns for league 'zzz'.$"):
        sdv.load_field_descriptions("zzz")
    with pytest.raises(ValueError, match="No documented columns for function 'load_nfl_pbp'"):
        sdv.load_field_descriptions("wnba", "load_nfl_pbp")  # a real function, of another league


def test_pandas(requested):
    out = sdv.load_field_descriptions("wnba", return_as_pandas=True)
    assert out.shape == (77, 7) and list(out.columns) == list(discover._FIELD_DESCRIPTIONS_SCHEMA)


def test_an_absent_file_is_an_empty_frame_and_a_warning(monkeypatch):
    monkeypatch.setattr(discover, "_read_release_parquet", lambda url: None)
    with pytest.warns(UserWarning, match="load_field_descriptions: no published asset"):
        out = sdv.load_field_descriptions("nfl")
    assert out.height == 0 and dict(out.schema) == discover._FIELD_DESCRIPTIONS_SCHEMA


def test_the_workflow_publishes_the_file_the_loader_reads():
    workflow = (_ROOT / ".github" / "workflows" / "docs-index.yml").read_text(encoding="utf-8")
    base, name = discover._FIELD_DESCRIPTIONS_URL.rsplit("/", 1)
    assert base.endswith("/sportsdataverse-py/releases/download/docs-index")
    assert f"build/docs-index/{name}\n" in workflow  # the artifact the publish job downloads
    assert f"docs-index/{name} --clobber" in workflow
