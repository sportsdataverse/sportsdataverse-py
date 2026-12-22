"""Offline contract test for ``load_espn_venues`` (tag ``venues``, built by sdv-reference-data)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse import venues
from sportsdataverse.venues import venues_loaders

_ROOT = Path(__file__).resolve().parents[2]
_CODEGEN = _ROOT / "tools" / "codegen"
_ASSET = _ROOT / "tests" / "fixtures" / "venues_locations" / "espn_venues.parquet"


def _yaml(path: str):
    return yaml.safe_load((_CODEGEN / path).read_text(encoding="utf-8"))


def test_manifest_names_the_asset_the_loader_reads():
    (entry,) = [e for e in _yaml("endpoints/releases.yaml")["loaders"] if e["fn"] == "load_espn_venues"]
    assert entry["league"] == entry["tag"] == "venues"
    assert venues_loaders._URL.endswith(f"/sportsdataverse-data/releases/download/{entry['url']}")


def test_loads_the_published_columns_with_integer_ids(monkeypatch):
    seen: list[str] = []
    monkeypatch.setattr(
        venues_loaders, "_read_release_parquet", lambda url: seen.append(url) or pl.read_parquet(_ASSET)
    )
    out = venues.load_espn_venues()
    assert seen == [venues_loaders._URL]
    assert dict(out.schema) == venues_loaders.VENUES_SCHEMA
    # published as text; an ESPN schedule's venue_id is an integer
    assert pl.read_parquet_schema(_ASSET)["venue_id"] == pl.String
    assert out.height == out["venue_id"].n_unique() == 905 and out["venue_id"].null_count() == 0
    assert venues.load_espn_venues(return_as_pandas=True).shape == out.shape


def test_an_absent_asset_is_an_empty_frame_and_a_warning(monkeypatch):
    monkeypatch.setattr(venues_loaders, "_read_release_parquet", lambda url: None)
    with pytest.warns(UserWarning, match="load_espn_venues: no published asset"):
        out = venues.load_espn_venues()
    assert out.height == 0 and dict(out.schema) == venues_loaders.VENUES_SCHEMA


@pytest.mark.parametrize("fn", ["load_espn_venues", "team_game_locations"])
def test_every_column_is_documented(fn: str):
    from sportsdataverse.venues.locations import LOCATIONS_SCHEMA

    schema = {"load_espn_venues": venues_loaders.VENUES_SCHEMA, "team_game_locations": LOCATIONS_SCHEMA}[fn]
    assert [c["name"] for c in _yaml(f"schemas/autodoc/venues/{fn}.yaml")["columns"]] == list(schema)
    assert list(_yaml("manual_column_descriptions.yaml")[fn]) == list(schema)
