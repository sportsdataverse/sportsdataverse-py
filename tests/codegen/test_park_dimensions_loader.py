"""Contract tests for the ``mlb_parks`` loaders: park dimensions and wall outlines.

sdv-reference-data publishes a season-less venue x season table and the walls' outlines. This pins
the manifest entries and the assets the generated loaders ask for; one gated test reads the live files.
"""

from __future__ import annotations

import inspect
from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse.mlb import mlb_loaders
from tests.conftest import skip_if_no_live

SDV = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
_CODEGEN = Path(__file__).resolve().parents[2] / "tools" / "codegen"


def test_manifest_entry_is_season_less():
    entries = yaml.safe_load((_CODEGEN / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))["loaders"]
    (e,) = [e for e in entries if e["fn"] == "load_mlb_park_dimensions"]
    assert e["league"] == "mlb" and e["tag"] == "mlb_parks" and e["notes"]
    assert e["url"] == "mlb_parks/mlb_park_dimensions.parquet" and "min_season" not in e


def test_loader_requests_the_documented_asset(monkeypatch):
    seen: list[str] = []

    def fake(url):
        seen.append(url)
        return pl.DataFrame({"league": ["mlb"], "venue_id": [3]})

    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", fake)
    fn = mlb_loaders.load_mlb_park_dimensions
    assert list(inspect.signature(fn).parameters) == ["return_as_pandas"]
    assert fn().height == 1
    assert seen == [SDV + "mlb_parks/mlb_park_dimensions.parquet"]


def test_every_declared_column_is_described():
    schema = yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    desc = yaml.safe_load((_CODEGEN / "manual_column_descriptions.yaml").read_text(encoding="utf-8"))
    cols = [c["name"] for c in schema["load_mlb_park_dimensions"]]
    assert cols[:3] == ["league", "season", "venue_id"] and len(cols) == 20
    assert set(desc["load_mlb_park_dimensions"]) == set(cols)


def test_venue_id_has_the_schedule_dtype():
    schema = yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    dtypes = {
        fn: next(c["type"] for c in schema[fn] if c["name"] == "venue_id")
        for fn in ("load_mlb_park_dimensions", "load_mlb_schedule")
    }
    assert set(dtypes.values()) == {"Int64"}


def test_outlines_entry_and_asset(monkeypatch):
    entries = yaml.safe_load((_CODEGEN / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))["loaders"]
    (e,) = [e for e in entries if e["fn"] == "load_mlb_park_outlines"]
    assert e["league"] == "mlb" and e["tag"] == "mlb_parks" and "min_season" not in e
    seen: list[str] = []

    def fake(url):
        seen.append(url)
        return pl.DataFrame({"venue_id": [3], "bearing_deg": [-45.0]})

    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", fake)
    fn = mlb_loaders.load_mlb_park_outlines
    assert list(inspect.signature(fn).parameters) == ["return_as_pandas"]
    assert fn().height == 1
    assert seen == [SDV + "mlb_parks/mlb_park_outlines.parquet"]


def test_outlines_columns_are_described_and_join_to_the_dimensions():
    schema = yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    desc = yaml.safe_load((_CODEGEN / "manual_column_descriptions.yaml").read_text(encoding="utf-8"))
    cols = {c["name"]: c["type"] for c in schema["load_mlb_park_outlines"]}
    assert set(desc["load_mlb_park_outlines"]) == set(cols) and len(cols) == 16
    assert cols["venue_id"] == "Int64" and cols["surveyed_on"] == "Date"


def test_an_absent_outlines_asset_keeps_the_schema(monkeypatch):
    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", lambda url: None)
    with pytest.warns(UserWarning, match="load_mlb_park_outlines: no published asset"):
        df = mlb_loaders.load_mlb_park_outlines()
    assert df.is_empty() and df.schema["venue_id"] == pl.Int64 and df.schema["surveyed_on"] == pl.Date


@skip_if_no_live
def test_live_outlines_match_the_declared_schema_and_pick_one_wall_a_season():
    schema = yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    df = mlb_loaders.load_mlb_park_outlines()
    declared = {c["name"]: getattr(pl, c["type"]) for c in schema["load_mlb_park_outlines"]}
    assert dict(df.schema) == declared
    # A season inside a park's windows finds exactly one outline: 181 bearings, half a degree apart.
    parks = mlb_loaders.load_mlb_park_dimensions().select("venue_id", pl.col("season").cast(pl.Int32))
    joined = parks.join(df, on="venue_id").filter(pl.col("season").is_between("valid_from", "valid_to"))
    assert joined["venue_id"].n_unique() == df["venue_id"].n_unique()
    assert joined.group_by("venue_id", "season").len()["len"].unique().to_list() == [181]
