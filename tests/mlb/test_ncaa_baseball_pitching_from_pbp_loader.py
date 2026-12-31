"""``load_ncaa_baseball_player_pitching_from_pbp``: columns as published, its seasons, and the 2014 gap."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.mlb import load_ncaa_baseball_player_pitching_from_pbp, mlb_loaders
from tests._codegen_yaml import read_yaml

FN = "load_ncaa_baseball_player_pitching_from_pbp"
ASSET = "ncaa_baseball_player_pitching_from_pbp_2023.parquet"
RELEASE = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_player_pitching_from_pbp"
)
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa_baseball_pitching_from_pbp" / ASSET
CODEGEN = Path(__file__).resolve().parents[2] / "tools" / "codegen"


def _yaml(name: str) -> dict:
    return read_yaml(CODEGEN / name)


def test_declared_columns_are_the_published_ones_and_described():
    published = pl.read_parquet(FIXTURE).schema
    declared = _yaml("schemas/loader_schemas.yaml")[FN]
    assert [(c["name"], c["type"]) for c in declared] == [(k, str(v)) for k, v in published.items()]
    assert set(_yaml("manual_column_descriptions.yaml")[FN]) == set(published)


def test_reads_each_season_and_skips_2014(monkeypatch):
    urls = []

    def read(url):
        urls.append(url)
        return None if "2014" in url else pl.read_parquet(FIXTURE)

    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", read)
    with pytest.warns(UserWarning, match="2014"):
        out = load_ncaa_baseball_player_pitching_from_pbp([2013, 2014, 2023])
    assert urls == [f"{RELEASE}/{ASSET.replace('2023', str(y))}" for y in (2013, 2014, 2023)]
    assert out.height == 2 * pl.read_parquet(FIXTURE).height
    assert out.select(pl.col("h") + pl.col("bb") + pl.col("hb") <= pl.col("bf")).to_series().all()


def test_seasons_before_2013_raise():
    with pytest.raises(SeasonNotFoundError):
        load_ncaa_baseball_player_pitching_from_pbp(2012)
