"""``load_game_locations`` on what its own producer builds from the real 2019 MLB schedule."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse import venues
from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.venues import venues_loaders
from tools import build_game_locations as build

ROOT = Path(__file__).resolve().parents[2]
SCHEDULE = ROOT / "tests" / "fixtures" / "game_locations" / "mlb_schedule_2019.parquet"


@pytest.fixture(scope="module")
def asset() -> pl.DataFrame:
    games = build.shape("mlb", 2019, pl.read_parquet(SCHEDULE))
    out = venues.team_game_locations(games, build.own_venues("mlb"))
    assert isinstance(out, pl.DataFrame)
    return out


def test_manifest_names_the_asset_the_loader_reads():
    loaders = yaml.safe_load((ROOT / "tools/codegen/endpoints/releases.yaml").read_text(encoding="utf-8"))["loaders"]
    (entry,) = [e for e in loaders if e["fn"] == "load_game_locations"]
    assert venues_loaders._LOCATIONS_URL.endswith(f"/sportsdataverse-data/releases/download/{entry['url']}")
    assert entry["tag"] == build.TAG and entry["min_season"] == min(venues_loaders.FIRST_SEASONS.values())


def test_reads_one_file_per_season_and_skips_an_absent_one(monkeypatch, asset):
    seen: list[str] = []

    def read(url: str) -> pl.DataFrame | None:
        seen.append(url.rsplit("/", 1)[1])
        return asset if "2019" in url else None

    monkeypatch.setattr(venues_loaders, "_read_release_parquet", read)
    with pytest.warns(UserWarning, match="no published asset for mlb 2030"):
        out = venues.load_game_locations("mlb", [2019, 2030])
    assert seen == ["mlb_game_locations_2019.parquet", "mlb_game_locations_2030.parquet"]
    assert out.equals(asset) and dict(out.schema) == venues_loaders.LOCATIONS_SCHEMA
    assert venues.load_game_locations("mlb", 2019, return_as_pandas=True).shape == asset.shape


def test_an_unknown_league_or_an_early_season_is_refused(monkeypatch):
    monkeypatch.setattr(venues_loaders, "_read_release_parquet", lambda url: pytest.fail("no request expected"))
    with pytest.raises(ValueError, match="league must be one of nba, wnba"):
        venues.load_game_locations("ahl", 2025)
    with pytest.raises(SeasonNotFoundError, match=r"nfl game locations start in 2006; asked for \[2005\]"):
        venues.load_game_locations("nfl", [2005, 2006])
