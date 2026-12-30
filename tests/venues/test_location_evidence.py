"""Cross-check travel and weather against recorded schedules and publication times."""

from __future__ import annotations

import csv
import datetime as dt
import json
import math
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from sportsdataverse import venues
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.venues import _era5, venues_loaders, weather

ROOT = Path(__file__).parents[1] / "fixtures"
LOCATIONS = ROOT / "venues_locations"
WEATHER = ROOT / "venues_weather"
UTC = dt.timezone.utc


def test_temperature_stream_must_be_complete_even_when_the_cell_is_read_early(monkeypatch):
    folder = WEATHER / "era5"
    index = json.loads((folder / "index.json").read_bytes())
    oracle = json.loads((folder / "oracle_cblosc.json").read_bytes())
    hour = dt.datetime(2023, 10, 8, 13, tzinfo=UTC)
    point = _era5.grid_cell(51.6043, -0.0664)
    assert point[:2] == tuple(oracle["cell"])
    assert _era5.hour_index(hour) == 1084933
    truncate = False

    def read(url, first, last):
        key = f"{url} bytes={first}-{last}"
        data = (folder / index[key]["file"]).read_bytes()
        return data[:-1] if truncate and first else data

    monkeypatch.setattr(_era5, "_range_get", read)
    assert _era5.read_cell("2m_temperature", hour, *point[:2]) == oracle["values"][f"2m_temperature {hour.isoformat()}"]
    truncate = True
    with pytest.raises(AssetFetchError, match="truncated blosc block"):
        _era5.read_cell("2m_temperature", hour, *point[:2])


@pytest.fixture(scope="module")
def schedules():
    sites = pl.read_parquet(LOCATIONS / "espn_venues.parquet")
    games = [
        pl.read_parquet(LOCATIONS / f"{name}_schedule_{year}.parquet") for name, year in (("mbb", 2010), ("wbb", 2005))
    ]
    return sites, games, [venues.team_game_locations(frame, sites) for frame in games]


def test_combined_travel_resets_for_each_team_and_season(schedules):
    sites, games, histories = schedules
    combined = venues.team_game_locations(pl.concat(games), sites)
    keys = ["season", "team_id", "game_id"]
    assert combined.sort(keys).equals(pl.concat(histories).sort(keys))
    openers = combined.filter(pl.col("prev_game_id").is_null())
    assert openers.height == combined.select("season", "team_id").unique().height
    assert openers["team_id"].n_unique() < openers.height


def _offset(day, zone):
    stamp = dt.datetime.combine(day, dt.time(12), tzinfo=ZoneInfo(zone))
    return stamp.utcoffset().total_seconds() / 3600


def test_venue_distances_and_time_shifts_follow_recorded_coordinates(schedules):
    sites, _, (men, _) = schedules
    coords = {
        int(key): (math.radians(lat), math.radians(lon), tz)
        for key, lat, lon, tz in sites.select("venue_id", "latitude", "longitude", "tz").drop_nulls().iter_rows()
    }
    away = men.filter((pl.col("dist_from_home_km") > 0) & (pl.col("tz_shift_from_home") != 0))
    assert away.height > 0
    for row in away.iter_rows(named=True):
        a, b, home = coords[row["home_venue_id"]]
        c, d, venue = coords[row["venue_id"]]
        dot = math.sin(a) * math.sin(c) + math.cos(a) * math.cos(c) * math.cos(d - b)
        assert row["dist_from_home_km"] == pytest.approx(6371 * math.acos(dot), abs=1e-6)
        assert row["tz_shift_from_home"] == _offset(row["game_date"], venue) - _offset(row["game_date"], home)


def test_mbb_season_is_loaded_once_for_repeated_requests(monkeypatch, schedules):
    _, _, (men, _) = schedules
    routes = []

    def read(url):
        routes.append(url.rsplit("/", 1)[-1])
        return men

    monkeypatch.setattr(venues_loaders, "_read_release_parquet", read)
    out = venues.load_game_locations("mbb", [2010, 2010])
    assert routes == ["mbb_game_locations_2010.parquet"]
    assert out.equals(men)
    assert out["season"].unique().to_list() == [2010]


@pytest.mark.parametrize("day", [14, 15])
def test_forecast_contains_only_this_station_and_already_published_runs(monkeypatch, day):
    cutoff = dt.datetime(2023, 1, day, 18, tzinfo=UTC)
    text = (WEATHER / f"mos_KBUF_GFS_before_202301{day}T18Z.csv").read_text(encoding="utf-8")
    monkeypatch.setattr(weather, "_fetch_text", lambda *args, **kwargs: text)
    out = weather.weather_forecast_as_issued("KBUF", issued_before=cutoff, latest_only=False)
    expected = []
    for row in csv.DictReader(text.splitlines()):
        runtime = dt.datetime.fromisoformat(row["runtime"]).replace(tzinfo=UTC)
        published = runtime + dt.timedelta(hours=5)
        if cutoff - dt.timedelta(hours=48) <= runtime and published < cutoff:
            valid = dt.datetime.fromisoformat(row["ftime"]).replace(tzinfo=UTC)
            expected.append((row["station"], runtime, published, valid, float(row["tmp"])))
    assert expected
    assert out.select("station", "runtime", "available_at", "valid_time", "temp_f").rows() == sorted(expected)
    with pytest.raises(AssetFetchError, match="station=KGRB"):
        weather.weather_forecast_as_issued("KGRB", issued_before=cutoff)


@pytest.mark.parametrize("field", ["station", "model"])
def test_missing_forecast_identity_is_not_admitted(field, monkeypatch):
    text = (WEATHER / "mos_KBUF_GFS_before_20230115T18Z.csv").read_text(encoding="utf-8")
    header, first, *rest = text.splitlines()
    values = first.split(",")
    values[header.split(",").index(field)] = ""
    broken = "\n".join([header, ",".join(values), *rest])
    monkeypatch.setattr(weather, "_fetch_text", lambda *args, **kwargs: broken)
    with pytest.raises(AssetFetchError, match=field):
        weather.weather_forecast_as_issued("KBUF", issued_before=dt.datetime(2023, 1, 15, 18, tzinfo=UTC))
