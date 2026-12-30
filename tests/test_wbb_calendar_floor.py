"""espn_wbb_calendar: ESPN serves a women's college basketball calendar from the 2000-01 season (2001)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.wbb import wbb_schedule

FIX = Path(__file__).parent / "fixtures" / "espn" / "wbb_calendar_2001.json"


def test_season_2001_is_served(monkeypatch):
    monkeypatch.setattr(wbb_schedule, "_download_json", lambda *a, **k: json.loads(FIX.read_text()))
    cal = wbb_schedule.espn_wbb_calendar(season=2001)
    assert cal.height == 125
    assert (cal["date"].min(), cal["date"].max()) == ("2000-11-10", "2001-04-01")


def test_season_2000_is_refused_before_any_request(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("no request expected")

    monkeypatch.setattr(wbb_schedule, "_download_json", boom)
    with pytest.raises(SeasonNotFoundError, match="2001"):
        wbb_schedule.espn_wbb_calendar(season=2000)


def test_ondays_false_returns_the_full_calendar(monkeypatch):
    def on_days_helper(*a, **k):
        raise AssertionError("ondays=False must not take the on-days route")

    monkeypatch.setattr(wbb_schedule, "_download_json", lambda *a, **k: json.loads(FIX.read_text()))
    monkeypatch.setattr(wbb_schedule, "__ondays_wbb_calendar", on_days_helper, raising=False)
    cal = wbb_schedule.espn_wbb_calendar(season=2001, ondays=False)
    assert cal.height == 125 and "dateURL" in cal.columns


@pytest.mark.parametrize(("league", "season", "count"), [("wbb", 2025, 116), ("wnba", 2024, 109)])
def test_captured_calendar_and_empty_calendar_have_the_same_types(monkeypatch, league, season, count):
    import importlib
    from sportsdataverse.errors import AssetFetchError

    module = importlib.import_module(f"sportsdataverse.{league}.{league}_schedule")
    read = getattr(module, f"espn_{league}_calendar")
    body = json.loads((FIX.parent / f"scoreboard_{league}.json").read_bytes())
    monkeypatch.setattr(module, "_download_json", lambda *a, **k: body)
    dates = body["leagues"][0]["calendar"]
    frame = read(season)
    assert frame.height == count
    assert frame["datetime"].to_list() == dates
    assert frame["dateURL"].to_list() == [date[:10].replace("-", "") for date in dates]
    assert all(url.endswith(f"dates={date}") for url, date in frame.select("url", "dateURL").iter_rows())
    if league == "wbb":
        for disabled in (False, 0):
            assert read(season, ondays=disabled).equals(frame)
    body["leagues"][0]["calendar"] = []
    assert read(season).equals(frame.clear())
    del body["leagues"][0]["calendar"]
    with pytest.raises(AssetFetchError, match="calendar"):
        read(season)


def test_core_calendar_keeps_hyphens_in_on_days_links(monkeypatch):
    """Exercise the shared ESPN Core eventDate layout with the recorded NBA calendar."""
    from sportsdataverse.wnba import wnba_schedule

    payload = json.loads((FIX.parent / "league_calendar_nba.json").read_bytes())
    monkeypatch.setattr(wnba_schedule, "_download_json", lambda *a, **k: payload)
    read = wnba_schedule.espn_wnba_calendar
    frame = read(2027, ondays=True)
    dates = payload["eventDate"]["dates"]
    assert frame["dates"].to_list() == dates
    assert frame["dateURL"].to_list() == [value[:10] for value in dates]
    assert all(url.endswith(f"dates={date}") for url, date in frame.select("url", "dateURL").iter_rows())
    # The WNBA wrapper historically selects this endpoint for any non-None argument.
    for enabled in (False, 0):
        assert read(2027, ondays=enabled).equals(frame)
    dates.clear()
    assert read(2027, ondays=True).equals(frame.clear())
