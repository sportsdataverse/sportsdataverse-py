"""Offline `espn_nba_schedule` / `espn_nba_teams` checks on the real ESPN captures (B-M34).

The cases and their known-defect xfails live in :mod:`tests.espn_family_offline`, shared by the
8 hand-written families.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba import nba_schedule

from tests.espn_family_offline import check_schedule, check_teams, schedule_cases, teams_cases


@pytest.mark.parametrize("case", schedule_cases("nba"))
def test_nba_schedule_offline(monkeypatch, case):
    check_schedule("nba", case, monkeypatch)


@pytest.mark.parametrize("case", teams_cases("nba"))
def test_nba_teams_offline(monkeypatch, case):
    check_teams("nba", case, monkeypatch)


def test_scoreboard_calendar_preserves_source_dates_and_url_keys(monkeypatch):
    path = Path(__file__).parents[1] / "fixtures" / "espn" / "scoreboard_nba.json"
    body = json.loads(path.read_text(encoding="utf-8"))
    monkeypatch.setattr(nba_schedule, "_download_json", lambda *_args, **_kwargs: body)
    result = nba_schedule.espn_nba_calendar(season=2025)
    assert result["datetime"].to_list() == body["leagues"][0]["calendar"]
    for row in result.iter_rows(named=True):
        date = row["datetime"][:10]
        assert row["date"] == date == "-".join((row["year"], row["month"], row["day"]))
        assert row["dateURL"] == date.replace("-", "")
        assert row["url"].endswith(f"?dates={row['dateURL']}")
    body["leagues"][0]["calendar"].clear()
    empty = nba_schedule.espn_nba_calendar(season=2025)
    assert empty.is_empty()
    assert empty.schema == result.schema


def test_on_days_calendar_retains_string_schema_without_dates(monkeypatch):
    path = Path(__file__).parents[1] / "fixtures" / "espn" / "league_calendar_nba.json"
    body = json.loads(path.read_text(encoding="utf-8"))
    monkeypatch.setattr(nba_schedule, "_download_json", lambda *_args, **_kwargs: body)
    full = nba_schedule.espn_nba_calendar(season=2027, ondays=True)
    assert full["dates"].to_list() == body["eventDate"]["dates"]
    assert full["dateURL"].to_list() == [date[:10] for date in body["eventDate"]["dates"]]
    body["eventDate"]["dates"].clear()
    empty = nba_schedule.espn_nba_calendar(season=2027, ondays=True)
    assert empty.is_empty()
    assert empty.schema == full.schema == dict.fromkeys(("dates", "dateURL", "url"), pl.Utf8)
