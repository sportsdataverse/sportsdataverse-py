from datetime import date
from pathlib import Path

from sportsdataverse.wbb.wbb_schedule import espn_wbb_calendar, most_recent_wbb_season
from tests.codegen.test_runtime_errors import _route

CAPTURE = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "scoreboard_wbb.json"


def test_wbb_calendar_season_is_an_int(monkeypatch):
    """B-L9 / R855-7: ``season=None`` means the current season and ``2024.0`` is requested as ``2024``."""
    body = CAPTURE.read_text(encoding="utf-8")
    calls = _route(monkeypatch, lambda url: (200, body, "application/json"))
    cal = espn_wbb_calendar(season=2024.0)
    espn_wbb_calendar()
    assert calls[0].endswith("dates=2024")
    assert calls[1].endswith(f"dates={most_recent_wbb_season()}")
    assert cal.height == 116  # the capture's leagues[0].calendar


def test_schedule_helper_keeps_espn_record_fields_in_list_strings(monkeypatch):
    import json

    from sportsdataverse.wbb.wbb_schedule import espn_wbb_schedule, helper_wbb_schedule

    body = CAPTURE.read_text(encoding="utf-8")
    _route(monkeypatch, lambda url: (200, body, "application/json"))
    raw = espn_wbb_schedule(dates=20241201)
    result = helper_wbb_schedule(raw, pbp_game_ids=[], team_box_game_ids=[], player_box_game_ids=[])
    events = json.loads(body)["events"]
    assert result.height == len(events) > 0
    for event in events:
        row = result.filter(game_id=int(event["id"])).row(0, named=True)
        for team in event["competitions"][0]["competitors"]:
            records = row[team["homeAway"] + "_records"]
            assert team["records"] and all(record["summary"] in records for record in team["records"])


def test_schedule_preserves_local_game_day_and_empty_schema(monkeypatch):
    from sportsdataverse.wbb.wbb_schedule import espn_wbb_schedule, helper_wbb_schedule

    body = CAPTURE.read_text(encoding="utf-8")
    _route(monkeypatch, lambda url: (200, body, "application/json"))
    raw = espn_wbb_schedule(dates=20241201)
    games = helper_wbb_schedule(raw, pbp_game_ids=[], team_box_game_ids=[], player_box_game_ids=[])
    late = games.filter(game_id=401724075).row(0, named=True)
    assert late["date"] == "2024-12-02T00:30Z"
    assert late["game_date"] == date(2024, 12, 1)
    assert late["status_type_name"] == "STATUS_FINAL"
    empty = helper_wbb_schedule(raw.head(0), pbp_game_ids=[], team_box_game_ids=[], player_box_game_ids=[])
    assert empty.is_empty()
    assert empty.schema == games.schema
