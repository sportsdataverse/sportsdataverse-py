"""Offline `espn_nhl_schedule` / `espn_nhl_teams` checks on the real ESPN captures (B-M34).

The cases and their known-defect xfails live in :mod:`tests.espn_family_offline`, shared by the
8 hand-written families.
"""

import pytest

from tests.espn_family_offline import check_schedule, check_teams, schedule_cases, teams_cases


@pytest.mark.parametrize("case", schedule_cases("nhl"))
def test_nhl_schedule_offline(monkeypatch, case):
    check_schedule("nhl", case, monkeypatch)


@pytest.mark.parametrize("case", teams_cases("nhl"))
def test_nhl_teams_offline(monkeypatch, case):
    check_teams("nhl", case, monkeypatch)


def test_nhl_scoreboard_retains_each_captured_event_and_date():
    import json
    from pathlib import Path

    from sportsdataverse.nhl.nhl_schedule import scoreboard_event_parsing

    capture = Path(__file__).resolve().parents[1] / "fixtures/espn/scoreboard_nhl.json"
    events = json.loads(capture.read_bytes())["events"]
    assert len(events) == 5
    for event in events:
        identity = event["id"], event["date"]
        parsed = scoreboard_event_parsing(event)
        assert parsed is event
        assert (parsed["id"], parsed["date"]) == identity
        assert {"home", "away"} <= parsed["competitions"][0].keys()


def test_calendar_false_uses_captured_scoreboard_dates(monkeypatch):
    import json
    from pathlib import Path
    from sportsdataverse.nhl import nhl_schedule

    board = json.loads((Path(__file__).parents[1] / "fixtures/espn/scoreboard_nhl.json").read_bytes())
    monkeypatch.setattr(nhl_schedule, "_download_json", lambda *a, **kw: board)
    calendar = nhl_schedule.espn_nhl_calendar(2025, ondays=False)
    assert calendar.equals(nhl_schedule.espn_nhl_calendar(2025))
    assert calendar["dateURL"].to_list() == [date[:10].replace("-", "") for date in board["leagues"][0]["calendar"]]


def test_fallback_games_keep_unique_game_ids(monkeypatch):
    import polars as pl
    from sportsdataverse.nhl import nhl_loaders_extra

    games = pl.read_parquet("tests/fixtures/nhl_microstat/pbp_2024_slice.parquet").select("game_id", "season").unique()
    releases = iter([None, games, games.vstack(games.head(1))])
    monkeypatch.setattr(nhl_loaders_extra, "_read_release_parquet", lambda url: next(releases))
    assert nhl_loaders_extra.load_nhl_games().equals(games)
    with pytest.raises(ValueError, match="game_id"):
        nhl_loaders_extra.load_nhl_games()
