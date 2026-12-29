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
