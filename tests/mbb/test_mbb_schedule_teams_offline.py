"""Offline `espn_mbb_schedule` / `espn_mbb_teams` checks on the real ESPN captures (B-M34).

The cases and their known-defect xfails live in :mod:`tests.espn_family_offline`, shared by the
8 hand-written families.
"""

import pytest

from tests.espn_family_offline import check_schedule, check_teams, schedule_cases, teams_cases


@pytest.mark.parametrize("case", schedule_cases("mbb"))
def test_mbb_schedule_offline(monkeypatch, case):
    check_schedule("mbb", case, monkeypatch)


@pytest.mark.parametrize("case", teams_cases("mbb"))
def test_mbb_teams_offline(monkeypatch, case):
    check_teams("mbb", case, monkeypatch)


def test_mbb_calendar_preserves_its_schema_for_no_game_days(monkeypatch):
    import json
    from pathlib import Path

    from sportsdataverse.mbb import mbb_schedule

    board = json.loads((Path(__file__).parents[1] / "fixtures/espn/scoreboard_mbb.json").read_bytes())
    monkeypatch.setattr(mbb_schedule, "_download_json", lambda *args, **kwargs: board)
    season = mbb_schedule.espn_mbb_calendar(2025)
    assert season.height == 131
    board["leagues"][0]["calendar"].clear()
    empty = mbb_schedule.espn_mbb_calendar(2025)
    assert empty.is_empty() and empty.schema == season.schema
