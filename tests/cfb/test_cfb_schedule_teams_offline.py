"""Offline `espn_cfb_schedule` / `espn_cfb_teams` checks on the real ESPN captures (B-M34).

The cases and their known-defect xfails live in :mod:`tests.espn_family_offline`, shared by the
8 hand-written families.
"""

import pytest

from tests.espn_family_offline import check_schedule, check_teams, schedule_cases, teams_cases


@pytest.mark.parametrize("case", schedule_cases("cfb"))
def test_cfb_schedule_offline(monkeypatch, case):
    check_schedule("cfb", case, monkeypatch)


@pytest.mark.parametrize("case", teams_cases("cfb"))
def test_cfb_teams_offline(monkeypatch, case):
    check_teams("cfb", case, monkeypatch)


@pytest.mark.parametrize(("month", "day", "season"), [(8, 14, 2023), (8, 15, 2024), (9, 1, 2024)])
def test_august_rollover(monkeypatch, month, day, season):
    import datetime
    from types import SimpleNamespace
    from sportsdataverse.cfb import cfb_schedule

    now = datetime.datetime(2024, month, day)
    monkeypatch.setattr(cfb_schedule, "datetime", SimpleNamespace(datetime=SimpleNamespace(now=lambda: now)))
    assert cfb_schedule.most_recent_cfb_season() == season


def test_core_dates_keep_dashes_and_retain_types_when_empty(monkeypatch):
    """Replay the common ESPN eventDate envelope from its basketball Core capture."""
    import json
    from pathlib import Path
    from sportsdataverse.cfb import cfb_schedule
    from sportsdataverse.errors import AssetFetchError

    payload = json.loads((Path(__file__).parents[1] / "fixtures/espn/league_calendar_nba.json").read_bytes())
    monkeypatch.setattr(cfb_schedule, "_download_json", lambda *a, **k: payload)
    frame = cfb_schedule.espn_cfb_calendar(2026, ondays=True)
    dates = payload["eventDate"]["dates"]
    assert frame["dateURL"].to_list() == [s[:10] for s in dates]
    assert all(
        url.endswith(f"/college-football/scoreboard?dates={date}")
        for url, date in frame.select("url", "dateURL").iter_rows()
    )
    dates.clear()
    assert cfb_schedule.espn_cfb_calendar(2026, ondays=True).equals(frame.clear())
    del payload["eventDate"]
    with pytest.raises(AssetFetchError, match="calendar"):
        cfb_schedule.espn_cfb_calendar(2026, ondays=True)
