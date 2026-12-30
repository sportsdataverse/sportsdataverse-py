"""``mlb_api_extra`` sends list-like params through the shared ``_csv`` (B-L86). Offline."""

from __future__ import annotations

import numpy as np
import pytest

from sportsdataverse.mlb import mlb_api_extra, mlb_game_pks


@pytest.mark.parametrize(
    ("league_id", "wire"),
    [({104, 103}, "103,104"), ([103, 104], "103,104"), (np.array([103, 104]), "103,104"), (103.0, "103")],
    ids=["set", "list", "numpy", "float"],
)
def test_league_id_reaches_the_wire_as_csv(league_id, wire, monkeypatch):
    """The private copy sent a set as the text ``"{103, 104}"`` and a float as ``"103.0"``."""
    sent = {}
    monkeypatch.setattr(mlb_api_extra, "_get", lambda path, params=None, **kw: sent.update(params) or {})
    mlb_api_extra.mlb_schedule(date="2024-07-01", league_id=league_id)
    assert sent["leagueId"] == wire


@pytest.fixture
def sent(monkeypatch):
    out: dict = {}
    monkeypatch.setattr(mlb_api_extra, "_get", lambda path, params=None, **kw: out.update(params) or {})
    return out


def test_leaders_of_a_level_over_a_span_of_days(sent):
    mlb_api_extra.mlb_stats_leaders(
        "homeRuns",
        sport_id=11,
        stat_type="byDateRange",
        start_date="2026-07-01",
        end_date="2026-07-10",
        player_pool="all",
    )
    assert {k: sent[k] for k in ("sportId", "statType", "startDate", "endDate", "playerPool")} == {
        "sportId": 11, "statType": "byDateRange", "startDate": "2026-07-01", "endDate": "2026-07-10", "playerPool": "all"
    }  # fmt: skip


def test_stats_of_a_level_sorted_by_one_stat(sent):
    mlb_api_extra.mlb_stats("season", "hitting", sport_id=12, sort_stat="homeRuns", order="desc", position="SS")
    assert (sent["sportId"], sent["sortStat"], sent["order"], sent["position"]) == (12, "homeRuns", "desc", "SS")


def test_a_day_of_several_levels(sent):
    assert mlb_game_pks("2026-07-10", sport_ids=[11, 12]).height == 0
    assert (sent["sportId"], sent["date"], sent["hydrate"]) == ("11,12", "2026-07-10", "team")


def test_get_resource_drops_only_unset_params(monkeypatch):
    import json
    from pathlib import Path

    source = Path(__file__).resolve().parents[1] / "fixtures/mlb_game_state/schedule_2024_09_30.json"
    data = json.loads(source.read_bytes())
    sent = {}

    class Schedule:
        status_code = 200

        def json(self):
            return json.loads(source.read_bytes())

    def download(**kw):
        sent.update(kw)
        return Schedule()

    monkeypatch.setattr(mlb_api_extra, "download", download)
    params = {"date": "2024-09-30", "teamId": None, "offset": 0, "useLatestGames": False}
    assert mlb_api_extra._get("/api/v1/schedule", params) == data
    assert sent["params"] == {"date": "2024-09-30", "offset": 0, "useLatestGames": False}
    assert "teamId" in params
