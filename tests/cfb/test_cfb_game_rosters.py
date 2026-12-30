"""Offline regression tests for espn_cfb_game_rosters long-tail robustness.

Two failure modes surfaced by the 22-year CFB backfill, both fixed in
``sportsdataverse/cfb/cfb_game_rosters.py``:

1. Older games (e.g. pre-2021) omit the team-level ``statistics`` ``$ref`` in
   the competitors payload, so ``statistics_href`` is absent and the strict
   ``items.rename({..., "statistics_href": "team_statistics_href"})`` raised
   ``polars.exceptions.ColumnNotFoundError`` for the whole game.
2. A single team's ``/roster`` sub-endpoint can 404 (``NoESPNDataError``) while
   the other team's roster exists; the per-team loop used to let that one 404
   fail the entire game, discarding the recoverable team's roster too.

These are unit tests of the pure helpers (no network) — ``download`` is
monkeypatched so the team-roster branches are exercised deterministically.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse import _espn_game_rosters
from sportsdataverse.cfb.cfb_game_rosters import helper_cfb_game_items, helper_cfb_roster_items
from sportsdataverse.errors import NoESPNDataError


def _competitor(team_id: int, *, with_statistics: bool) -> dict:
    item = {
        "id": str(team_id),
        "uid": f"s:20~l:23~t:{team_id}",
        "order": 0,
        "homeAway": "home",
        "winner": True,
        "team": {"$ref": f"http://core/teams/{team_id}"},
    }
    if with_statistics:
        item["statistics"] = {"$ref": f"http://core/teams/{team_id}/statistics"}
    return item


def test_game_items_without_statistics_ref_does_not_raise():
    """Regression #1: a competitors payload missing the ``statistics`` ``$ref``
    must flatten cleanly (no ColumnNotFoundError) and simply omit
    ``team_statistics_href``."""
    summary = {"items": [_competitor(52, with_statistics=False), _competitor(2641, with_statistics=False)]}
    items = helper_cfb_game_items(summary)
    assert isinstance(items, pl.DataFrame)
    assert items.height == 2
    assert "team_id" in items.columns and "team_uid" in items.columns
    assert "team_statistics_href" not in items.columns
    assert sorted(items["team_id"].to_list()) == [52, 2641]


def test_game_items_with_statistics_ref_renames():
    """When the ``statistics`` ``$ref`` is present it is renamed to
    ``team_statistics_href`` (unchanged happy-path behavior)."""
    summary = {"items": [_competitor(52, with_statistics=True)]}
    items = helper_cfb_game_items(summary)
    assert "team_statistics_href" in items.columns


class _FakeResp:
    def __init__(self, payload: dict):
        self._payload = payload

    def json(self) -> dict:
        return self._payload


def _roster_entry(player_id: int) -> dict:
    return {
        "playerId": player_id,
        "period": 0,
        "active": True,
        "forPlayerId": 0,
        "starter": True,
        "athlete": {"$ref": f"http://core/athletes/{player_id}"},
    }


def test_roster_items_one_team_404_recovers_other(monkeypatch):
    """Regression #2: when one team's roster 404s, the other team's roster is
    still recovered instead of failing the whole game."""
    items = pl.DataFrame({"team_id": [52, 2641]})

    def fake_download(url, **kwargs):
        if url.endswith("/2641/roster"):
            raise NoESPNDataError("NoESPNDataError: No data found for " + url)
        return _FakeResp({"entries": [_roster_entry(101), _roster_entry(102)]})

    monkeypatch.setattr(_espn_game_rosters, "download", fake_download)  # the shared roster_items body (task 6.1)
    out = helper_cfb_roster_items(items=items, summary_url="http://core/competitors")
    assert isinstance(out, pl.DataFrame)
    assert out.height == 2  # only team 52's two entries
    assert out["team_id"].unique().to_list() == [52]


def test_roster_items_all_teams_404_raises(monkeypatch):
    """When every team's roster 404s the game genuinely has no roster data, so a
    single NoESPNDataError is raised (caught upstream and degraded to empty)."""
    items = pl.DataFrame({"team_id": [52, 2641]})

    def fake_download(url, **kwargs):
        raise NoESPNDataError("NoESPNDataError: No data found for " + url)

    monkeypatch.setattr(_espn_game_rosters, "download", fake_download)  # the shared roster_items body (task 6.1)
    with pytest.raises(NoESPNDataError):
        helper_cfb_roster_items(items=items, summary_url="http://core/competitors")


def test_roster_items_differing_team_columns_concat(monkeypatch):
    """Regression #3: the two teams' roster-entry payloads can carry different
    column sets (e.g. one has ``jersey``, the other ``didNotPlay``). A
    ``how="vertical"`` concat raised polars ShapeError ("column names don't
    match: jersey and ...") and lost the whole game; ``how="diagonal"`` unions
    the columns and keeps both teams."""
    items = pl.DataFrame({"team_id": [52, 2641]})

    def _entry(pid, **extra):
        e = {
            "playerId": pid,
            "period": 0,
            "active": True,
            "forPlayerId": 0,
            "starter": True,
            "athlete": {"$ref": f"http://core/athletes/{pid}"},
        }
        e.update(extra)
        return e

    def fake_download(url, **kwargs):
        if url.endswith("/52/roster"):
            return _FakeResp({"entries": [_entry(101, jersey="7"), _entry(102, jersey="9")]})
        return _FakeResp({"entries": [_entry(201, didNotPlay=True), _entry(202, didNotPlay=False)]})

    monkeypatch.setattr(_espn_game_rosters, "download", fake_download)  # the shared roster_items body (task 6.1)
    out = helper_cfb_roster_items(items=items, summary_url="http://core/competitors")
    assert out.height == 4
    assert set(out["team_id"].unique().to_list()) == {52, 2641}
    assert "jersey" in out.columns and "did_not_play" in out.columns


def test_game_roster_entries_reads_the_team_pages_not_each_athlete(monkeypatch):
    """CFBPlayProcess's roster: competitors + one roster page per team (3 requests), never the
    per-athlete Core v2 fetch espn_cfb_game_rosters makes (~230 a game)."""
    from sportsdataverse.cfb import cfb_game_rosters as cgr

    comp = "https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/events/9/competitions/9/competitors"
    pages = {
        comp: {"items": [{"id": "52", "$ref": f"{comp}/52"}, {"id": "2641", "$ref": f"{comp}/2641"}]},
        f"{comp}/52/roster": {
            "entries": [
                {
                    **_roster_entry(101),
                    "displayName": "B. Glenn",
                    "jersey": "94",
                    "position": {"$ref": "http://core/positions/8"},
                }
            ]
        },
        f"{comp}/2641/roster": {
            "entries": [
                {
                    **_roster_entry(201),
                    "displayName": "K. Smith",
                    "jersey": "7",
                    "position": {"$ref": "http://core/positions/21"},
                }
            ]
        },
    }
    calls = []

    def fake_download(url, **kwargs):
        calls.append(url)
        return _FakeResp(pages[url])

    monkeypatch.setattr(cgr, "download", fake_download)
    monkeypatch.setattr(_espn_game_rosters, "download", fake_download)
    out = cgr._game_roster_entries(9)
    assert calls == [comp, f"{comp}/52/roster", f"{comp}/2641/roster"]
    assert out.to_dicts() == [
        {
            "athlete_id": 101,
            "team_id": 52,
            "full_name": "B. Glenn",
            "position_href": "http://core/positions/8",
            "jersey": "94",
        },
        {
            "athlete_id": 201,
            "team_id": 2641,
            "full_name": "K. Smith",
            "position_href": "http://core/positions/21",
            "jersey": "7",
        },
    ]


def test_game_roster_entries_fetches_names_only_for_unnamed_entries(monkeypatch):
    """Older games' roster entries carry no displayName (none of a 2013 game's 77); only those
    athletes are fetched, for the names the pre-2014 text matching needs."""
    from sportsdataverse.cfb import cfb_game_rosters as cgr

    comp = "https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/events/9/competitions/9/competitors"
    pages = {
        comp: {"items": [{"id": "52", "$ref": f"{comp}/52"}]},
        f"{comp}/52/roster": {"entries": [{**_roster_entry(101), "displayName": "B. Glenn"}, _roster_entry(102)]},
        "http://core/athletes/102": {
            "id": "102",
            "uid": "s:20~a:102",
            "guid": "g102",
            "type": "football",
            "fullName": "Sam Old",
            "displayName": "Sam Old",
        },
    }
    calls = []

    def fake_download(url, **kwargs):
        calls.append(url)
        return _FakeResp(pages[url])

    monkeypatch.setattr(cgr, "download", fake_download)
    monkeypatch.setattr(_espn_game_rosters, "download", fake_download)
    out = cgr._game_roster_entries(9)
    assert calls == [comp, f"{comp}/52/roster", "http://core/athletes/102"]
    assert dict(zip(out["athlete_id"], out["full_name"])) == {101: "B. Glenn", 102: "Sam Old"}


def test_competitor_paths_use_one_whole_game_id(monkeypatch):
    import json
    from pathlib import Path

    from sportsdataverse.cfb import cfb_game_rosters as cgr

    path = Path(__file__).parents[1] / "fixtures" / "espn_game_rosters" / "event_competitors_cfb.json"
    body = json.loads(path.read_text(encoding="utf-8"))
    expected = body["items"][0]["$ref"].rsplit("/", 1)[0].replace("http://", "https://")
    calls = []

    def download(_client, url, **kwargs):
        calls.append(url)
        return body

    monkeypatch.setattr(cgr, "_download_json", download)
    assert cgr.espn_cfb_game_rosters(401636892.0, raw=True) == body
    assert calls == [expected]
    for read in (cgr.espn_cfb_game_rosters, cgr._game_roster_entries):
        with pytest.raises(ValueError, match="game_id"):
            read(401636892.5)
    assert calls == [expected]
