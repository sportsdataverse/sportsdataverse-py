"""Replay team-sport providers against their own recorded identifiers, sides and filters."""

from __future__ import annotations

import json
from pathlib import Path
from xml.etree import ElementTree

import pytest

from sportsdataverse import _codegen_runtime
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.rugby import world_rugby
from sportsdataverse.rugby.world_rugby_parsers import parse_world_rugby_match_lineups, parse_world_rugby_match_timeline
from sportsdataverse.rugby_league import nrl
from sportsdataverse.rugby_league.nrl_parsers import parse_nrl_match_lineups, parse_nrl_match_player_stats
from sportsdataverse.volleyball import fivb, lovb_runtime, mlv_runtime
from sportsdataverse.volleyball.lovb_parsers import parse_lovb_player_match_stats, parse_lovb_team_match_stats
from sportsdataverse.volleyball.mlv_parsers import parse_mlv_roster, parse_mlv_rosters


def _load(name: str) -> dict:
    return json.loads((Path(__file__).parent / "fixtures" / f"{name}.json").read_bytes())


@pytest.mark.parametrize(
    ("name", "fetch", "operation", "sets"),
    [
        ("beach_matches", fivb.fivb_beach_matches, "GetBeachMatchList", 3),
        ("volleyball_matches", fivb.fivb_volleyball_matches, "GetVolleyMatchList", 5),
    ],
)
def test_fivb_match_queries_and_unplayed_sets(monkeypatch, name, fetch, operation, sets):
    raw = _load(f"fivb/{name}")
    matches = raw["responses"][0]["data"]
    tournament = matches[0]["noTournament"]

    def replay(url, data, **kwargs):
        request = ElementTree.fromstring(data["Request"]).find("Request")
        assert request.get("Type") == operation
        assert request.find("Filter").attrib == {"NoTournament": str(tournament)}
        return {"responses": raw["responses"]}

    monkeypatch.setattr(_codegen_runtime, "_get", replay)
    rows = fetch(tournament).rows(named=True)
    assert len(rows) == len(matches)
    for match, row in zip(matches, rows):
        assert row["match_id"] == match["no"]
        assert row["tournament_id"] == match["noTournament"] == tournament
        for side in "AB":
            for n in range(1, sets + 1):
                assert row[f"team_{side.lower()}_set_{n}"] == match[f"pointsTeam{side}Set{n}"]


def test_lovb_player_rows_and_team_scopes_share_the_captured_match():
    players = _load("lovb/player_match_stats")
    teams = _load("lovb/team_match_stats")
    assert teams["gameId"] == players["gameId"]
    assert parse_lovb_player_match_stats(players).select("match_id", "player_id", "team", "sets_played").rows() == [
        (players["gameId"], int(p["athlete"]["id"]), p["athlete"]["pro_team"]["slug"], p["sets_played"])
        for p in players["boxScore"]["mainMatch"]
    ]
    assert parse_lovb_team_match_stats(teams).select("match_id", "team_id", "scope").rows() == [
        (teams["gameId"], int(t["team"]["id"]), t["type"]) for t in teams["teamComparison"]
    ]


def test_lovb_statistics_need_all_three_sections(monkeypatch):
    # The captures retain each extracted table separately, not the full provider HTML.
    parts = {
        "teams": _load("lovb/team_stats")["teams"],
        "players": _load("lovb/player_stats")["players"],
        "totals": _load("lovb/player_totals")["totals"],
    }
    for key in parts:
        monkeypatch.setattr(lovb_runtime, f"_{key.upper()}", lambda html, name=key: parts[name])
    assert lovb_runtime._statistics("") == parts
    for key in parts:
        with monkeypatch.context() as patch:
            patch.setattr(lovb_runtime, f"_{key.upper()}", lambda html: None)
            assert lovb_runtime._statistics("") is None


def test_mlv_memberships_retain_both_player_and_roster_slot_keys():
    raw = _load("mlv/roster")
    rosters = parse_mlv_rosters(_load("mlv/rosters"))
    roster_id = int(raw["_request"]["roster_id"])
    assert rosters["roster_id"].to_list().count(roster_id) == 1
    assert parse_mlv_roster(raw).select("roster_id", "player_roster_id", "player_id").rows() == [
        (roster_id, entry["id"], entry["player"]["id"]) for entry in raw["data"]
    ]


@pytest.mark.parametrize("count", [True, -1, 0, 1.5, "two", mlv_runtime.MAX_PAGES + 1])
def test_mlv_invalid_last_page_stops_before_a_second_request(monkeypatch, count):
    raw = _load("mlv/roster")
    responses = iter([{**raw, "meta": {"last_page": count}}])
    monkeypatch.setattr(_codegen_runtime, "_get", lambda *args, **kwargs: next(responses))
    with pytest.raises(AssetFetchError, match="last_page"):
        mlv_runtime._get("https://mlvb.com/api/rosters/278/player-rosters")


def test_mlv_pages_do_not_mutate_the_initial_response(monkeypatch):
    raw = _load("mlv/roster")
    first = raw["data"][:8]
    requested = []

    def replay(url, params, cache_ttl, **kwargs):
        assert cache_ttl == 0
        requested.append(params.get("page"))
        return {"data": raw["data"][8:] if "page" in params else first, "meta": {"last_page": "2"}}

    monkeypatch.setattr(_codegen_runtime, "_get", replay)
    result = mlv_runtime._get("https://mlvb.com/api/rosters/278/player-rosters", cache_ttl=60)
    assert requested == [None, "2"]
    assert result["data"] == raw["data"]
    assert first == raw["data"][:8]


def test_rugby_timeline_keeps_substitutions_and_their_side():
    raw = _load("world_rugby/match_timeline")
    teams = raw["match"]["teams"]
    events = parse_world_rugby_match_timeline(raw)
    assert events.select("type", "team_id", "player_id", "clock_seconds").rows() == [
        (e["type"], teams[e["teamIndex"]]["id"], e["playerId"], e["time"]["secs"]) for e in raw["timeline"]
    ]
    # Lineups were trimmed to three players per side. Compare all players retained in both captures.
    roster = parse_world_rugby_match_lineups(_load("world_rugby/match_lineups"))
    overlap = events.join(roster, on=["match_id", "player_id"], suffix="_squad")
    assert overlap.height > 0 and overlap["team_id"].equals(overlap["team_id_squad"])


@pytest.mark.parametrize("bad_index", [True, False, [], {}])
def test_malformed_rugby_team_does_not_change_the_score_or_discard_other_events(bad_index):
    raw = _load("world_rugby/match_timeline")
    expected = parse_world_rugby_match_timeline(raw)
    raw["timeline"][0]["teamIndex"] = bad_index
    events = parse_world_rugby_match_timeline(raw)
    assert events.select("home_away", "team_id", "team_name").row(0) == (None, None, None)
    assert events["points"].equals(expected["points"])
    assert events.slice(1).equals(expected.slice(1))


def test_world_rugby_squad_preserves_both_path_keys_and_explicit_page(monkeypatch):
    raw = _load("world_rugby/event_squad")
    keys = raw["_request"]
    seen = []

    def replay(url, params, **kwargs):
        assert url.endswith(f"/event/{keys['event_id']}/squad/{keys['team_id']}")
        seen.append(params)
        return {k: v for k, v in raw.items() if k != "_request"}

    monkeypatch.setattr(_codegen_runtime, "_get", replay)
    answer = world_rugby.world_rugby_event_squad(**keys, params={"page": 0}, return_parsed=False)
    assert seen == [{"page": "0"}]
    assert answer["_request"] == {**keys, "page": "0"}


def test_nrl_player_keys_agree_across_statistics_and_lineups():
    raw = _load("nrl/match_lineups")
    lineups = parse_nrl_match_lineups(raw)
    stats = parse_nrl_match_player_stats(_load("nrl/match_player_stats"))
    assert lineups.select("team_id", "player_id", "position").rows() == [
        (raw[side]["teamId"], p["playerId"], p["position"])
        for side in ("homeTeam", "awayTeam")
        for p in raw[side]["players"]
    ]
    keys = ["match_id", "team_id", "player_id"]
    assert stats.select(keys).sort(keys).equals(lineups.select(keys).sort(keys))


def test_nrl_draw_path_survives_a_query_filter(monkeypatch):
    raw = _load("nrl/match_lineups")
    path = raw["_request"]["match_path"]

    def replay(url, params, **kwargs):
        assert url == f"https://www.nrl.com/draw/{path}/data"
        assert params == {"round": str(raw["roundNumber"])}
        return {k: v for k, v in raw.items() if k != "_request"}

    monkeypatch.setattr(_codegen_runtime, "_get", replay)
    answer = nrl.nrl_match_lineups(path, params={"round": raw["roundNumber"]}, return_parsed=False)
    assert answer["_request"] == {"match_path": path, "round": str(raw["roundNumber"])}
