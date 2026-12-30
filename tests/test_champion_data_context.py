"""Join the captured Champion Data match to its fixture and in-period observations."""

import pytest

from sportsdataverse.providers.champion_data import champion_data_parsers as parsers
from sportsdataverse.providers.champion_data import champion_data_runtime as runtime
from tests.conftest import load_fixture


def test_match_event_and_player_periods_reconcile_without_summing_truncated_lists():
    fixtures = load_fixture("champion_data", "fixture")["fixture"]["match"]
    match = next(m for m in fixtures if m["matchId"] == 129490101)
    flow = load_fixture("champion_data", "score_flow")
    observations = flow["matchStats"]["scoreFlow"]["score"]
    scores = parsers.parse_champion_data_score_flow(flow)
    assert scores.select(
        "match_id", "score_number", "period", "period_seconds", "squad_id", "player_id", "points"
    ).rows() == [
        (match["matchId"], n, s["period"], s["periodSeconds"], s["squadId"], s["playerId"], s["scorepoints"])
        for n, s in enumerate(observations, 1)
    ]
    box = load_fixture("champion_data", "player_stats")
    stats = parsers.parse_champion_data_player_stats(box)
    expected = {
        (match["matchId"], p["squadId"], p["playerId"], p.get("period"))
        for table in ("playerStats", "playerPeriodStats")
        for p in box["matchStats"][table]["player"]
    }
    assert set(stats.select("match_id", "squad_id", "player_id", "period").rows()) == expected


@pytest.mark.parametrize(
    "name, route",
    [
        ("fixture", "12949/fixture.json"),
        ("score_flow", "12949/129490101.json"),
        ("player_stats", "12949/129490101.json"),
    ],
)
def test_route_reconstructs_the_captured_request_without_leaking_match_ids(monkeypatch, name, route):
    recorded = load_fixture("champion_data", name)
    body = {k: v for k, v in recorded.items() if k != "_request"}
    monkeypatch.setattr(runtime._rt, "_get", lambda url, **kwargs: body)
    assert runtime._get(f"{runtime.HOST}/{route}") == recorded
