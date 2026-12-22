"""The fetch decision belongs to the supplied context, never to a field inside it."""

import importlib
import json
from pathlib import Path

import pytest

from sportsdataverse.football.fox_common import _fox_odds_override
from sportsdataverse.football.sources.dispatch import SourceContext, SourceUnavailable


@pytest.fixture(params=["cfb", "nfl"])
def offline_fox(request, monkeypatch):
    league = request.param
    module = importlib.import_module(f"sportsdataverse.{league}.fox_pbp.to_espn_summary")

    def unexpected(*args, **kwargs):
        pytest.fail("an injected Fox event must not resolve an ID or fetch event data or odds")

    for name in ("_resolve_fox_event_id", "_fox_event_data", "_fox_event_odds"):
        monkeypatch.setattr(module, name, unexpected)
    return league, module._fox_adapter


def test_null_event_inside_injected_envelope_does_not_fetch(offline_fox):
    league, adapt = offline_fox
    with pytest.raises(SourceUnavailable, match="no event payload"):
        adapt(league, 0, SourceContext(payload={"data": None}))


def test_envelope_preserves_captured_game_and_optional_odds(offline_fox):
    league, adapt = offline_fox
    fixtures = Path(__file__).resolve().parents[1] / league / "fixtures" / "fox"
    if league == "nfl":
        row = json.loads((fixtures / "fox_nfl_401671775_meta.json").read_text(encoding="utf-8"))
        odds = json.loads((fixtures / "fox_nfl_401671775_odds.json").read_text(encoding="utf-8"))
    else:
        row = {"espn_event_id": "401856679", "home_espn_team_id": "130", "away_espn_team_id": "201", "season": 2026}
        odds = None
    event = int(row["espn_event_id"])
    body = (fixtures / f"fox_{league}_{event}.json").read_text(encoding="utf-8")
    payload = json.loads(body)
    expected_odds = _fox_odds_override(odds, payload["header"]["rightTeam"]["imageAltText"]) if odds else None
    bare = adapt(league, event, SourceContext(idmap_row=row, payload=payload, odds_override=expected_odds))
    wrapped = adapt(league, event, SourceContext(idmap_row=row, payload={"data": json.loads(body), "odds": odds}))
    assert wrapped.summary == bare.summary
    assert wrapped.native_ids == bare.native_ids
    assert wrapped.notes == bare.notes
    if league == "nfl":
        assert wrapped.odds_override == expected_odds
        assert wrapped.odds_override["gameSpread"] == 1.5
        assert wrapped.odds_override["overUnder"] == 46.5
    else:
        assert wrapped.odds_override == bare.odds_override
