"""Selection of one schedule row per captured ESPN event."""

import importlib
import json
from pathlib import Path

import pytest

from sportsdataverse._espn_schedule import _competition, _schedule_frame

FIXTURES = Path(__file__).parent / "fixtures/espn"


@pytest.mark.parametrize("capture", ["scoreboard_cfb.json", "mma/ufc/site-v2/scoreboard.json"])
def test_first_competition_determines_game_and_start(capture):
    event = json.loads((FIXTURES / capture).read_bytes())["events"][0]
    competitions = event["competitions"]
    first = competitions[0]
    row = _competition(event, lambda raw: raw, "espn", False)
    assert (row["id"], row["date"]) == (first["id"], first["date"])
    assert "season_type" not in first

    event["competitions"] = []
    assert _competition(event, lambda raw: raw, "espn", False) is None
    event["competitions"] = first
    assert _competition(event, lambda raw: raw, "espn", False) is None


def test_invalid_parser_result_warns_and_skips_the_game():
    event = json.loads((FIXTURES / "scoreboard_cfb.json").read_bytes())["events"][0]
    with pytest.warns(UserWarning, match=event["id"]):
        assert _competition(event, lambda raw: {"competitions": [raw["id"]]}, "cfb", False) is None


@pytest.mark.parametrize("league", ["cfb", "nba", "wnba", "mbb"])
def test_schedule_keeps_event_order_and_maps_teams_by_side(league):
    module = importlib.import_module(f"sportsdataverse.{league}.{league}_schedule")
    events = json.loads((FIXTURES / f"scoreboard_{league}.json").read_bytes())["events"]
    # Reverse the captured pair to make sure array position never decides which team is home.
    events[0]["competitions"][0]["competitors"].reverse()
    frame = _schedule_frame(events, module.scoreboard_event_parsing, league, week=league == "cfb")
    for event, row in zip(events, frame.iter_rows(named=True), strict=True):
        competition = event["competitions"][0]
        assert row["game_id"] == int(competition["id"])
        assert row["date"] == competition["date"]
        assert row["status_type_description"] == competition["status"]["type"]["description"]
        if league == "cfb":
            assert row["week"] == event["week"]["number"]
        if league == "mbb":
            assert row["neutral_site"] == competition.get("neutralSite")
        for entry in competition["competitors"]:
            side = entry["homeAway"]
            assert row[f"{side}_id"] == int(entry["team"]["id"])
            assert row[f"{side}_score"] == entry.get("score")
