"""Selection of one schedule row per captured ESPN event."""

import json
from pathlib import Path

import pytest

from sportsdataverse._espn_schedule import _competition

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
