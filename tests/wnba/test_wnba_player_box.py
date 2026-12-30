"""WNBA box score ordering and values on an ESPN game capture."""

import json
from pathlib import Path

from sportsdataverse.wnba.wnba_player_box import helper_wnba_player_box


def test_plus_minus_stays_between_fouls_and_points():
    source = Path(__file__).parents[1] / "fixtures/espn/summary_wnba.json"
    payload = json.loads(source.read_bytes())
    frame = helper_wnba_player_box(payload)
    assert frame.shape == (24, 57)
    i = frame.columns.index("fouls")
    assert frame.columns[i : i + 3] == ["fouls", "plus_minus", "points"]
    assert frame.select("athlete_display_name", "plus_minus").row(0) == ("Bridget Carleton", "-4")
    played = {
        int(entry["athlete"]["id"]): entry["stats"][category["keys"].index("plusMinus")]
        for side in payload["boxscore"]["players"]
        for category in side["statistics"]
        for entry in category["athletes"]
        if not entry["didNotPlay"]
    }
    assert {
        int(player): pm
        for player, pm, dnp in frame.select("athlete_id", "plus_minus", "did_not_play").iter_rows()
        if not dnp
    } == played
