"""Real ESPN summaries from sportsdataverse/cfbfastR-cfb-raw@6a95852148, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the archived game inputs.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures" / "ot_event_order"
ODDS = {401404065: {"gameSpread": 14.0, "homeFavorite": True, "overUnder": 59.75, "gameSpreadAvailable": True}}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def test_kansas_drives_and_deciding_interception():
    df = _process(401404065)
    assert df["period"].is_sorted()
    assert df["id"].n_unique() == df.height == 172
    assert df["id"][0] == 401404065101849902
    assert df.filter(df["scoringPlay"]).select("homeScore", "awayScore").rows()[:3] == [(7, 0), (14, 0), (14, 7)]
    ot = df.filter(df["period"] == 5)
    assert ot["id"].to_list() == [
        401404065105211175,
        401404065105212176,
        401404065105213177,
        401404065105214178,
        401404065105215179,
        401404065105211176,
        401404065105221182,
        401404065105222183,
        401404065105211177,
    ]
    assert ot["homeScore"].to_list() == [42] * 9
    assert ot["awayScore"].to_list() == [42] * 5 + [49] * 3 + [55]
    assert ot["home_wp_after"][-1] == pytest.approx(0)
    assert df["homeScore"].is_sorted() and df["awayScore"].is_sorted()
    with gzip.open(FIX / "401404065.json.gz", "rt", encoding="utf8") as f:
        events = json.load(f)["scoringPlays"]
    expected = [(int(e["id"]), e["homeScore"], e["awayScore"]) for e in events]
    changes = (df["homeScore"] != df["start.homeScore"]) | (df["awayScore"] != df["start.awayScore"])
    assert df.filter(changes).select("id", "homeScore", "awayScore").rows() == expected
    signed = [
        wpa if team == home else -wpa
        for wpa, team, home in df.select("wpa", "start.pos_team.id", "homeTeamId").iter_rows()
    ]
    assert df["home_wp_before"][0] + sum(signed) == pytest.approx(0, abs=1e-6)
