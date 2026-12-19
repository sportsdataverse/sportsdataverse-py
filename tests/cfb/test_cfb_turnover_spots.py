"""Real 2026 summaries from sportsdataverse/cfbfastR-cfb-raw@68a3a9f41c, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the corresponding 2026 play-by-play release rows.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.validation.pbp_invariants import evaluate

FIX = Path(__file__).parent / "fixtures" / "turnover_spots"
ODDS = {
    401858266: {"gameSpread": 3.0, "homeFavorite": True, "overUnder": 46.5, "gameSpreadAvailable": True},
    401856804: {"gameSpread": 11.5, "homeFavorite": False, "overUnder": 47.5, "gameSpreadAvailable": True},
    401856778: {"gameSpread": 21.0, "homeFavorite": True, "overUnder": 50.5, "gameSpreadAvailable": True},
    401856635: {"gameSpread": 40.5, "homeFavorite": True, "overUnder": 63.5, "gameSpreadAvailable": True},
}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


@pytest.mark.parametrize(
    ("game", "play", "yards"),
    [
        (401858266, 401858266242, 98),
        (401856804, 401856804138, 92),
        (401856778, 401856778545, 89),
        (401856635, 40185663551, 66),
    ],
)
def test_next_offense_starts_at_the_confirmed_spot(game, play, yards):
    df = _process(game)
    i = df["id"].to_list().index(play)
    assert df["end.pos_team.id"][i] == df["start.pos_team.id"][i + 1]
    assert df["end.yardsToEndzone"][i] == df["start.yardsToEndzone"][i + 1] == yards
    assert df["end.distance"][i] == df["start.distance"][i + 1] == 10
    if game == 401858266:
        assert df["EPA"][i] > -5
        pair = df.slice(i, 2)
        rules = {r.rule: r for r in evaluate(pair, league="cfb")}
        continuity = rules["ytg.continuity_next_snap"]
        assert continuity.n_checked == 1
        assert continuity.n_violations == 0
