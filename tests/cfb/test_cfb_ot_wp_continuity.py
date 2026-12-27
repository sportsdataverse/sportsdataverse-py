"""Real ESPN summaries from sportsdataverse/cfbfastR-cfb-raw@6a95852148, cfb/json/raw.

Captures retain boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
Pregame odds are pinned to the archived game inputs.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.errors import PlayOrderWarning

FIX = Path(__file__).parent / "fixtures" / "ot_wp_continuity"
ODDS = {
    401856866: {"gameSpread": 4.5, "homeFavorite": False, "overUnder": 46.5, "gameSpreadAvailable": True},
    401862694: {"gameSpread": 20.5, "homeFavorite": True, "overUnder": 49.5, "gameSpreadAvailable": True},
    401404157: {"gameSpread": 3.5, "homeFavorite": False, "overUnder": 50.0, "gameSpreadAvailable": True},
}


def _process(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, odds_override=ODDS[game])
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


@pytest.mark.parametrize("game", [401856866, 401862694])
def test_tied_overtimes_hand_off_to_next_round(game):
    df = _process(game)
    ot = df.filter(df["period"] >= 5)
    if game == 401856866:
        miss = ot.filter(ot["id"] == 401856866796).row(0, named=True)
        assert miss["type.text"] == "Two Point Pass"
        # BYU's good try ends with Kansas and Kansas's miss with BYU: the end team is not who tried
        tries = ot.filter(ot["period"] == 7, ot["type.text"] == "Two Point Pass")
        assert tries["start.pos_team.id"].to_list() == [2305, 252]
        assert tries["end.pos_team.id"].to_list() == [252, 2305]
        assert miss["EP_end"] == 0
        assert miss["EPA"] == pytest.approx(-0.92, abs=0.01)
    for suffix in ("", "_naive"):
        before, after = ot["home_wp_before" + suffix], ot["home_wp_after" + suffix]
        assert after[:-1].to_list() == pytest.approx(before[1:].to_list())
        assert after[-1] == 0
        assert (ot.filter(ot["type.text"] == "Timeout")["wpa" + suffix] == 0).all()


def test_period_reversal_cannot_confirm_next_round():
    with pytest.warns(PlayOrderWarning, match="401404157"):
        df = _process(401404157)
    penalty = df.filter(df["id"] == 401404157105302435).row(0, named=True)
    kick = df.filter(df["id"] == 401404157105302446).row(0, named=True)
    # ESPN labels only the scoring kick as OT2. Liberty's false start and the kick
    # are on the same possession, so the raw label change cannot confirm a new round.
    assert (penalty["period.number"], kick["period.number"]) == (5, 6)
    assert penalty["period"] == kick["period"] == 6
    assert penalty["home_wp_after"] != pytest.approx(kick["home_wp_before"])
