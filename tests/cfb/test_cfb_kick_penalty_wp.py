"""Real ESPN capture from cfbfastR-cfb-raw@e0ad1de26566 cfb/json/raw/401762792.json.

Retains boxscore, drives, gameInfo, header, pickcenter and scoringPlays.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.cfb import CFBPlayProcess
from tests.cfb._captured_odds import captured_odds


def test_made_field_goal_hands_off_to_the_penalty_before_enforcement():
    with gzip.open(Path(__file__).parent / "fixtures/summary_401762792.json.gz", "rt", encoding="utf8") as f:
        proc = CFBPlayProcess(gameId=401762792, join_participants=False)
        proc.espn_cfb_pbp(summary=json.load(f))
    # Check the exact odds message covered by test_default_odds_warn.
    with captured_odds(401762792):
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    rows = {r["id"]: r for r in proc.plays_frame.iter_rows(named=True)}
    fg, flag, kick = (rows[i] for i in (401762792104945901, 401762792104947102, 401762792104947103))
    assert fg["type.text"] == "Field Goal Good"
    assert flag["type.text"] == "Penalty" and flag["penalty_assessed_on_kickoff"]
    assert "KSU35 to KSU50" in flag["text"]
    for suffix in ("", "_naive"):
        before, after = "home_wp_before" + suffix, "home_wp_after" + suffix
        assert fg[after] == pytest.approx(flag[before])
        assert flag[after] == pytest.approx(kick[before])
        assert flag[before] != pytest.approx(flag[after])
