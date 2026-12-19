"""Unmodified rows projected from the SportsDataverse 2026 season release.

scores.json projects header competitors and scoring boards from the same games
in sportsdataverse/cfbfastR-cfb-raw@68a3a9f41c (cfb/json/raw). These files
deliberately retain the original issues even after the processor is fixed.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.validation.pbp_invariants import evaluate

FIX = Path(__file__).parent / "fixtures" / "play_accounting"


def _rules(game):
    scores = json.loads((FIX / "scores.json").read_text(encoding="utf8"))
    df = pl.read_parquet(FIX / "released.parquet").filter(pl.col("game_id") == game)
    return {r.rule: r for r in evaluate(df, summary=scores[str(game)], league="cfb")}


def test_missing_shootout_endpoints_even_with_correct_final():
    rules = _rules(401858528)
    assert [s["id"] for s in rules["wp.play_coverage"].samples] == [401858528819, 401858528828]
    assert rules["wp.terminal_row"].n_violations == 0
    assert rules["wp.play_accounting"].n_checked == 177
    assert rules["wp.play_accounting"].n_violations == 0


def test_rice_points_already_on_board_before_the_winning_touchdown():
    rules = _rules(401862830)
    assert rules["score.event_board"].samples == [
        {"id": 401862830694, "expected": [27, 24, 27, 31], "observed": [27, 31, 27, 31]}
    ]
    # Every individual change balances, but the original release has gaps
    # between plays. Preserve that signal when pos_team is a display name.
    assert rules["wp.play_accounting"].n_violations == 0
    assert rules["wp.wpa_sums_to_result"].samples[0]["drift"] == pytest.approx(-0.179706935)


def test_reversed_field_after_fourth_down():
    rules = _rules(401858266)
    assert rules["ep.mirrored_next_snap"].samples[0]["id"] == 401858266242


def test_ambiguous_scoring_summary_does_not_supply_an_oracle():
    assert "score.event_board" not in _rules(401862800)
