"""Unmodified (game, play, description, player) projections from nfl_model_pbp."""

import json
from pathlib import Path

import polars as pl

from tools.validation.football_drift import _description_sources


def test_missing_initial_spacing_is_distinct_from_a_review_or_a_spike():
    rows = json.loads(Path(__file__).with_name("nfl_description_sources.json").read_text(encoding="utf8"))
    frame = pl.DataFrame(rows)
    assert _description_sources("receiver_name_appears_in_desc", frame) == {
        "initial_spacing": 1,
        "review_placeholder": 1,
        "other": 1,
    }
    assert _description_sources("receiver_player_id_format", frame) == {}
