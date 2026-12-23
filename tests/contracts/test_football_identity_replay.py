"""Projections from model_pbp_1999 and cfbfastR-cfb-raw game 401249031."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.football_drift import _cfb_evidence, _identity_rows, _reconcile


def test_bracketed_defender_cannot_become_a_passer():
    frame = pl.DataFrame(
        {
            "game_id": ["1999_01_DAL_WAS"] * 3,
            "play_id": [266, 78, 309],
            "desc": [
                "(10:26) [8] sacked at DAL 13 for -7 yards ([99]).",
                "(15:00) B.Johnson pass to [83] to WAS 42 for 6 yards (K.Pittman).",
                "(10:26) [22] left end pushed ob at WAS 39 for 14 yards ([50]).",
            ],
            "pass_attempt": [1, 1, 0],
            "rush_attempt": [0, 0, 1],
            "complete_pass": [0, 1, 0],
            "passer_player_name": [None, "B.Johnson", None],
            "rusher_player_name": [None] * 3,
            "receiver_player_name": [None] * 3,
        }
    )
    hits = list(_identity_rows("nfl_model_pbp", frame))
    assert {(r["play_id"], r["role"]) for r in hits} == {(266, "passer"), (78, "receiver"), (309, "rusher")}
    assert all(r["numeric"] and r["released_name"] is None for r in hits)


def test_raw_token_is_retained_even_if_play_was_excluded_by_processor(tmp_path: Path):
    game = 401249031
    play = 401249031102868503
    text = "- 1q pass incomplete"
    box = [
        {"athlete": {"id": i, "displayName": n}}
        for i, n in (("4034857", "Patrick O'Brien"), ("4243276", "Todd Centeio"), ("4572387", "Jordon Brookshire"))
    ]
    summary = {
        "header": {"id": str(game)},
        "drives": {"previous": [{"plays": [{"id": str(play), "text": text}]}]},
        "boxscore": {"players": [{"statistics": [{"name": "passing", "athletes": box}]}]},
    }
    parts = {"game_id": game, "data": [{"play_id": play, "passer_player_id": "4708731"}]}
    for sub, obj in (("json/raw", summary), ("play_participants/json", parts)):
        (tmp_path / sub).mkdir(parents=True)
        (tmp_path / sub / f"{game}.json").write_text(json.dumps(obj))
    evidence = _cfb_evidence(tmp_path, game)
    row = {"id": play, "source": text, "participant_id": 4708731}
    assert _reconcile(row, evidence) == {
        "raw_text": [text],
        "captured_ids": ["4708731"],
        "status": "no unique passing box match",
    }
    assert _reconcile({**row, "participant_id": 4572387}, evidence)["status"] == "id conflict"
    assert _reconcile({**row, "id": 401249031103849924}, evidence)["status"] == "unmatched source"
    summary["drives"]["current"] = summary["drives"]["previous"][0]
    (tmp_path / "json/raw" / f"{game}.json").write_text(json.dumps(summary))
    assert _cfb_evidence(tmp_path, game) == evidence
    summary["drives"]["previous"] = []
    (tmp_path / "json/raw" / f"{game}.json").write_text(json.dumps(summary))
    assert _cfb_evidence(tmp_path, game) == evidence
    parts["game_id"] = 400869336
    (tmp_path / "play_participants/json" / f"{game}.json").write_text(json.dumps(parts))
    with pytest.raises(ValueError, match="Wrong participant capture"):
        _cfb_evidence(tmp_path, game)
