"""Replay captured v3 sides and mutate only the evidence under review."""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors
from tools.validation.box_basketball_evidence import basketball

_ROOT = Path(__file__).parents[1] / "fixtures/espn/basketball_pbp/v3"


@pytest.fixture(scope="module", params=["nba_play_by_play_2026", "wnba_play_by_play_2025"])
def game(request):
    return add_v3_descriptors(pl.read_parquet(_ROOT / f"{request.param}.parquet"))


@pytest.fixture
def shot(game):
    return game.filter(pl.col("is_assisted") & (pl.col("team_id") > 0) & (pl.col("person_id") > 0)).head(1)


def _key(frame):
    return frame.select("game_id", "team_id").row(0, named=True)


def test_scope_keeps_identifiers_exact_and_does_not_export_text(game, shot):
    key = _key(shot)
    side = game.filter(**key)
    expected = side.filter(pl.col("is_made_shot"))
    evidence = basketball(game, key)
    assert 0 < evidence["rows"] == side.height < game.height
    assert evidence["made_shots"] == expected.height > 0
    assert evidence["supported_field_goal_points"] == expected["shot_value"].sum()
    assert evidence["assists"]["flagged"] == expected["is_assisted"].sum() > 0
    assert evidence["assists"]["text_annotations"] == expected["is_assisted"].sum()
    assert shot["description"].item() not in json.dumps(evidence, allow_nan=False)
    absent = basketball(shot, dict(key, player_id=-1))
    assert absent["player"]["direct_events"] == 0
    assert basketball(shot, dict(key, team_id=-1))["rows"] == 0


def test_text_flags_and_names_can_disagree_without_assigning_a_pass(shot):
    key = _key(shot)
    flags = basketball(shot.drop("assist_player_name"), key)
    assert flags["assists"]["positive_flag_without_name"] == 1
    assert "assist_player_name" in flags["missing_fields"]
    text = basketball(shot.drop("is_assisted"), key)
    assert text["assists"]["unknown_flags"] == text["assists"]["text_without_positive_flag"] == 1
    negative = basketball(shot.with_columns(is_assisted=pl.lit(False)), key)
    assert negative["assists"]["name_with_negative_flag"] == 1
    assert "assist signals disagree" in negative["flags"]


def test_target_player_mentions_require_a_unique_teammate(game, shot):
    key = _key(shot)
    peers = game.filter(**key).filter(
        (pl.col("person_id") > 0)
        & (pl.col("person_id") != key["team_id"])
        & (pl.col("person_id") != shot["person_id"].item())
    )
    peers = peers.unique("person_id", maintain_order=True).head(2)
    assert peers.height == 2
    token = shot["assist_player_name"].item()
    peers = peers.with_columns(player_name=pl.lit(token), is_made_shot=pl.lit(False))
    target = dict(key, player_id=peers["person_id"][0])
    orphan = basketball(shot, target)
    assert orphan["assists"]["name_not_observed"] == 1
    unique = basketball(pl.concat([shot, peers.head(1)]), target)
    assert unique["player"]["unique_passer_mentions"] == 1
    conflict = basketball(pl.concat([shot, peers]), target)
    assert conflict["assists"]["name_ambiguous"] == 1
    assert conflict["player"]["unique_passer_mentions"] == 0
    own = basketball(shot.with_columns(player_name=pl.lit(token)), target)
    assert own["assists"]["name_matches_shooter"] == 1


def test_invalid_shot_values_and_missing_throw_text_have_distinct_counts(game, shot):
    evidence = basketball(shot.with_columns(shot_value=pl.lit(float("nan"))), _key(shot))
    assert evidence["made_shots_without_value"] == 1 and evidence["supported_field_goal_points"] == 0
    json.dumps(evidence, allow_nan=False)
    attempt = game.filter(pl.col("is_free_throw") & (pl.col("team_id") > 0)).head(1)
    damaged = basketball(attempt.drop("description"), _key(attempt))
    assert damaged["free_throws"] == {"unknown": 1, "missed": 0, "confirmed": 0}


def test_unusable_flags_never_masquerade_as_a_measured_zero(shot):
    key = _key(shot)
    changed = shot.with_columns(is_assisted=pl.lit(1), assist_player_name=pl.lit(" "))
    evidence = basketball(changed, key)
    assert evidence["assists"]["unknown_without_name"] == 1
    assert "unknown assist status" in evidence["flags"]
    keys = basketball(shot.select("game_id", "team_id"), key)
    assert keys["rows"] == keys["unknown_made_flags"] == 1
    assert "missing basketball fields" in keys["flags"]
