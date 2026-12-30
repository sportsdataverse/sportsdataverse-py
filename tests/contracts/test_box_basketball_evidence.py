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


def test_action_identity_checks_opponents_but_not_other_games(game, shot):
    key = _key(shot)
    other = game.filter(
        (pl.col("game_id") == key["game_id"]) & (pl.col("team_id") > 0) & (pl.col("team_id") != key["team_id"])
    ).head(1)
    conflict = other.with_columns(action_id=shot["action_id"])
    context = basketball(shot.vstack(conflict), key)["shot_context"]
    assert context["issues"] == {"duplicate_action_id": 1}
    assert context["unverified_attempts"] == 1 and context["point_subtotal"] is None
    separate = conflict.with_columns(game_id=pl.col("game_id") + "0")
    assert basketball(shot.vstack(separate), key)["shot_context"]["issues"] == {}
    missing = basketball(shot.drop("action_id"), key)["shot_context"]
    assert missing["issues"] == {"missing_action_id": 1}
    assert len(basketball(pl.concat([shot] * 7), key)["shot_context"]["sample"]) == 5


@pytest.mark.parametrize(
    ("field", "value", "issue"),
    [
        ("is_missed_shot", True, "overlapping_shot_flags"),
        ("is_free_throw", True, "overlapping_shot_flags"),
        ("is_made_shot", False, "unclassified_shot"),
        ("is_missed_shot", 0, "unknown_shot_flags"),
        ("shot_result", "Missed", "shot_result_mismatch"),
        ("action_type", "Missed Shot", "action_mismatch"),
        ("is_field_goal", True, "field_goal_mismatch"),
        ("shot_value", 2.5, "invalid_field_goal_value"),
        ("person_id", None, "unassigned_shooter"),
    ],
)
def test_damaged_attempts_stay_visible_without_receiving_points(shot, field, value, issue):
    key = dict(_key(shot), player_id=shot["person_id"].item())
    changed = shot.with_columns(pl.lit(value).alias(field))
    evidence = basketball(changed, key)
    context = evidence["shot_context"]
    assert context["issues"][issue] == 1 and context["supported_attempts"] == 0
    assert context["point_subtotal"] is None and context["player_point_subtotal"] is None
    assert context["sample"][0]["action_id"] == shot["action_id"].item()
    assert shot["description"].item() not in json.dumps(evidence, allow_nan=False)


def test_contradictory_free_throw_text_is_not_a_measured_miss(game):
    attempt = game.filter(
        pl.col("is_free_throw") & (pl.col("team_id") > 0) & pl.col("description").str.contains("PTS")
    ).head(1)
    key = _key(attempt)
    assert basketball(attempt, key)["shot_context"]["point_subtotal"] == 1
    damaged = attempt.with_columns(description=pl.concat_str(pl.lit("MISS "), "description"))
    evidence = basketball(damaged, key)
    assert evidence["free_throws"] == {"confirmed": 0, "missed": 0, "unknown": 1}
    assert evidence["shot_context"]["issues"] == {"free_throw_conflict": 1}


def test_player_point_subtotals_distinguish_observed_zero_from_absence(game, shot):
    key = dict(_key(shot), player_id=shot["person_id"].item())
    made = basketball(shot, key)["shot_context"]
    assert made["player_point_subtotal"] == made["point_subtotal"] == shot["shot_value"].item()
    missed = game.filter(pl.col("is_missed_shot") & (pl.col("team_id") > 0) & (pl.col("person_id") > 0)).head(1)
    actor = missed["person_id"].item()
    recorded = basketball(missed, dict(_key(missed), player_id=actor))["shot_context"]
    assert recorded["player_attempts"] == 1 and recorded["player_point_subtotal"] == 0
    absent = basketball(missed, dict(_key(missed), player_id=-1))["shot_context"]
    assert absent["player_attempts"] == 0 and absent["player_point_subtotal"] is None


def test_shot_text_and_structured_value_must_agree(game, shot):
    key = _key(shot)
    for damaged, issue in [
        (shot.drop("description"), "missing_shot_description"),
        (shot.with_columns(description=pl.concat_str(pl.lit("MISS "), "description")), "shot_text_outcome"),
        (shot.with_columns(shot_value=5 - pl.col("shot_value")), "shot_text_value"),
    ]:
        context = basketball(damaged, key)["shot_context"]
        assert context["issues"] == {issue: 1}
        assert context["point_subtotal"] is None
    throws = game.filter(pl.col("is_free_throw") & pl.col("description").str.contains("PTS")).head(1)
    for field, value, issue in [
        ("shot_value", 2, "free_throw_value"),
        ("shot_result", "Made", "free_throw_field_result"),
    ]:
        damaged = throws.with_columns(pl.lit(value).alias(field))
        context = basketball(damaged, _key(throws))["shot_context"]
        assert context["issues"] == {issue: 1} and context["point_subtotal"] is None
