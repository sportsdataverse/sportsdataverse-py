"""Projected ESPN summary captures, December 27 2026. Original plays, game,
header and player boxes, including two starters without athlete IDs.
"""

import copy
import gzip
import json
from pathlib import Path

import pytest

from tools.validation.basketball_endings import _event_issues, _period_issues, _rotation_issues, review


def _game(game: int) -> dict:
    root = Path(__file__).parent / "fixtures" / "bball_box_parity"
    return json.loads(gzip.decompress((root / f"ending_{game}.json.gz").read_bytes()))


@pytest.mark.parametrize(("game", "score"), [(400833423, [90, 52]), (400916384, [85, 92]), (400926737, [80, 76])])
def test_terminal_marker_can_disagree_even_when_final_is_rebuilt(game, score):
    raw = _game(game)
    original = copy.deepcopy(raw)
    result = review(raw, game)
    assert result["raw"] != score
    assert result["parsed"] == result["player_totals"] == result["header"] == score
    assert result["corroborated_stale_marker"]
    assert result["findings"] == ([] if game == 400833423 else ["player_identity"])
    assert raw == original


def test_truncated_feed_with_complete_player_totals_stays_unresolved():
    result = review(_game(303160062), 303160062)
    assert not result["corroborated_stale_marker"]
    assert result["player_totals"] == result["header"]
    assert {"unfinished_clock", "scoring_sequence"} <= set(result["findings"])


def test_missing_box_and_false_final_do_not_pass():
    raw = _game(400833423)
    raw["boxscore"]["players"].pop()
    result = review(raw, 400833423)
    assert not result["corroborated_stale_marker"]
    assert "player_totals" in result["findings"]
    raw["header"]["competitions"][0]["status"]["type"]["completed"] = False
    with pytest.raises(ValueError, match="requested final"):
        review(raw, 400833423)


def test_wrong_game_and_duplicate_play_are_not_evidence():
    raw = _game(400833423)
    with pytest.raises(ValueError, match="requested final"):
        review(raw, 400916384)
    raw["plays"][-1]["id"] = raw["plays"][-2]["id"]
    result = review(raw, 400833423)
    assert "play_identity" in result["findings"]
    assert not result["corroborated_stale_marker"]


def test_repeated_known_player_blocks_corroboration():
    raw = _game(400833423)
    rows = raw["boxscore"]["players"][0]["statistics"][0]["athletes"]
    first, second, *_ = [r for r in rows if r["didNotPlay"] is False]
    second["athlete"]["id"] = first["athlete"]["id"]
    result = review(raw, 400833423)
    assert result["player_totals"] == result["header"]
    assert "duplicate_player" in result["findings"]
    assert not result["corroborated_stale_marker"]


@pytest.mark.parametrize("corruption", ["winner", "id"])
def test_header_identity_survives_neither_a_second_winner_nor_a_substituted_team(corruption):
    raw = _game(400833423)
    home, away = raw["header"]["competitions"][0]["competitors"]
    if corruption == "winner":
        away["winner"] = home["winner"]
    else:
        away["team"]["id"] = home["team"]["id"]
    result = review(raw, 400833423)
    assert "team_identity" in result["findings"]
    assert not result["corroborated_stale_marker"]


@pytest.mark.parametrize(
    ("corruption", "finding"),
    [
        ("points", "shooting_line"),
        ("attempt", "shot_totals"),
        ("bounds", "shooting_line"),
        ("partial", "shooting_line"),
    ],
)
def test_matching_point_totals_cannot_clear_bad_shooting(corruption, finding):
    raw = _game(400833423)
    box = raw["boxscore"]["players"][0]["statistics"][0]
    first, second = [row["stats"] for row in box["athletes"] if row["didNotPlay"] is False][:2]
    if corruption == "points":
        first[1], second[1] = str(int(first[1]) - 1), str(int(second[1]) + 1)
    elif corruption == "attempt":
        first[2] = "3-7"
    elif corruption == "bounds":
        first[3] = "1-6"  # Two made twos, no remaining attempts.
    else:
        first[3] = ""
    result = review(raw, 400833423)
    assert result["player_totals"] == result["header"]
    assert finding in result["findings"]
    assert not result["corroborated_stale_marker"]


def test_extra_time_requires_a_tie_at_each_boundary_even_if_final_points_agree():
    raw = _game(400926737)
    team = raw["header"]["competitions"][0]["competitors"][0]
    third, fourth = team["linescores"][2:]
    third["displayValue"], fourth["displayValue"] = fourth["displayValue"], third["displayValue"]
    result = review(raw, 400926737)
    assert result["player_totals"] == result["header"] == [80, 76]
    assert {"period_scoring", "overtime_boundary"} <= set(result["findings"])
    assert not result["corroborated_stale_marker"]


def test_wbb_period_evidence_includes_all_four_quarters():
    root = Path(__file__).parents[1] / "basketball" / "fixtures" / "ncaa_parity"
    raw = json.loads(gzip.decompress((root / "espn_wbb_401906979.json.gz").read_bytes()))
    home, away = raw["header"]["competitions"][0]["competitors"]
    plays = raw["plays"]
    assert _event_issues(plays, 401906979) == []
    assert _period_issues(plays, (home, away), 4) == []
    assert _rotation_issues(raw["boxscore"]["players"], (home, away), 4) == []
    home["linescores"].pop()
    assert "period_totals" in _period_issues(plays, (home, away), 4)


@pytest.mark.parametrize(
    ("field", "defect", "finding"),
    [
        ("clock", "19:55", "period_clock"),
        ("clock", "0:60", "period_clock"),
        ("period", 3, "period_order"),
        ("period", True, "period_order"),
    ],
)
def test_invalid_clock_or_period_cannot_be_hidden_by_a_clean_ending(field, defect, finding):
    raw = _game(400833423)
    home, away = raw["header"]["competitions"][0]["competitors"]
    raw["plays"][1][field]["displayValue" if field == "clock" else "number"] = defect
    assert finding in _period_issues(raw["plays"], (home, away), 2)


@pytest.mark.parametrize("field", ["scoreValue", "team"])
def test_scoring_credits_are_checked_by_period_and_side(field):
    raw = _game(400833423)
    home, away = raw["header"]["competitions"][0]["competitors"]
    play = raw["plays"][0]
    play[field] = True if field == "scoreValue" else away["team"]
    issues = _period_issues(raw["plays"], (home, away), 2)
    assert "period_scoring" in issues
    if field == "scoreValue":
        assert "scoring_credit" in issues


def test_unknown_clock_is_not_a_zero_clock():
    raw = _game(400833423)
    home, away = raw["header"]["competitions"][0]["competitors"]
    del raw["plays"][-1]["clock"]
    assert "period_clock" in _period_issues(raw["plays"], (home, away), 2)


@pytest.mark.parametrize(
    "defect", ["foreign_play_id", "invalid_sequence", "sequence_mismatch", "duplicate_sequence", "end_marker"]
)
def test_event_provenance_can_disprove_a_stale_marker_even_if_scores_match(defect):
    raw = _game(400833423)
    first, second = raw["plays"][:2]
    if defect == "foreign_play_id":
        first["id"] = first["id"].replace("400833423", "400916384", 1)
    elif defect == "invalid_sequence":
        first["sequenceNumber"] = None
    elif defect == "sequence_mismatch":
        first["sequenceNumber"] += "12345"
    elif defect == "duplicate_sequence":
        first["sequenceNumber"] = "0" + second["sequenceNumber"]
    else:
        first["type"] = raw["plays"][-1]["type"].copy()
    assert defect in _event_issues(raw["plays"], 400833423)


def test_buzzer_order_is_not_an_ascending_sequence_requirement():
    raw = _game(400833423)
    assert int(raw["plays"][-1]["sequenceNumber"]) < int(raw["plays"][-2]["sequenceNumber"])
    assert not _event_issues(raw["plays"], 400833423)
    raw["plays"][0]["id"] = raw["plays"][0]["id"].replace("400833423", "400916384", 1)
    result = review(raw, 400833423)
    assert "foreign_play_id" in result["findings"]
    assert not result["corroborated_stale_marker"]


@pytest.mark.parametrize(
    ("defect", "finding"),
    [
        ("missing", "starter_unknown"),
        ("extra", "starter_count"),
        ("inactive", "starter_inactive"),
        ("unknown", "rotation_incomplete"),
        ("duration", "player_duration"),
        ("short", "rotation_minutes"),
    ],
)
def test_rotation_must_support_terminal_marker_even_when_points_match(defect, finding):
    raw = _game(400926737)
    players = raw["boxscore"]["players"][0]["statistics"][0]["athletes"]
    # Double overtime. The original active rows account for 250 player minutes.
    if defect == "missing":
        del players[5]["starter"]
    elif defect == "inactive":
        players[-1]["starter"] = True
    elif defect == "extra":
        players[5]["starter"] = True
    elif defect == "duration":
        players[0]["stats"][0] = "51"
        players[1]["stats"][0] = "29"
    else:
        players[0]["stats"][0] = None if defect == "unknown" else "20"
    result = review(raw, 400926737)
    assert result["header"] == result["player_totals"]
    assert finding in result["findings"]
    assert not result["corroborated_stale_marker"]


def test_player_minute_rounding_bound_respects_only_active_rows():
    raw = _game(400833423)
    sides = tuple(raw["header"]["competitions"][0]["competitors"])
    boxes = raw["boxscore"]["players"]
    row = boxes[0]["statistics"][0]["athletes"][0]
    row["stats"][0] = "37"  # +5 minutes across 11 active players
    assert _rotation_issues(boxes, sides, 2) == []
    row["stats"][0] = "38"
    assert _rotation_issues(boxes, sides, 2) == ["rotation_minutes"]
