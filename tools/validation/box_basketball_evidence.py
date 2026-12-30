"""Counts behind a weekly NBA/WNBA v3 discrepancy, without exposing player text."""

from __future__ import annotations

import re
from collections import Counter, defaultdict

import polars as pl

from tools.validation.checks.boxscore_parity_sources import _v3_name

_ASSIST = re.compile(r"\([^()]+? \d+ AST\)", re.IGNORECASE)
_MISS = re.compile(r"\bMISS\b", re.IGNORECASE)
_FT_POINTS = re.compile(r"\bfree throw\b.*\([0-9]+ PTS?\)", re.IGNORECASE)
_NAMES = ("player_name", "player_name_i", "assist_player_name")
_SHOTS = {"is_made_shot": "Made Shot", "is_missed_shot": "Missed Shot", "is_free_throw": "Free Throw"}
_FIELDS = (
    *_NAMES,
    "person_id",
    "description",
    *_SHOTS,
    "shot_value",
    "is_assisted",
    "action_id",
    "action_type",
    "is_field_goal",
    "shot_result",
)


def _throw_outcome(row: dict) -> str:
    text = row.get("description")
    if not isinstance(text, str):
        return "unknown"
    miss, point = bool(_MISS.search(text)), bool(_FT_POINTS.search(text))
    if miss and point:
        return "conflict"
    if miss:
        return "missed"
    return "confirmed" if point else "unknown"


def _shot_text(row: dict, expected: str, issues: list[str]) -> None:
    """Check v3 descriptions against structured fields without inferring a scorer."""
    text = row.get("description")
    if expected == "Free Throw":
        if row.get("shot_value") != 0 or isinstance(row.get("shot_value"), bool):
            issues.append("free_throw_value")
        if row.get("shot_result") not in (None, ""):
            issues.append("free_throw_field_result")
        return
    if not isinstance(text, str) or not text.strip():
        issues.append("missing_shot_description")
        return
    if bool(_MISS.search(text)) != (expected == "Missed Shot"):
        issues.append("shot_text_outcome")
    if bool(re.search(r"\b3PT\b", text, re.IGNORECASE)) != (row.get("shot_value") == 3):
        issues.append("shot_text_value")


def _shot_credit(row: dict, marked: list[str], issues: list[str]) -> int:
    """Cross-check derived flags against the release's original shot fields."""
    if len(marked) != 1:
        issues.append("unclassified_shot" if not marked else "overlapping_shot_flags")
        return 0
    expected = marked[0]
    _shot_text(row, expected, issues)
    if row.get("action_type") != expected:
        issues.append("action_mismatch")
    throw = expected == "Free Throw"
    field = row.get("is_field_goal")
    if type(field) is not int or field != int(not throw):
        issues.append("field_goal_mismatch")
    if throw:
        outcome = _throw_outcome(row)
        if outcome in ("unknown", "conflict"):
            issues.append("free_throw_" + outcome)
        return int(outcome == "confirmed")
    if row.get("shot_result") != expected.removesuffix(" Shot"):
        issues.append("shot_result_mismatch")
    value = row.get("shot_value")
    if value not in (2, 3):
        issues.append("invalid_field_goal_value")
        return 0
    return int(value) if expected == "Made Shot" else 0


def _shot_context(rows: list[dict], actions: Counter, target: int | None) -> dict:
    """Count only corroborated attempts in point subtotals. Never export descriptions or aliases."""
    counts: Counter[str] = Counter()
    sample: list[dict[str, object]] = []
    attempts = supported = points = player_attempts = player_points = 0
    for row in rows:
        marked = [label for key, label in _SHOTS.items() if row.get(key) is True]
        action, field, result = row.get("action_type"), row.get("is_field_goal"), row.get("shot_result")
        if not marked and action not in _SHOTS.values() and field != 1 and result not in ("Made", "Missed"):
            continue
        attempts += 1
        issues = []
        event = row.get("action_id")
        if type(event) is not int or event <= 0:
            event = None
            issues.append("missing_action_id")
        elif actions[event] > 1:
            issues.append("duplicate_action_id")
        actor = row.get("person_id")
        if type(actor) is not int or actor <= 0 or actor == row["team_id"]:
            issues.append("unassigned_shooter")
        if any(type(row.get(flag)) is not bool for flag in _SHOTS):
            issues.append("unknown_shot_flags")
        credit = _shot_credit(row, marked, issues)
        if issues:
            counts.update(issues)
            if len(sample) < 5:
                sample.append({"action_id": event, "issues": issues})
            continue
        supported += 1
        points += credit
        if type(target) is int and actor == target:
            player_attempts += 1
            player_points += credit
    return {
        "issues": dict(counts),
        "sample": sample,
        "supported_attempts": supported,
        "unverified_attempts": attempts - supported,
        "point_subtotal": points if supported else None,
        "player_attempts": player_attempts if target is not None else None,
        "player_point_subtotal": player_points if player_attempts else None,
    }


def _roster_aliases(rows: list[dict], team_id: int) -> dict[str, set[int]]:
    # Only observed player columns. The grader can also recover prefixed names from text.
    aliases: dict[str, set[int]] = defaultdict(set)
    for row in rows:
        actor = row.get("person_id")
        if type(actor) is int and actor > 0 and actor != team_id:
            for key in ("player_name", "player_name_i"):
                if name := row.get(key):
                    aliases[name].add(actor)
    return aliases


def _assist_counts(made: list[dict], roster: dict[str, set[int]], target: int | None) -> tuple[dict[str, int], int]:
    assists = {
        "text_annotations": 0,
        "flagged": 0,
        "unknown_flags": 0,
        "unknown_without_name": 0,
        "text_without_positive_flag": 0,
        "positive_flag_without_name": 0,
        "name_with_negative_flag": 0,
        "name_not_observed": 0,
        "name_ambiguous": 0,
        "name_matches_shooter": 0,
    }
    target_mentions = 0
    for row in made:
        text = row.get("description")
        annotated = isinstance(text, str) and _ASSIST.search(text) is not None
        flag, name = row.get("is_assisted"), row.get("assist_player_name")
        assists["text_annotations"] += annotated
        assists["flagged"] += flag is True
        assists["unknown_flags"] += type(flag) is not bool
        assists["unknown_without_name"] += type(flag) is not bool and not name
        assists["text_without_positive_flag"] += annotated and flag is not True
        assists["positive_flag_without_name"] += flag is True and not name
        if not name:
            continue
        assists["name_with_negative_flag"] += flag is False
        candidates = roster.get(name)
        if not candidates:
            assists["name_not_observed"] += 1
        elif len(candidates) > 1:
            assists["name_ambiguous"] += 1
        elif row.get("person_id") in candidates:
            assists["name_matches_shooter"] += 1
        elif target in candidates:
            target_mentions += 1
    return assists, target_mentions


def basketball(plays: pl.DataFrame, example: dict) -> dict:
    """Inspect one team's shots, including teammates' makes for a player assist example.

    The AST annotation, flag and passer token can share a source. Their disagreement
    localizes a problem but cannot establish which player deserves the credit.
    """
    game, team = example["game_id"], example["team_id"]
    missing = sorted(set(_FIELDS) - set(plays.columns))
    if not {"game_id", "team_id"} <= set(plays.columns):
        return {"scope": "team_game", "flags": ["missing basketball keys"]}
    scope = plays.filter(pl.col("game_id") == game)
    side = scope.filter(pl.col("team_id") == team)
    if side.is_empty():
        return {"scope": "team_game", "rows": 0, "flags": ["no plays for this team"]}
    # Restrict Python work to the handful of columns on this side of this game.
    fields = [key for key in _FIELDS if key in side]
    rows = side.select(
        pl.col("team_id"),
        *(_v3_name(pl.col(key)).alias(key) if key in _NAMES else pl.col(key) for key in fields),
    ).to_dicts()
    roster = _roster_aliases(rows, team)
    made = [row for row in rows if row.get("is_made_shot") is True]
    throws = [row for row in rows if row.get("is_free_throw") is True]
    points = [row.get("shot_value") for row in made]
    known = [int(value) for value in points if value is not None and value in (2, 3)]
    flags = []
    if missing:
        flags.append("missing basketball fields")
    target = example.get("player_id")
    assists, target_mentions = _assist_counts(made, roster, target)
    if assists["unknown_without_name"]:
        flags.append("unknown assist status")
    if assists["text_without_positive_flag"] or assists["name_with_negative_flag"]:
        flags.append("assist signals disagree")
    if assists["positive_flag_without_name"]:
        flags.append("assisted shots without passer names")
    if assists["name_not_observed"] or assists["name_ambiguous"] or assists["name_matches_shooter"]:
        flags.append("unresolved passer aliases")
    unknown_outcomes = sum(type(row.get("is_made_shot")) is not bool for row in rows)
    if unknown_outcomes:
        flags.append("missing or invalid made-shot flags")
    if len(known) < len(made):
        flags.append("unknown made-shot value")
    actions = (
        Counter(event for event in scope["action_id"] if type(event) is int) if "action_id" in scope else Counter()
    )
    context = _shot_context(rows, actions, target)
    if context["issues"]:
        flags.append("shot evidence needs review")
    outcomes = Counter(_throw_outcome(row) for row in throws)
    confirmed, missed = outcomes["confirmed"], outcomes["missed"]
    unknown = len(throws) - confirmed - missed
    if unknown:
        flags.append("unconfirmed free throws")
    result: dict = {
        "scope": "team_game",
        "rows": len(rows),
        "missing_fields": missing,
        "unknown_made_flags": unknown_outcomes,
        "made_shots": len(made),
        "shot_context": context,
        "made_shots_without_value": len(made) - len(known),
        "supported_field_goal_points": sum(known),
        "free_throws": {"confirmed": confirmed, "missed": missed, "unknown": unknown},
        "assists": assists,
        "flags": flags,
    }
    if target is not None:
        appearances = sum(row.get("person_id") == target for row in rows)
        if not appearances:
            flags.append("player absent from direct events")
        result["player"] = {"direct_events": appearances, "unique_passer_mentions": target_mentions}
    return result
