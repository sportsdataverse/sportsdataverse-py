"""Counts behind a weekly NBA/WNBA v3 discrepancy, without exposing player text."""

from __future__ import annotations

import re
from collections import defaultdict

import polars as pl

from tools.validation.checks.boxscore_parity_sources import _v3_name

_ASSIST = re.compile(r"\([^()]+? \d+ AST\)", re.IGNORECASE)
_MISS = re.compile(r"\bMISS\b", re.IGNORECASE)
_FT_POINTS = re.compile(r"\bfree throw\b.*\([0-9]+ PTS?\)", re.IGNORECASE)
_NAMES = ("player_name", "player_name_i", "assist_player_name")
_FIELDS = (*_NAMES, "person_id", "description", "is_made_shot", "is_free_throw", "shot_value", "is_assisted")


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
    side = plays.filter((pl.col("game_id") == game) & (pl.col("team_id") == team))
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
    confirmed = missed = 0
    for row in throws:
        text = row.get("description")
        if isinstance(text, str):
            if _MISS.search(text):
                missed += 1
            elif _FT_POINTS.search(text):
                confirmed += 1
    unknown = len(throws) - confirmed - missed
    if unknown:
        flags.append("unconfirmed free throws")
    result: dict = {
        "scope": "team_game",
        "rows": len(rows),
        "missing_fields": missing,
        "unknown_made_flags": unknown_outcomes,
        "made_shots": len(made),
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
