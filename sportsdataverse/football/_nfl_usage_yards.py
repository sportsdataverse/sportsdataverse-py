"""Reconcile specific NFL usage-yard events against the game's official player lines.

Only yardage on an existing rush or reception changes. A lateral recipient with
no reception has no such row to credit; leave the whole transfer unresolved in
that case. No counts, EPA, participant identities or underlying plays change.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

import polars as pl

_Key = tuple[str, str, str]
_Row = dict[str, Any]
_Names = dict[tuple[str, str], set[str]]
_Event = list[tuple[_Key, int, float]]


def _field(record: object, key: str) -> object:
    return record.get(key) if isinstance(record, Mapping) else None


def is_final(summary: object) -> bool:
    """Only an explicit ESPN completion flag makes full-game lines authoritative."""
    competitions = _field(_field(summary, "header"), "competitions")
    if not isinstance(competitions, Sequence) or len(competitions) != 1:
        return False
    status = _field(competitions[0], "status")
    return _field(_field(status, "type"), "completed") is True


def is_full_game(plays: pl.DataFrame, reference: object) -> bool:
    """Only the complete processing frame may use full-game official lines."""
    if plays is reference:
        return True
    if not isinstance(reference, pl.DataFrame) or plays.height != reference.height:
        return False
    if "id" not in plays.columns or "id" not in reference.columns:
        return False
    return plays["id"].sort().equals(reference["id"].sort())


def _name(value: str) -> str:
    parts = value.casefold().replace(".", " ").split()
    return parts[0][0] + " " + " ".join(parts[1:]) if len(parts) > 1 else ""


def _integer(value: object) -> int | None:
    # Nullable ESPN spot columns can arrive as Float64 via pandas.
    if type(value) is int or (isinstance(value, float) and value.is_integer()):
        return int(value)
    return None


def _rush_gain(row: dict[str, Any]) -> int | None:
    # On an aborted snap the recovery spot can be a team loss, not a
    # quarterback rushing loss. Zero is a candidate only, checked below.
    if row.get("aborted_play") == 1 and row.get("fumble_vec") and not row.get("penalty_flag"):
        return 0
    # Multiple fouls: the global declined flag may describe a second
    # foul. Undo the single enforced foul from the actual final spot.
    if not (
        row.get("penalty_flag")
        and row.get("penalty_side") == "off"
        and row.get("penalty_declined")
        and row.get("penalty_all_declined") is False
        and row.get("penalty_offset") is False
        and row.get("fumble_vec") is False
        and row.get("penalty_count") == 2
        and row.get("penalty_declined_count") == 1
        and row.get("end.pos_team.id") == row["pos_team"]
    ):
        return None
    start, end, penalty = (
        _integer(row.get(k)) for k in ("start.yardsToEndzone", "end.yardsToEndzone", "penalty_yards_net")
    )
    if start is not None and end is not None and penalty is not None and penalty < 0:
        gain = start - end - penalty
        if 0 <= gain < row["yards"]:
            return gain
    return None


def _official_lines(official: list[_Row]) -> tuple[dict[_Key, list[_Row]], _Names]:
    lines: dict[_Key, list[dict[str, Any]]] = defaultdict(list)
    names: dict[tuple[str, str], set[str]] = defaultdict(set)
    for line in official:
        team = str(line.get("team_id"))
        pid = str(line.get("athlete_id"))
        if not team.isdecimal() or not pid.isdecimal():
            continue
        lines[team, pid, str(line.get("category"))].append(line)
        if label := _name(str(line.get("athlete") or "")):
            names[team, label].add(pid)

    return lines, names


def _events(
    rows: list[_Row], names: _Names
) -> tuple[dict[_Key, list[int]], dict[_Key, int], list[_Event], Counter[_Key]]:
    indices: dict[_Key, list[int]] = defaultdict(list)
    targets: dict[_Key, int] = defaultdict(int)
    pending: list[_Event] = []
    affected: Counter[_Key] = Counter()
    for i, row in enumerate(rows):
        team, pid = str(row["pos_team"]), str(row["player_id"])
        if row["role"] == "rush":
            key = (team, pid, "rushing")
            indices[key].append(i)
            gain = _rush_gain(row)
            if gain is not None and gain != row["yards"]:
                affected[key] += 1
                pending.append([(key, i, gain - row["yards"])])
            continue
        key = (team, pid, "receiving")
        targets[key] += 1
        if not row["u_completion"]:
            continue
        indices[key].append(i)
        lateral = row.get("yds_lateral")
        if isinstance(lateral, (int, float)) and lateral:
            # An unidentified recipient still makes this catcher's other
            # lateral transfers ambiguous.
            affected[key] += 1
            matches = names[team, _name(str(row.get("lateral_player_name") or ""))]
            if len(matches) == 1 and pid not in matches:
                other = (team, next(iter(matches)), "receiving")
                affected[other] += 1
                pending.append([(key, i, -lateral), (other, -1, lateral)])

    return indices, targets, pending, affected


def reconcile_usage_yards(long: pl.DataFrame, official: list[dict[str, Any]]) -> pl.DataFrame:
    """Use a play-derived correction only when the count and resulting yards agree exactly."""
    if not official or long.is_empty() or long["yards"].null_count():
        return long
    # Most games have none of these specific attribution cases.
    if not any(
        long[k].cast(pl.Float64, strict=False).fill_null(0).ne(0).any()
        for k in ("aborted_play", "penalty_declined", "yds_lateral")
        if k in long.columns
    ):
        return long
    keys = {
        "pos_team",
        "player_id",
        "role",
        "yards",
        "u_completion",
        "aborted_play",
        "fumble_vec",
        "penalty_flag",
        "penalty_side",
        "penalty_declined",
        "penalty_all_declined",
        "penalty_offset",
        "penalty_count",
        "penalty_declined_count",
        "end.pos_team.id",
        "start.yardsToEndzone",
        "end.yardsToEndzone",
        "penalty_yards_net",
        "lateral_player_name",
        "yds_lateral",
    }
    rows = long.select(sorted(keys.intersection(long.columns))).to_dicts()
    lines, names = _official_lines(official)
    indices, targets, pending, affected = _events(rows, names)
    if not pending:
        return long

    def matches_box(key: _Key, delta: float) -> bool:
        if not indices[key] or len(lines[key]) != 1 or affected[key] != 1:
            return False
        line = lines[key][0]
        if key[2] == "receiving" and line.get("receivingTargets") != targets[key]:
            return False
        count, yards = ("rushingAttempts", "rushingYards") if key[2] == "rushing" else ("receptions", "receivingYards")
        return (
            line.get(count) == len(indices[key])
            and line.get(yards) == sum(rows[i]["yards"] for i in indices[key]) + delta
        )

    # Carry net adjustments separately so no recipient gains a fictitious
    # target and no unrelated catch changes its underlying yardage.
    adjustments = [0.0] * long.height
    for event in pending:
        if all(matches_box(key, delta) for key, _, delta in event):
            for key, i, delta in event:
                adjustments[indices[key][0] if i == -1 else i] += delta
    return long.with_columns(pl.Series("_usage_yard_delta", adjustments))
