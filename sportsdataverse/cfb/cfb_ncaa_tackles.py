"""Optional NCAA tackle credit on otherwise unattributed ESPN scrimmage plays."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

import polars as pl

from sportsdataverse.cfb.cfb_player_slots import _run_loss

_NCAA = {
    "espn_game_id",
    "contest_id",
    "play_type",
    "rusher",
    "receiver",
    "yard_line_number",
    "yards_gained",
    "clock",
    "down",
    "distance",
    "tackler_1",
    "tackler_2",
    "no_play",
    "penalty_flag",
    "pass_complete",
    "is_fumble",
    "is_turnover",
    "is_touchdown",
}
_ESPN = {
    "game_id",
    "rush",
    "completion",
    "start.down",
    "start.distance",
    "statYardage",
    "start.yardsToEndzone",
    "rusher_player_name",
    "receiver_player_name",
    "clock.displayValue",
    "def_pos_team",
    "penalty_flag",
    "penalty_no_play",
    "td_play",
    "sack",
    "fumble_vec",
}
_Row = dict[str, Any]


def _matching_clock(ncaa: str | None, espn: str | None) -> bool:
    """The NCAA feed sometimes pads minutes and sometimes omits the clock."""
    if not ncaa:
        return True
    pattern = r"([0-9]{1,2}):([0-5][0-9])"
    left, right = re.fullmatch(pattern, ncaa), re.fullmatch(pattern, espn or "")
    return left is not None and right is not None and int(left[1]) == int(right[1]) and left[2] == right[2]


def _display(name: str | None) -> str | None:
    """Require both parts of a name. Never expand initials or infer team tackles."""
    if not name:
        return None
    parts = [s.strip() for s in name.split(",")]
    if len(parts) == 2:
        parts.reverse()
    elif len(parts) == 1:
        parts = name.split()
    if len(parts) != 2 or any(
        not re.fullmatch(r"[^\W\d_][^\W\d_'\-]*(['\-][^\W\d_]+)*", p) or len(p) < 2 for p in parts
    ):
        return None
    return " ".join(p.title() if p.isupper() else p for p in parts)


def _key(row: _Row, espn: bool) -> tuple | None:
    if espn:
        kind = "rush" if row["rush"] else "pass" if row["completion"] else None
        down, distance = row["start.down"], row["start.distance"]
        spot, gain = row["start.yardsToEndzone"], row["statYardage"]
    else:
        kind = row["play_type"]
        if kind == "pass" and not row["pass_complete"]:
            return None
        down, distance = row["down"], row["distance"]
        spot, gain = row["yard_line_number"], row["yards_gained"]
    if kind not in {"rush", "pass"} or down not in (1, 2, 3, 4) or None in (distance, spot, gain):
        return None
    if not 0 < spot < 100 or distance <= 0:
        return None
    carrier = "rusher" if kind == "rush" else "receiver"
    name = _display(row[carrier + ("_player_name" if espn else "")])
    return (kind, name.casefold(), down, distance, min(spot, 100 - spot), gain) if name else None


def _unique(rows: list[_Row], espn: bool) -> dict[tuple, int]:
    indexes: dict[tuple, list[int]] = defaultdict(list)
    for i, row in enumerate(rows):
        if (key := _key(row, espn)) is not None:
            indexes[key].append(i)
    return {key: ids[0] for key, ids in indexes.items() if len(ids) == 1}


def _tackle_credit(
    e: _Row, n: _Row, credit: list[str], roster: dict[tuple[str, str], set[int]], normalize: Callable[[Any], str]
) -> dict[str, Any]:
    """Return slot values only if the complete NCAA credit can be assigned to unique defenders."""
    if any(e[c] for c in (*credit, "sack", "penalty_flag", "penalty_no_play", "td_play", "fumble_vec")):
        return {}
    if any(n[c] for c in ("no_play", "penalty_flag", "is_fumble", "is_turnover", "is_touchdown")):
        return {}
    if not _matching_clock(n["clock"], e["clock.displayValue"]):
        return {}
    names = [_display(n["tackler_1"])]
    if n["tackler_2"]:
        names.append(_display(n["tackler_2"]))
    if not all(names):
        return {}
    ids = [roster[(str(e["def_pos_team"]), normalize(name))] for name in names]
    if any(len(s) != 1 for s in ids) or len(set.union(*ids)) != len(names):
        return {}
    return _tackle_slots(names, ids, e["_loss"])


def _tackle_slots(names: list[str | None], ids: list[set[int]], loss: bool) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for j, (name, athletes) in enumerate(zip(names, ids, strict=True), 1):
        slots = ["solo_tackle_1" if len(names) == 1 else f"assist_tackle_{j}"]
        if loss:
            slots.append(f"tackle_for_loss_{j}")
        for slot in slots:
            for field, value in (("name", name), ("id", next(iter(athletes)))):
                col = f"{slot}_player_{field}"
                result[col] = value
    return result


def _supplement_tackles(
    plays: pl.DataFrame,
    ncaa: pl.DataFrame,
    records: Iterable[tuple[str, int, str]],
    normalize: Callable[[Any], str],
) -> pl.DataFrame:
    """Match complete game frames one-to-one and require unique defensive roster IDs.

    NCAA lacks a reliable period and sometimes a clock. Repeated situations on
    either feed are excluded before checking credit, even if one has a clock.
    A two-man tackle requires two distinct, unambiguous defenders.
    """
    if ncaa.is_empty() or plays.is_empty():
        return plays
    if missing := (_NCAA - set(ncaa.columns)) | (_ESPN - set(plays.columns)):
        raise ValueError(f"Missing tackle match fields: {sorted(missing)}")
    game = plays["game_id"][0]
    if (
        not game
        or plays["game_id"].n_unique() != 1
        or ncaa["espn_game_id"].n_unique() != 1
        or str(ncaa["espn_game_id"][0]) != str(game)
        or ncaa["contest_id"].n_unique() != 1
        or not ncaa["contest_id"][0]
    ):
        raise ValueError("Tackle supplementation requires one NCAA contest mapped to the same ESPN game")
    roster: dict[tuple[str, str], set[int]] = defaultdict(set)
    for roster_name, athlete, team in records:
        roster[(team, roster_name)].add(athlete)
    credit = [c for c in plays.columns if "tackle" in c and c.endswith(("_player_id", "_player_name"))]
    es = plays.select(*sorted(_ESPN), *credit, _run_loss(plays).alias("_loss")).to_dicts()
    ns = ncaa.select(sorted(_NCAA)).to_dicts()
    lookup = _unique(ns, False)
    edits: dict[str, list[Any]] = {}
    for key, i in _unique(es, True).items():
        if key not in lookup:
            continue
        e, n = es[i], ns[lookup[key]]
        for col, value in _tackle_credit(e, n, credit, roster, normalize).items():
            if col not in edits:
                edits[col] = plays[col].to_list()
            edits[col][i] = value
    return plays.with_columns([pl.Series(k, v, dtype=plays.schema[k]) for k, v in edits.items()])
