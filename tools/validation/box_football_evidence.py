"""Trace one weekly ESPN NFL player difference back to recorded play credits."""

from __future__ import annotations

from collections import Counter

import polars as pl

from tools.validation.checks import boxscore_parity_sources as src


def _key(value: object) -> str | int | None:
    if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 19:
        return value if 0 < int(value) < 2**63 else None
    return value if type(value) is int and 0 < value < 2**63 else None


def _identity(frame: pl.DataFrame, column: str) -> pl.Expr:
    """Preserve string identities, including leading zeros, as the box reducer does."""
    if frame.schema.get(column) == pl.String:
        return pl.col(column)
    return src._nfl_whole(frame, column)


_Credit = tuple[str | int | None, int | None]


def _summary(rows: list[_Credit]) -> dict:
    """Preserve unknown contributions and show a bounded, deterministic sample."""
    known = [amount for _, amount in rows if amount is not None]
    missing = len(rows) - len(known)
    sample = sorted(rows, key=lambda row: (row[0] is None, row[0] or 0, row[1] is None, row[1] or 0))[:5]
    return {
        "rows": len(rows),
        "unknown_amounts": missing,
        "known_subtotal": sum(known) if known else None,
        "total": sum(known) if rows and not missing else None,
        "sample": [{"play_id": play, "amount": amount} for play, amount in sample],
    }


def football(plays: pl.DataFrame, example: dict) -> dict:
    """Inspect the requested NFL stat. Other players' credits never enter the player's totals.

    The grader includes credits with an unknown penalty flag. Keep that convention
    visible and separate from explicit no-plays. Side rows without a known player
    provide context only. A missing credit is not evidence of a recorded zero.
    """
    game, team, player = (_key(example.get(k)) for k in ("game_id", "team_id", "player_id"))
    stat = example.get("stat")
    if game is None or team is None or player is None or stat not in src.ESPN_NFL:
        raise ValueError("invalid NFL comparison key or statistic")
    flag, yards, actor = src._NFL_CREDITS[stat]
    flags = []
    if not plays.height or "game_id" not in plays:
        return {"flags": ["No NFL play evidence for this game"]}
    scope = plays.filter(_identity(plays, "game_id").cast(pl.String) == str(game))
    if not scope.height:
        return {"flags": ["No NFL play evidence for this game"]}
    if scope.schema.get(flag) != pl.Boolean:
        return {"flags": ["Missing or invalid NFL credit flag"]}
    penalty = "penalty_no_play"
    no_play = pl.col(penalty) if scope.schema.get(penalty) == pl.Boolean else pl.lit(None, dtype=pl.Boolean)
    lines = scope.select(
        play=_identity(scope, "id"),
        side=_identity(scope, "start.pos_team.id"),
        who=_identity(scope, actor),
        applies=pl.col(flag),
        excluded=no_play,
        amount=src._nfl_whole(scope, yards) if yards else pl.lit(1),
    )
    occurrences = Counter(lines["play"])
    counted: list[_Credit] = []
    nullified: list[_Credit] = []
    unassigned: list[_Credit] = []
    unknown_penalty = unknown_flag = unidentified = repeated = other_side = 0
    for play, side, who, applies, excluded, amount in lines.iter_rows():
        if side != team:
            other_side += int(who == player and applies is True)
            continue
        if who == player and applies is None:
            unknown_flag += 1
        if applies is not True:
            continue
        if _key(who) is None and excluded is not True:
            unassigned.append((_key(play), amount))
        elif who == player:
            bucket = nullified if excluded else counted
            bucket.append((_key(play), amount))
            unknown_penalty += int(excluded is None)
            if _key(play) is None:
                unidentified += 1
            elif occurrences[play] > 1:
                repeated += 1
    for condition, label in (
        (not counted, "No recorded player credit for this stat"),
        (any(v is None for _, v in counted), "Unknown yardage on credited plays"),
        (nullified, "Player credits on nullified plays"),
        (unassigned, "Team credits without a usable player ID"),
        (unknown_penalty, "Unknown no-play status"),
        (unknown_flag, "Unknown player credit flag"),
        (other_side, "Player appears with another or unknown possession team"),
        (unidentified, "Player credit without a usable play ID"),
        (repeated, "Player credit shares a play ID with another row"),
    ):
        if condition:
            flags.append(label)
    return {
        "scope": "game_team_player_stat",
        "unit": "yards" if yards else "events",
        "counted": _summary(counted),
        "nullified": _summary(nullified),
        "unassigned_team": _summary(unassigned),
        "unknown_penalty_rows": unknown_penalty,
        "unknown_flag_rows": unknown_flag,
        "other_side_rows": other_side,
        "missing_play_id_rows": unidentified,
        "repeated_play_id_rows": repeated,
        "flags": flags,
    }
