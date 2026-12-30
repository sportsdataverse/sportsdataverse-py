"""Weekly-only recovery of a narrow v3 given-name assist, using identity evidence alone."""

from __future__ import annotations

import re
from typing import Any

import polars as pl

from tools.validation.checks.boxscore_parity_sources import _v3_name

_SIDE = ["game_id", "team_id"]
_KEY = [*_SIDE, "player_id"]
_PERSON = {"game_id": pl.String, "team_id": pl.Int64, "person_id": pl.Int64}
_ROSTER = {**_PERSON, "first_name": pl.String, "family_name": pl.String, "name_i": pl.String, "minutes": pl.String}
_EVENTS = {
    **_PERSON,
    "action_id": pl.Int64,
    "description": pl.String,
    "player_name": pl.String,
    "player_name_i": pl.String,
    "assist_player_name": pl.String,
    "is_assisted": pl.Boolean,
    "is_made_shot": pl.Boolean,
    "is_missed_shot": pl.Boolean,
    "is_free_throw": pl.Boolean,
    "is_field_goal": pl.Int64,
}
_BOX = {"game_id": pl.String, "team_id": pl.Int64, "player_id": pl.Int64, "ast": pl.Int64}
_Row = dict[str, Any]


def _played(player: _Row) -> bool:
    minutes = player["minutes"] or ""
    return bool(re.fullmatch(r"\d+:[0-5]\d", minutes) and minutes.strip("0:"))


def _candidate(player: _Row, roster: list[_Row]) -> bool:
    token, family = player["first_name"], player["family_name"]
    # A single word cannot already have matched the reducer's dotted prefix aliases.
    if not token or len(token) < 2 or not token.isalpha() or family != player["name_i"] or token == family:
        return False
    if not _played(player):
        return False
    for peer in roster:
        if peer is player:
            continue
        names = (peer["first_name"], peer["family_name"], peer["name_i"])
        if token in names or family in names:
            return False
    return True


def _credits(player: _Row, events: list[_Row], active: dict[int, tuple[str, str]]) -> int:
    token, family, actor = player["first_name"], player["family_name"], player["person_id"]
    direct: set[str] = set()
    ordinals: list[int] = []
    for row in events:
        shooter = row["person_id"]
        aliases = (row["player_name"], row["player_name_i"])
        # An existing spelling, even an ambiguous one, belongs to the normal reducer.
        if token in aliases or (shooter != actor and family in aliases):
            return 0
        text = row["description"] or ""
        opening = text.removeprefix("miss ").partition(" ")[0]
        if opening == token and shooter != actor:
            return 0
        if shooter == actor:
            if aliases != (family, family):
                return 0
            if row["is_field_goal"] == 1:
                missed = text.startswith("miss ")
                if (
                    not text.removeprefix("miss ").startswith(token + " ")
                    or (row["is_made_shot"], row["is_missed_shot"]) != (not missed, missed)
                    or row["is_free_throw"] is not False
                ):
                    return 0
                direct.add(text)
        evidence = re.search(r"\(([^()]+?) ([1-9][0-9]{0,2}) ast\)$", text)
        if row["assist_player_name"] != token and not (evidence and evidence[1] == token):
            continue
        if (
            not evidence
            or evidence[1] != token
            or row["assist_player_name"] != token
            or shooter not in active
            or aliases != active[shooter]
            or not re.search(r"\([1-9][0-9]* pts?\) $", text[: evidence.start()])
            or not all(aliases)
            or not any(text.startswith(alias + " ") for alias in aliases)
            or shooter == actor
            or row["is_field_goal"] != 1
            or row["is_assisted"] is not True
            or row["is_made_shot"] is not True
            or row["is_missed_shot"] is not False
            or row["is_free_throw"] is not False
            or text.startswith("miss ")
        ):
            return 0
        ordinals.append(int(evidence[2]))
    # Replayed shots and gaps in the running assist count are not independent evidence.
    if len(direct) < 2 or sorted(ordinals) != list(range(1, len(ordinals) + 1)):
        return 0
    return len(ordinals)


def adjust(plays: pl.DataFrame, official_player: pl.DataFrame, rebuilt_player: pl.DataFrame) -> pl.DataFrame:
    """Resolve only uncredited players. The raw roster includes inactive teammates as collision vetoes."""
    for frame, required in ((plays, _EVENTS), (official_player, _ROSTER), (rebuilt_player, _BOX)):
        schema = frame.schema
        if any(schema.get(key) != dtype for key, dtype in required.items()):
            return rebuilt_player

    roster = official_player.select(list(_ROSTER)).with_columns(
        _v3_name(pl.col(key)).alias(key) for key in ("first_name", "family_name", "name_i")
    )
    # Bound description normalization to sides with a plausible family-only display name.
    sides = roster.filter(pl.col("name_i") == pl.col("family_name")).select(_SIDE).unique()
    if sides.is_empty():
        return rebuilt_player
    rows = (
        plays.select(list(_EVENTS))
        .join(sides, on=_SIDE, how="semi")
        .with_columns(
            _v3_name(pl.col(key)).alias(key)
            for key in ("description", "player_name", "player_name_i", "assist_player_name")
        )
        .partition_by(_SIDE, as_dict=True)
    )
    fixes: dict[tuple[str, int, int], int] = {}
    for side, team in roster.join(sides, on=_SIDE, how="semi").partition_by(_SIDE, as_dict=True).items():
        if side not in rows or not side[0] or not side[1] or side[1] <= 0:
            continue
        people = set(team["person_id"].to_list())
        if len(people) != team.height or any(not pid or pid <= 0 or pid == side[1] for pid in people):
            continue
        if any(team[key].null_count() for key in ("first_name", "family_name", "name_i")):
            continue
        events = rows[side]
        actions = events["action_id"]
        if actions.null_count() or actions.n_unique() != events.height or (actions <= 0).any():
            continue
        if events.height > 10_000 or team.height > 100:
            continue
        players = team.to_dicts()
        active = {p["person_id"]: (p["family_name"], p["name_i"]) for p in players if _played(p)}
        for player in players:
            if _candidate(player, players):
                count = _credits(player, events.to_dicts(), active)
                if count:
                    fixes[(side[0], side[1], player["person_id"])] = count
    if not fixes:
        return rebuilt_player
    eligible = (pl.col("ast") == 0) & ~pl.struct(_KEY).is_duplicated()
    extra = pl.Series([fixes.get(key, 0) for key in rebuilt_player.select(_KEY).iter_rows()], dtype=pl.Int64)
    return rebuilt_player.with_columns(ast=pl.when(eligible).then(extra).otherwise(pl.col("ast")))
