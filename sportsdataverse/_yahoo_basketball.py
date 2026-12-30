"""Yahoo Sports basketball play-by-play, shared by the NBA, WNBA and college wrappers.

One game comes from Yahoo's ``playbookBoxscore`` query. A play carries a text with player ids in it
(``"[nba.p.6427] makes a 12-foot jumper"``), a play type and, for shots, rebounds and fouls, a
``playInfo`` block. ``playInfo`` is the better witness: it names the blocker and the assister in seasons
whose text leaves them out, and gives a free throw's value where the text calls it a "shot in the lane".

Yahoo leaves earlier versions of a play in the list, so counting rows overstates fouls, turnovers and
free throws. Every row is kept and the earlier versions are marked ``is_repeat``.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any
from collections.abc import Mapping

import polars as pl

from sportsdataverse.football.yahoo_common import _lineups, _resolve_game, _text

if TYPE_CHECKING:
    import pandas as pd

PBP_SCHEMA: dict[str, Any] = {
    "game_id": pl.Utf8,
    "play_id": pl.Int64,
    "play_number": pl.Int64,
    "period": pl.Int64,
    "clock": pl.Utf8,
    "clock_seconds": pl.Float64,
    "play_type": pl.Utf8,
    "text": pl.Utf8,
    "is_repeat": pl.Boolean,
    "home_team_id": pl.Utf8,
    "away_team_id": pl.Utf8,
    "home_score": pl.Int64,
    "away_score": pl.Int64,
    "team_id": pl.Utf8,
    "player_id": pl.Utf8,
    "player_name": pl.Utf8,
    "is_field_goal": pl.Boolean,
    "is_free_throw": pl.Boolean,
    "is_made": pl.Boolean,
    "shot_value": pl.Int64,
    "shot_distance": pl.Int64,
    "assist_player_id": pl.Utf8,
    "assist_player_name": pl.Utf8,
    "block_player_id": pl.Utf8,
    "block_player_name": pl.Utf8,
    "rebound_type": pl.Utf8,
    "is_turnover": pl.Boolean,
    "turnover_type": pl.Utf8,
    "steal_player_id": pl.Utf8,
    "steal_player_name": pl.Utf8,
    "foul_type": pl.Utf8,
    "is_technical": pl.Boolean,
    "fouled_player_id": pl.Utf8,
    "fouled_player_name": pl.Utf8,
    "side_of_basket": pl.Utf8,
    "sideline_offset": pl.Float64,
    "baseline_offset": pl.Float64,
}

_ID = re.compile(r"\[([a-z]+\.p\.\d+)\]")
_FEET = re.compile(r"\b(\d+)-foot\b")
#: "the second free throw": without the number, two throws of one trip read the same.
_NUMBERED_THROW = re.compile(r"\b(?:first|second|third) free throw\b")
_TURNOVER_KIND = re.compile(r"^Turnover: (?P<kind>.+?)(?: on \[[^\]]+\])?$")
#: Fouls the box score does not charge as personal fouls.
_TECHNICAL = {"technical", "double_technical", "delay_technical", "taunting_technical", "defensive_3_seconds"}
#: Ids from here on belong to the seasons that keep versions entered live (pro games since 2022-23).
_DRAFT_IDS = 1_000_000
#: How far apart a live version and the final version of one play can be on the clock.
_VERSION_SECONDS = 4.0
#: Play types that say the ball was in play again, which ends a run of versions of one whistle.
_LIVE = {"SHOT", "REBOUND", "PERIOD", "JUMPBALL"}


def _who(value: Any) -> str | None:
    """A player or team id, or None for Yahoo's "nobody" (``nba.p.0``, ``nba.t.0``)."""
    text = str(value or "")
    return text if text and not text.endswith((".p.0", ".t.0")) else None


def _whole(value: Any) -> int | None:
    try:
        if isinstance(value, bool) or (isinstance(value, float) and not value.is_integer()):
            return None
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _seconds(clock: str | None) -> float | None:
    """``"3:45"`` -> 225.0, ``":44.1"`` -> 44.1."""
    minutes, _, seconds = str(clock or "").rpartition(":")
    try:
        mins, secs = int(minutes or 0), float(seconds)
        return mins * 60 + secs if mins >= 0 and 0 <= secs < (60 if ":" in str(clock) else float("inf")) else None
    except (ValueError, OverflowError):
        return None


def _offset(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _turnover_kind(text: str) -> str | None:
    """The kind of turnover the text names, or None when it only says "turnover"."""
    if text.startswith("Bad pass by"):
        return "bad pass"
    if text.endswith("goes out of bounds"):
        return "out of bounds"
    if text.endswith("loses the ball"):
        return "lost ball"
    match = _TURNOVER_KIND.match(text)
    kind = match["kind"].lower() if match else ""
    return kind if kind and kind != "turnover" else None


def _once_key(row: Mapping[str, Any]) -> tuple[Any, ...] | None:
    """What a play listed twice on one clock reading is known by, or None when two such plays are likely real.

    A foul listed again between its free throws loses the words about them, so a foul or turnover goes by its
    player and kind; a shot goes by its text.
    """
    at = (row["period"], row["clock"])
    if row["_kind"]:
        return (*at, row["_kind"], row["foul_type"], row["player_id"]) if row["player_id"] else None
    if row["is_free_throw"]:
        return (*at, row["_raw"]) if _NUMBERED_THROW.search(row["_raw"]) else None
    return (*at, row["_raw"]) if row["is_field_goal"] and row["is_made"] else None


def _is_draft(play_id: int | None) -> bool:
    """True for a version entered live, before the play got its final id (final ids end in 0)."""
    return play_id is not None and play_id >= _DRAFT_IDS and play_id % 10 != 0


def _two_fouls(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two rows of one player on one clock reading that are two fouls, not one listed twice.

    Only where every id is final (through 2021-22, and college). There a foul listed again keeps its type and the
    first row tells of the free throws; two plain personal fouls, or two types, are both in the box score.
    """
    if a["play_type"] != "FOUL" or b["play_type"] != "FOUL" or a["play_id"] is None or a["play_id"] >= _DRAFT_IDS:
        return False
    if a["player_id"] is None or a["player_id"] != b["player_id"]:
        return False
    return a["foul_type"] != b["foul_type"] or (a["foul_type"] == "personal" and "free throw" not in a["_raw"])


def _mark_listed_again(rows: list[dict[str, Any]]) -> None:
    """Mark the extra rows of a play listed twice on one clock reading. The final version stays, else the first row."""
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    for r in rows:
        key = _once_key(r)
        if key is None:
            continue
        first = seen.setdefault(key, r)
        if first is not r and not _two_fouls(first, r):
            final_came_later = _is_draft(first["play_id"]) and not _is_draft(r["play_id"])
            (first if final_came_later else r)["is_repeat"] = True
            seen[key] = r if final_came_later else first


def _mark_versions(same: list[dict[str, Any]]) -> None:
    """Mark the earlier versions among the fouls, or the turnovers, of one stoppage.

    A row marked already still counts as evidence: it can show that an unnamed row beside it is the same play.
    """
    final = [r for r in same if not _is_draft(r["play_id"])]
    for r in same:
        if _is_draft(r["play_id"]) and not r["is_repeat"]:
            r["is_repeat"] = any(_near(r, f) and r["is_technical"] == f["is_technical"] for f in final)
    kept: list[dict[str, Any]] = []
    for r in same:
        old = next((k for k in kept if _same_whistle(k, r)), None)
        if old is None:
            kept.append(r)
        elif r["is_repeat"] and old["player_id"] is not None:
            continue
        elif r["player_id"] is None:  # the vaguer version came second
            r["is_repeat"] = True
        else:
            old["is_repeat"] = True
            kept[kept.index(old)] = r


def _mark_repeats(rows: list[dict[str, Any]]) -> None:
    """Set ``is_repeat`` on every row another version of the same play replaces."""
    _mark_listed_again(rows)
    stoppage: dict[str, list[dict[str, Any]]] = {"FOUL": [], "TURNOVER": []}
    for r in [*rows, {"play_type": "PERIOD"}]:
        if r["play_type"] in _LIVE:
            for same in stoppage.values():
                _mark_versions(same)
                same.clear()
        elif r["_kind"]:
            stoppage[r["_kind"]].append(r)


def _read_short_steals(rows: list[dict[str, Any]], clubs: Mapping[str, str], other: Mapping[Any, Any]) -> None:
    """Settle the college rows that say only "X steal".

    Through 2021-22 X is the thief and the turnover has a row of its own on the same clock. In 2022-23 and
    2023-24 there is no such row and X is the player who lost the ball, which the box scores confirm.
    """
    short = [r for r in rows if r["play_type"] == "STEAL" and r["player_id"] is None]
    beside = {(r["period"], r["clock"]) for r in rows if r["play_type"] == "TURNOVER"}
    paired = sum((r["period"], r["clock"]) in beside for r in short)
    names_loser = 2 * paired < len(short)
    for r in short:
        who = r["steal_player_id"]
        club = clubs.get(who or "") or r["_team"]
        if names_loser:
            r.update(player_id=who, player_name=r["steal_player_name"], team_id=club, is_turnover=True)
            r.update(steal_player_id=None, steal_player_name=None)
        else:
            r["team_id"] = other.get(club)


def _near(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Check clock evidence within one stoppage, including the four-second boundary.

    Missing times do not rule out a correction. The caller starts a fresh
    group at each period boundary, even when clocks are missing.
    """
    left, right = a["clock_seconds"], b["clock_seconds"]
    if left is None or right is None:
        return True
    return bool(abs(left - right) <= _VERSION_SECONDS)


def _same_whistle(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two rows of one run about the same foul or turnover."""
    if a["is_technical"] != b["is_technical"] or _two_fouls(a, b):
        return False
    if not _is_draft(a["play_id"]) and a["clock"] != b["clock"]:
        return False
    return a["player_id"] is None or b["player_id"] is None or a["player_id"] == b["player_id"]


def _own_ids(plays: list[Mapping[str, Any]], clubs: Mapping[str, str]) -> dict[str, str]:
    """Temporary player ids to real ones: some WNBA texts use an id no lineup has, beside the real one in the info."""
    real: dict[str, str] = {}
    for play in plays:
        ids, info = _ID.findall(play.get("text") or ""), play.get("playInfo") or {}
        who = str(info.get("shootingPlayerId") or info.get("foulingPlayerId") or "")
        if ids and ids[0] not in clubs and who in clubs:
            real[ids[0]] = who
    return real


def _play(
    play: Mapping[str, Any], names: Mapping[str, str], clubs: Mapping[str, str], real: Mapping[str, str]
) -> dict[str, Any]:
    """One Yahoo play as a row (without the game's own columns)."""
    raw = re.sub(r"\s+", " ", play.get("text") or "").strip().rstrip(".")
    raw = _ID.sub(lambda m: f"[{real.get(m[1], m[1])}]", raw)
    info = play.get("playInfo") or {}
    kind = play.get("playTypeId")
    ids = _ID.findall(raw)
    first = ids[0] if ids else None
    row: dict[str, Any] = dict.fromkeys(PBP_SCHEMA)
    row.update(
        play_id=_whole(play.get("playId")),
        period=_whole(play.get("period")),
        clock=play.get("gameClock"),
        clock_seconds=_seconds(play.get("gameClock")),
        play_type=kind,
        text=_text(raw, names).replace("[", "").replace("]", "") or None,
        is_repeat=False,
        home_score=_whole(play.get("homeScore")),
        away_score=_whole(play.get("awayScore")),
        is_field_goal=False,
        is_free_throw=False,
        is_turnover=False,
        player_id=first,
        _raw=raw,
        _kind=None,
        _team=None,
    )
    if kind == "SHOT":
        value, made = _whole(info.get("points")), info.get("ifShotMade")
        free = value == 1 if value else "free throw" in raw
        feet = _FEET.search(raw)
        row.update(
            player_id=_who(info.get("shootingPlayerId")) or first,
            is_free_throw=free,
            is_field_goal=not free,
            is_made=None if made is None else bool(made),
            shot_value=value or None,
            shot_distance=int(feet[1]) if feet else None,
            assist_player_id=_who(info.get("assistingPlayerId")),
            block_player_id=_who(info.get("blockerId")),
            side_of_basket=str(info["sideOfBasket"]).lower() if info.get("sideOfBasket") else None,
            sideline_offset=_offset(info.get("sidelineOffsetPercentage")),
            baseline_offset=_offset(info.get("baselineOffsetPercentage")),
        )
    elif kind == "REBOUND":
        low = raw.lower()
        row["rebound_type"] = next((k for k in ("offensive", "defensive") if k in low), "team")
    elif kind == "FOUL":
        foul = str(info.get("foulTypeId") or "").replace("FOUL_", "").lower()
        row.update(
            _kind=kind,
            player_id=_who(info.get("foulingPlayerId")) or first,
            foul_type=foul or None,
            is_technical=foul in _TECHNICAL,
            fouled_player_id=_who(info.get("fouledPlayerId")),
        )
    elif kind == "TURNOVER":
        row.update(_kind="TURNOVER", is_turnover=True, turnover_type=_turnover_kind(raw))
    elif kind == "STEAL":
        # "X steals the ball from Y" is Y's turnover; the college "X steal" is settled by _read_short_steals
        loser = ids[1] if len(ids) > 1 else None
        row.update(_kind="TURNOVER" if loser else None, is_turnover=loser is not None)
        row.update(steal_player_id=first, player_id=loser, _team=_who(play.get("teamId")))
    # Yahoo files some plays under the other team; the lineup the player is in settles it
    row["team_id"] = clubs.get(row["player_id"] or "") or (None if kind == "STEAL" else _who(play.get("teamId")))
    for role in ("player", "assist_player", "block_player", "steal_player", "fouled_player"):
        row[f"{role}_name"] = names.get(row[f"{role}_id"] or "")
    return row


def parse_yahoo_basketball_pbp(raw: Any) -> list[dict[str, Any]]:
    """Every play of one Yahoo basketball game, oldest first.

    Args:
        raw: The ``playbookBoxscore`` payload, or the game object inside it.

    Returns:
        One dict per play with the :data:`PBP_SCHEMA` keys; empty when Yahoo has no plays for the game.
    """
    game = _resolve_game(raw) or {}
    names, clubs = _lineups(game)
    home, away = game.get("homeTeamId"), game.get("awayTeamId")
    other = {home: away, away: home}
    plays = [p for p in reversed(game.get("playByPlay") or []) if isinstance(p, Mapping)]
    real = _own_ids(plays, clubs)
    rows = [_play(p, names, clubs, real) for p in plays]
    for row in rows:
        if row["play_type"] == "STEAL" and row["player_id"] and not row["team_id"]:
            row["team_id"] = other.get(clubs.get(row["steal_player_id"] or ""))
    _read_short_steals(rows, clubs, other)
    _mark_repeats(rows)
    for number, row in enumerate(rows, start=1):
        row.update(game_id=game.get("gameId"), play_number=number, home_team_id=home, away_team_id=away)
        for key in ("_raw", "_kind", "_team"):
            del row[key]
    return rows


def yahoo_basketball_pbp(
    game_id: str, *, college: bool, return_parsed: bool, return_as_pandas: bool, **kwargs: Any
) -> pl.DataFrame | pd.DataFrame | dict[str, Any]:
    """Fetch and read one game for a league wrapper."""
    from sportsdataverse.providers.yahoo.yahoo_shangrila import yahoo_playbook_boxscore

    flag: dict[str, Any] = {"is_college_basketball" if college else "is_pro_basketball": "true"}
    raw = yahoo_playbook_boxscore(game_id=game_id, return_parsed=False, **flag, **kwargs)
    if not return_parsed:
        return raw
    frame = pl.DataFrame(parse_yahoo_basketball_pbp(raw), schema=PBP_SCHEMA)
    return frame.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else frame
