"""An ESPN football summary payload to and from the shared record, exactly.

The record keeps each top-level part of a payload in ``source_payload`` as a skeleton: the payload with every value
the record itself holds replaced by a reference to the column it is in. :func:`render_espn_summary` fills the
references back in, so what it returns comes from the record's tables, not from a stored copy. :func:`skeleton` writes
a reference only where the column gives the payload's value back exactly, type included; anything else stays as it was.

A reference is ``{"$canon": "scope.column"}`` or ``{"$canon": "scope.column|codec"}``. ``{"$row": key, "$value": ...}``
says which display row (``events.source_row_key``) or drive (``possessions.source_drive_id``) the references inside
it read.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime
from functools import lru_cache
from typing import Any

import polars as pl

from sportsdataverse._common.canon_record import GameRecord
from sportsdataverse._common.canon_vocab import source_values

__all__ = ["render_espn_summary", "skeleton"]

Path = tuple[str, ...]

#: Where the record holds a play's values. A path with more than one reference takes the first that gives the value.
_PLAY: dict[Path, tuple[str, ...]] = {
    ("id",): ("first.source_row_key",),
    ("type", "id"): ("first.source_type_id",),
    ("type", "text"): ("first.source_type_text",),
    ("text",): ("text.text",),
    ("awayScore",): ("last.away_score_after",),
    ("homeScore",): ("last.home_score_after",),
    ("period", "number"): ("first.period",),
    ("clock", "displayValue"): ("first.clock_s|clock",),
    ("clock", "value"): ("first.clock_s",),
    ("scoringPlay",): ("first.points|scored",),
    ("scoringType", "name"): ("play.scoring_type|scoring_type",),
    ("wallclock",): ("first.wallclock_utc|second",),
    ("statYardage",): ("play.yards_gained",),
    ("yardsAfterCatch",): ("play.yards_after_catch",),
    ("isTurnover",): ("play.turnover",),
    ("start", "down"): ("play.down",),
    ("start", "distance"): ("play.distance",),
    ("start", "yardLine"): ("play.yardline_100", "play.yardline_100|other_goal"),
    ("start", "yardsToEndzone"): ("play.yardline_100", "play.yardline_100|other_goal"),
    ("start", "team", "id"): ("first.team_key", "first.offense_team_key"),
    ("end", "down"): ("play.end_down",),
    ("end", "distance"): ("play.end_distance",),
    ("end", "yardLine"): ("play.end_yardline_100", "play.end_yardline_100|other_goal"),
    ("end", "yardsToEndzone"): ("play.end_yardline_100", "play.end_yardline_100|other_goal"),
    ("end", "team", "id"): ("first.offense_team_key_after",),
    ("penalty", "type", "slug"): ("penalty.penalty_type",),
    ("penalty", "type", "text"): ("penalty.penalty_text",),
    ("penalty", "yards"): ("penalty.yards",),
    # `scoringPlays` rows name the team that scored
    ("team", "id"): ("first.scoring_team_key",),
}

_DRIVE: dict[Path, tuple[str, ...]] = {
    ("id",): ("drive.source_drive_id",),
    ("team", "id"): ("drive.team_key",),
    ("result",): ("drive.source_result",),
    ("yards",): ("drive.yards",),
    ("offensivePlays",): ("drive.plays",),
    ("start", "period", "number"): ("drive.start_period",),
    ("start", "clock", "displayValue"): ("drive.start_clock_s|clock",),
    ("end", "period", "number"): ("drive.end_period",),
    ("end", "clock", "displayValue"): ("drive.end_clock_s|clock",),
    ("timeElapsed", "displayValue"): ("drive.time_of_possession_s|clock",),
}

_HEADER: dict[Path, tuple[str, ...]] = {
    ("id",): ("game.game_key",),
    ("week",): ("game.week",),
    ("season", "year"): ("game.season",),
    ("season", "type"): ("game.season_type_id",),
}

_COMPETITION: dict[Path, tuple[str, ...]] = {
    ("id",): ("game.game_key",),
    ("date",): ("game.start_time_utc|minute",),
    ("neutralSite",): ("game.neutral_site",),
    ("conferenceCompetition",): ("game.conference_game",),
}

_GAME_INFO: dict[Path, tuple[str, ...]] = {
    ("venue", "id"): ("game.venue_key",),
    ("attendance",): ("game.attendance",),
}


def _clock(seconds: float) -> str:
    return f"{int(seconds) // 60}:{int(seconds) % 60:02d}"


@lru_cache(maxsize=1)
def _scoring_names() -> dict[str, str]:
    return {ours: theirs for theirs, ours in source_values("football", "espn", "scoringType.name").items()}


_CODECS: dict[str, Callable[[Any], Any]] = {
    "clock": _clock,
    "minute": lambda moment: datetime.strftime(moment, "%Y-%m-%dT%H:%MZ"),
    "second": lambda moment: datetime.strftime(moment, "%Y-%m-%dT%H:%M:%SZ"),
    "str": str,
    "other_goal": lambda yards: 100 - yards,
    "scored": lambda points: points > 0,
    "scoring_type": lambda name: _scoring_names()[name],
}


def _game_rows(frame: pl.DataFrame, game_key: str) -> list[dict[str, Any]]:
    """Select an exact game key in source order. First and last references depend on that order."""
    selected = frame.filter(pl.col("game_key") == game_key)
    return list(selected.iter_rows(named=True))


class _Reader:
    """One game's rows by the key a reference reads them with."""

    def __init__(self, record: GameRecord, game_key: str) -> None:
        def rows(table: str) -> list[dict[str, Any]]:
            return _game_rows(record[table], game_key)

        events = rows("events")
        row_of = {event["event_key"]: event["source_row_key"] for event in events}
        self.scopes: dict[str, dict[str | None, dict[str, Any]]] = {
            "game": {None: next(iter(rows("games")), {})},
            "first": {event["source_row_key"]: event for event in reversed(events)},
            "last": {event["source_row_key"]: event for event in events},
            "text": {row["row_key"]: row for row in rows("text") if row["style"] == "espn"},
            "drive": {row["source_drive_id"]: row for row in rows("possessions")},
            # reversed: the first event of a row is the play itself, a later one the try folded into it
            "play": {row_of[row["event_key"]]: row for row in reversed(rows("football_plays"))},
            "penalty": {row_of[row["event_key"]]: row for row in reversed(rows("football_penalties"))},
        }

    def read(self, reference: str, key: str | None) -> Any:
        """The value a reference stands for; None when the record has none."""
        column, _, codec = reference.partition("|")
        scope, _, name = column.partition(".")
        value = self.scopes[scope].get(None if scope == "game" else key, {}).get(name)
        return _CODECS[codec](value) if codec and value is not None else value


def _marked(
    node: Any, refs: dict[Path, tuple[str, ...]], reader: _Reader, key: str | None = None, path: Path = ()
) -> Any:
    """``node`` with each value the record gives back exactly replaced by its reference."""
    if isinstance(node, dict):
        return {name: _marked(value, refs, reader, key, (*path, name)) for name, value in node.items()}
    if node is None or path not in refs:
        return node
    for reference in refs[path]:
        value = reader.read(reference, key)
        if type(value) is type(node) and value == node:
            return {"$canon": reference}
    return node


def _marked_row(row: dict[str, Any], refs: dict[Path, tuple[str, ...]], reader: _Reader) -> dict[str, Any]:
    key = str(row.get("id"))
    return {"$row": key, "$value": _marked(row, refs, reader, key)}


def _marked_drive(drive: dict[str, Any], reader: _Reader) -> dict[str, Any]:
    marked = _marked_row(drive, _DRIVE, reader)
    if drive.get("plays"):
        marked["$value"]["plays"] = [_marked_row(play, _PLAY, reader) for play in drive["plays"]]
    return marked


def _marked_drives(section: dict[str, Any], reader: _Reader) -> dict[str, Any]:
    return {
        name: [_marked_drive(drive, reader) for drive in part]
        if isinstance(part, list)
        else _marked_drive(part, reader)
        if isinstance(part, dict)
        else part
        for name, part in section.items()
    }


def _marked_header(section: dict[str, Any], reader: _Reader) -> dict[str, Any]:
    marked: dict[str, Any] = _marked(section, _HEADER, reader)
    if competitions := section.get("competitions"):
        first: dict[str, Any] = _marked(competitions[0], _COMPETITION, reader)
        if competitors := competitions[0].get("competitors"):
            first["competitors"] = [
                _marked(side, _competitor(side["homeAway"]), reader) if side.get("homeAway") else side
                for side in competitors
            ]
        marked["competitions"] = [first, *competitions[1:]]
    return marked


def _competitor(side: str) -> dict[Path, tuple[str, ...]]:
    team = (f"game.{side}_team_key",)
    return {("id",): team, ("team", "id"): team, ("score",): (f"game.{side}_final|str",)}


_SECTIONS: dict[str, Callable[[Any, _Reader], Any]] = {
    "drives": _marked_drives,
    "gameInfo": lambda section, reader: _marked(section, _GAME_INFO, reader),
    "header": _marked_header,
    "scoringPlays": lambda section, reader: [_marked_row(play, _PLAY, reader) for play in section],
}


def skeleton(payload: dict[str, Any], record: GameRecord, game_key: str) -> list[dict[str, str]]:
    """The ``source_payload`` rows that let :func:`render_espn_summary` give ``payload`` back.

    Args:
        payload: The payload, as parsed from ESPN's JSON.
        record: The record made from it, complete but for ``source_payload``.
        game_key: The game.

    Returns:
        One row per top-level part, in the payload's order.

    Example:
        >>> from sportsdataverse._common.canon_render_espn_summary import skeleton  # doctest: +SKIP
        >>> skeleton(payload, record, "401767509")[0]["section"]  # doctest: +SKIP
        'boxscore'
    """
    reader = _Reader(record, game_key)
    return [
        {
            "game_key": game_key,
            "source": "espn",
            "section": name,
            "json": json.dumps(
                _SECTIONS[name](part, reader) if part and name in _SECTIONS else part, separators=(",", ":")
            ),
        }
        for name, part in payload.items()
    ]


def render_espn_summary(record: GameRecord, game_key: str) -> dict[str, Any]:
    """The ESPN summary payload of a game in the record.

    Args:
        record: A record with the game's ``source_payload``, as
            :func:`sportsdataverse._common.canon_adapt_espn_football.espn_football_record` makes.
        game_key: The game.

    Returns:
        The payload: the same keys, order, values and types as ESPN's, with the values the record holds read from the
        record. Empty when the record has no ESPN payload for the game.

    Example:
        >>> from sportsdataverse._common.canon_adapt_espn_football import espn_football_record  # doctest: +SKIP
        >>> from sportsdataverse._common.canon_render_espn_summary import render_espn_summary  # doctest: +SKIP
        >>> render_espn_summary(espn_football_record(payload), "401767509") == payload  # doctest: +SKIP
        True
    """
    reader = _Reader(record, game_key)
    parts = record["source_payload"].filter(pl.col("game_key") == game_key, pl.col("source") == "espn")
    return {name: _filled(json.loads(part), reader, None) for name, part in parts.select("section", "json").iter_rows()}


def _filled(node: Any, reader: _Reader, key: str | None) -> Any:
    """``node`` with its references read from the record."""
    if isinstance(node, list):
        return [_filled(value, reader, key) for value in node]
    if not isinstance(node, dict):
        return node
    if "$canon" in node:
        return reader.read(node["$canon"], key)
    if "$row" in node:
        return _filled(node["$value"], reader, node["$row"])
    return {name: _filled(value, reader, key) for name, value in node.items()}
