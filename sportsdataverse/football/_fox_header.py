"""Build ESPN competition metadata from a Fox game header."""

from __future__ import annotations

import re
from typing import Any, Mapping, Sequence


def _season_from(header: Mapping[str, Any] | None) -> int | None:
    """The season year off ``eventTime`` when the id-map row states none (August rolls forward)."""
    match = re.match(r"(\d{4})-(\d{2})", str((header or {}).get("eventTime") or ""))
    if not match:
        return None
    year, month = int(match.group(1)), int(match.group(2))
    return year if month >= 8 else year - 1


def _hex_colour(value: Any) -> str | None:
    """Fox's ``"1, 164, 31, 53"`` (alpha, r, g, b) -> ``"a41f35"``, or None.

    The only color any Fox payload states. It matters for college football, where there is no
    ESPN franchise table to read one from and Game on Paper styles the header with it.
    """
    parts = [part.strip() for part in str(value or "").split(",")]
    if len(parts) != 4 or not all(part.isdigit() for part in parts):
        return None
    red, green, blue = (int(part) for part in parts[1:])
    return f"{red:02x}{green:02x}{blue:02x}" if max(red, green, blue) <= 255 else None


def _competitor(
    side: str,
    order: int,
    espn_team_id: str,
    fox_team: Mapping[str, Any],
    abbreviation: str,
    meta: Mapping[str, Any],
    espn_uid_league: str,
    colours: tuple[str | None, str | None] = (None, None),
    *,
    final: bool = True,
) -> dict[str, Any]:
    """One ``header.competitions[0].competitors[]`` entry, home first.

    ``team.name`` is the mascot and it must not be empty: the processor charges a ``Timeout``
    row to whichever club's name parts the text contains, and ``""`` is contained in every
    string, so an empty mascot charges every timeout to both clubs (and moved WP on 167/185
    plays when it last happened).
    """
    location = str(fox_team.get("stackedNameTop") or "").strip()
    mascot = str(fox_team.get("stackedNameBottom") or fox_team.get("longName") or "").strip()
    mascot = mascot or location or abbreviation
    location = location or mascot
    try:
        score = int(fox_team.get("score") or 0)
    except (TypeError, ValueError):
        score = 0
    return {
        "id": str(espn_team_id),
        "uid": f"s:20~l:{espn_uid_league}~t:{espn_team_id}",
        "order": order,
        "homeAway": side,
        # Fox reads ``isLoser: false`` for BOTH clubs on every live poll; only a final has a winner
        "winner": bool(final and fox_team.get("isLoser") is False and fox_team.get("score") is not None),
        "team": {
            "id": str(espn_team_id),
            "uid": f"s:20~l:{espn_uid_league}~t:{espn_team_id}",
            "location": location,
            "name": mascot,
            "nickname": mascot,
            "abbreviation": abbreviation,
            "displayName": str(fox_team.get("imageAltText") or f"{location} {mascot}").strip(),
            "shortDisplayName": mascot,
            "color": meta.get("color") or colours[0],
            "alternateColor": meta.get("alternateColor") or colours[1],
            "logos": [],
        },
        "score": str(score),
        "linescores": [],
        "record": [],
    }


_STATUS_BY_FOX: dict[int | None, tuple[str, str, str, bool]] = {
    3: ("3", "STATUS_FINAL", "post", True),
    2: ("2", "STATUS_IN_PROGRESS", "in", False),
    1: ("2", "STATUS_IN_PROGRESS", "in", False),
}


def _status(header: Mapping[str, Any], plays: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """``header.competitions[0].status`` from Fox's ``eventStatus`` + ``statusLine``.

    Fox's own ``statusLine`` ("FINAL", "4TH 1:48") is the only human detail it gives, and Game
    on Paper renders it verbatim. ``eventStatus`` 1 and 2 are both "in progress" -- a scheduled
    game never reaches here, because it carries no ``pbp``.
    """
    status = header.get("eventStatus")
    type_id, name, state, completed = _STATUS_BY_FOX.get(status, ("2", "STATUS_IN_PROGRESS", "in", False))
    detail = str(header.get("statusLine") or ("Final" if completed else "In Progress")).strip()
    last = plays[-1] if plays else {}
    return {
        "clock": 0.0,
        "displayClock": (last.get("clock") or {}).get("displayValue", "0:00"),
        "period": (last.get("period") or {}).get("number") or 0,
        "type": {
            "id": type_id,
            "name": name,
            "state": state,
            "completed": completed,
            "description": "Final" if completed else "In Progress",
            "detail": detail,
            "shortDetail": detail,
        },
        "foxEventStatus": status,
    }
