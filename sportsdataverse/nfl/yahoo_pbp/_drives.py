"""Assemble Yahoo drives and complete play end positions from the provider feed."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from sportsdataverse.football.drive_start import _drive_start_yard_line

#: ESPN ``type.text`` values that stop the clock rather than describing a snap. The end state of
#: the play *before* one of these is the next real snap's spot, not the stoppage row's.
_STOPPAGE = frozenset(
    {
        "Timeout",
        "Official Timeout",
        "Two-minute warning",
        "End Period",
        "End of Half",
        "End of Game",
        "End of Regulation",
    }
)
#: ESPN type ids on which the offense keeps the ball where it left it, so a play with no next
#: snap still has a derivable end spot (``start - statYardage``). Every other type either
#: changes possession or is a kick, where the yardage says nothing about the next spot.
_KEEPS_THE_BALL = frozenset({"3", "5", "7", "24"})
#: ESPN type ids that open a drive: the kickoff family. Used only when Yahoo ships no drive
#: chart of its own (every season before 2020).
_KICKOFF_TYPES = frozenset({"53", "32"})

_CLOCK_PARTS_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


# --------------------------------------------------------------------------------------
# end state
# --------------------------------------------------------------------------------------
def _trailing_end(play: dict[str, Any], home_id: str) -> dict[str, Any]:
    """The end state of a play the feed states no next snap for, derived from its own yardage.

    Fires on the last row of every final and on the newest row of every live poll -- the row
    Game on Paper renders at the top of the page. Taking the play's own start says the ball
    never moved, so a 19-yard gain is scored as a 0-yard one against a spot no feed reports.

    On a plain scrimmage snap (:data:`_KEEPS_THE_BALL`) the offense keeps the ball, so the end
    spot is ``start - statYardage``. On a turnover or a kick the yardage says nothing about
    where the next team starts, so those keep the start spot rather than a guess.
    """
    start = play["start"]
    gained = int(play.get("statYardage") or 0) if play["type"]["id"] in _KEEPS_THE_BALL else 0
    to_endzone = start["yardsToEndzone"]
    if to_endzone is not None and gained:
        to_endzone = max(0, min(100, int(to_endzone) - gained))
    is_home = str(start["team"]["id"]) == str(home_id)
    return {
        "down": start["down"],
        "distance": start["distance"],
        "yardLine": start["yardLine"] if to_endzone is None else ((100 - to_endzone) if is_home else to_endzone),
        "yardsToEndzone": to_endzone,
        "team": {"id": start["team"]["id"]},
    }


def _fill_end_state(plays: list[dict[str, Any]], home_id: str, scoring_teams: Mapping[str, str]) -> None:
    """Fill every play's ``end`` from the **next** snap's start, across drive boundaries.

    Yahoo states no end state at all, so the next snap is it -- which is how ESPN builds its
    own, and why the search must not stop at a drive boundary: a punt ends in the receiving
    team's frame, on the first row of the next drive. Clock stoppages carry no state of their
    own and are skipped, so the end spot of the play before a timeout is the ball's real spot.

    Two rows instead take ESPN's own scoring convention, read off the captured ESPN NFL
    summaries: a **touchdown** ends at the goal line the scoring team was attacking
    (``down -1``, ``yardsToEndzone 0``) credited to **the team the feed says scored** -- the
    defense on a pick six or a strip-sack return, where crediting the offense flips the spot
    100 yards -- and a **made field goal** ends where it was kicked from, credited to the
    kicking team, not at the ensuing kickoff.
    """
    for i, play in enumerate(plays):
        nxt = next((p["start"] for p in plays[i + 1 :] if p["type"]["text"] not in _STOPPAGE), None)
        type_id = play["type"]["id"]
        if play["scoringPlay"] and play["type"]["abbreviation"] == "TD":
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": 0,
                "yardLine": 100 if str(team) == str(home_id) else 0,
                "yardsToEndzone": 0,
                "team": {"id": team},
            }
            continue
        if type_id == "59":
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": -1,
                "yardLine": play["start"]["yardLine"],
                "yardsToEndzone": play["start"]["yardsToEndzone"],
                "team": {"id": team},
            }
            continue
        if nxt is None:
            play["end"] = _trailing_end(play, home_id)
            continue
        play["end"] = {
            "down": nxt["down"],
            "distance": nxt["distance"],
            "yardLine": nxt["yardLine"],
            "yardsToEndzone": nxt["yardsToEndzone"],
            "team": {"id": nxt["team"]["id"]},
        }


# --------------------------------------------------------------------------------------
# drives
# --------------------------------------------------------------------------------------
def _drive(
    event_id: str, index: int, drive: Mapping[str, Any], plays: list[dict[str, Any]], abbr: str | None
) -> dict[str, Any]:
    """One ``drives.previous[]`` / ``drives.current`` entry; ESPN's drive id is ``{event}{1-based index}``."""
    result = drive.get("result")
    return {
        "id": f"{event_id}{index}",
        "description": f"{drive.get('numPlays')} plays, {drive.get('yards')} yards, {drive.get('duration')}",
        "team": {
            "shortDisplayName": abbr,
            "displayName": abbr,
            "name": abbr,
            "abbreviation": abbr,
        },
        "start": {
            "period": {"number": (plays[0]["period"]["number"] if plays else None), "type": "quarter"},
            "clock": {"displayValue": plays[0]["clock"]["displayValue"] if plays else "0:00"},
            "yardLine": _drive_start_yard_line(plays),
            "text": drive.get("yardLine"),
        },
        "end": {
            "period": {"number": (plays[-1]["period"]["number"] if plays else None), "type": "quarter"},
            "clock": {"displayValue": plays[-1]["clock"]["displayValue"] if plays else "0:00"},
            "yardLine": plays[-1]["end"]["yardLine"] if plays else None,
        },
        "timeElapsed": {"displayValue": drive.get("duration")},
        "yards": drive.get("yards"),
        "isScore": str(result or "").upper() in ("TD", "FG", "TOUCHDOWN", "FIELD GOAL"),
        "offensivePlays": drive.get("numPlays"),
        "result": result,
        "shortDisplayResult": result,
        "displayResult": result,
        "plays": plays,
    }


def _elapsed(first: Mapping[str, Any], last: Mapping[str, Any]) -> str:
    """``"3:41"`` -- wall time between two plays' period+clock, for a synthesized drive."""

    def seconds(play: Mapping[str, Any]) -> int | None:
        period = play.get("period", {}).get("number")
        match = _CLOCK_PARTS_RE.match(str(play.get("clock", {}).get("displayValue") or ""))
        if not period or not match:
            return None
        return (int(period) - 1) * 900 + (900 - int(match.group(1)) * 60 - int(match.group(2)))

    start, end = seconds(first), seconds(last)
    if start is None or end is None or end < start:
        return "0:00"
    return f"{(end - start) // 60}:{(end - start) % 60:02d}"


def _synthesized_meta(segment: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Drive meta for a segment Yahoo shipped no chart entry for.

    ``yards`` and ``duration`` are derived rather than left null: the processor's box score
    **sums** the drive columns, and an all-null column arrives as ``Utf8`` through
    ``json_normalize`` -- which is an ``InvalidOperationError``, not a null row, and it took
    every pre-2020 game down.
    """
    scrimmage = [p for p in segment if p["type"]["id"] not in _KICKOFF_TYPES]
    first = scrimmage[0] if scrimmage else segment[0]
    start, end = first["start"].get("yardsToEndzone"), segment[-1]["end"].get("yardsToEndzone")
    yards = 0 if start is None or end is None else int(start) - int(end)
    return {
        "numPlays": len(segment),
        "yards": max(-100, min(100, yards)),
        "duration": _elapsed(segment[0], segment[-1]),
        "yardLine": first["start"].get("yardLine"),
    }


def _synthesize_drives(emitted: Sequence[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Segment plays into drives when Yahoo ships no drive chart (every season before 2020).

    A drive opens on a kickoff and on every change of possession among real snaps, which is
    ESPN's own grouping: its NFL drives are the **receiving** team's and start with the kickoff
    row (whose possession is the kicking team's). Clock stoppages carry the preceding snap's
    state and never open a drive.
    """
    groups: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    possession: str | None = None
    for play in emitted:
        stoppage = play["type"]["text"] in _STOPPAGE
        kickoff = play["type"]["id"] in _KICKOFF_TYPES
        team = str(play["start"]["team"]["id"]) if play["start"]["team"]["id"] is not None else None
        if current and not stoppage and (kickoff or (not kickoff and possession is not None and team != possession)):
            groups.append(current)
            current = []
            possession = None
        current.append(play)
        if not stoppage and not kickoff and team is not None:
            possession = team
    if current:
        groups.append(current)
    return groups
