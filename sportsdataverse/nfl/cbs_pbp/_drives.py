"""Assemble CBS drives and complete play end positions from the provider feed."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from sportsdataverse.football.cbs_common import _admin_row, _int, _type_object
from sportsdataverse.football.drive_start import _drive_start_yard_line
from sportsdataverse.nfl.shield_pbp.to_espn_summary import ESPN_PLAY_TYPES, _clock, _drive_result, _quarter_end_type_id

#: ESPN ``type.text`` values that are clock stoppages rather than snaps (``nfl.model_vars``).
_CLOCK_STOPPAGE = frozenset(
    {"Timeout", "Official Timeout", "Two-minute warning", "End Period", "End of Half", "End of Game"}
)


def _admin_row_between(
    numbers: Sequence[int | None],
    event_id: str,
    index: int,
    template: dict[str, Any],
    type_id: str,
    text: str,
    offset: int,
) -> dict[str, Any] | None:
    """A row numbered ``offset`` past the play before ``index``, or None if no id is free."""
    low = numbers[index - 1] if index else 0
    high = numbers[index] if index < len(numbers) else None
    number = (low or 0) + offset
    if high is not None and number >= high:
        return None
    return {
        **_admin_row(template, _type_object(ESPN_PLAY_TYPES, type_id), text),
        "id": f"{event_id}{number}",
        "sequenceNumber": str(number * 100),
    }


def _synthesize_admin_rows(
    emitted: list[dict[str, Any]],
    timeouts: list[tuple[int | None, int | None]],
    home_id: str,
    away_id: str,
    abbrs: Mapping[str, str],
    event_id: str,
    notes: list[str],
) -> list[dict[str, Any]]:
    """Insert the admin rows CBS does not emit: team timeouts and the end of each period.

    CBS ships **no** admin row of any kind, but it states ``home_timeouts_remaining`` /
    ``away_timeouts_remaining`` on every play, so a charged timeout is a decrement between
    consecutive rows. Without these:

    * ``posTeamTimeouts`` / ``defPosTeamTimeouts`` stay at 3 for the whole game -- an EP, WP,
      xpass and 4th-down input, and the same defect the ESPN path has for ``CLV``-style codes;
    * the lagged ``end.TimeSecsRem`` at every quarter break comes from the *next* quarter's
      first snap, and the duplicate-text filter (``nfl_pbp.py:897-919``) can collapse two
      identical kneels that a period-end row would have separated. Period-end rows therefore
      carry ``down = 0``, which is what keeps them out of that filter's state comparison.

    **Only a decrement of exactly 1 is a timeout.** CBS drops both counters to ``0`` on the
    odd row and restores them on the next (2026 week 1 CLE @ JAX play 235: ``3,3 -> 0,0 ->
    3,3`` inside 39 seconds), which read literally invents six timeouts in one gap and takes
    both clubs to zero for the rest of the half. A larger drop is recorded as a note instead.

    Synthetic ids are ``previous play id + n`` and are only emitted while that number stays
    below the next play's -- an id is never allowed to collide or to sort out of order. ESPN
    renumbers its own stoppage rows too, so nothing joins on them.
    """
    out: list[dict[str, Any]] = []
    numbers = [_int(p["id"][len(event_id) :], None) for p in emitted]
    previous = timeouts[0] if timeouts else (None, None)
    skipped = 0
    glitches = 0
    has_overtime = any(((p.get("period") or {}).get("number") or 0) > 4 for p in emitted)

    offset = 0  # the last number used past the play before, by a period end or a timeout alike
    for index, play in enumerate(emitted):
        home_left, away_left = timeouts[index] if index < len(timeouts) else (None, None)
        for left, before, team_espn_id in ((home_left, previous[0], home_id), (away_left, previous[1], away_id)):
            if left is None or before is None or left >= before:
                continue
            if before - left != 1:
                glitches += 1
                continue
            offset += 1
            row = _admin_row_between(
                numbers,
                event_id,
                index,
                play,
                "21",
                f"Timeout #{4 - before} by {abbrs.get(str(team_espn_id), '')} at {play['clock']['displayValue']}.",
                offset,
            )
            if row is None:
                skipped += 1
                continue
            row["homeTimeoutCalled"] = str(team_espn_id) == str(home_id)
            row["awayTimeoutCalled"] = str(team_espn_id) == str(away_id)
            out.append(row)
        previous = (
            home_left if home_left is not None else previous[0],
            away_left if away_left is not None else previous[1],
        )
        out.append(play)
        # ``split_pat_rows`` files a touchdown's try under the number after it, so leave that one free
        offset = 1 if (play.get("scoringType") or {}).get("abbreviation") == "TD" else 0
        this_period = (play.get("period") or {}).get("number")
        next_period = (emitted[index + 1].get("period") or {}).get("number") if index + 1 < len(emitted) else None
        if this_period and next_period != this_period:
            type_id = _quarter_end_type_id(this_period, has_overtime)
            offset += 1
            end_row = _admin_row_between(
                numbers, event_id, index + 1, play, type_id, _type_object(ESPN_PLAY_TYPES, type_id)["text"], offset
            )
            if end_row is None:
                skipped += 1
            else:
                end_row["clock"] = {"displayValue": "0:00"}
                out.append(end_row)
    if skipped:
        notes.append(f"{skipped} synthesized admin rows had no free play id and were dropped")
    if glitches:
        notes.append(f"{glitches} implausible timeouts-remaining drops (>1 in one gap) ignored as feed glitches")
    return out


def _fill_end_state(
    plays: list[dict[str, Any]],
    home_id: str,
    scoring_teams: Mapping[str, str],
    took_over: Mapping[str, tuple[str, int]],
) -> None:
    """Fill every play's ``end`` from the **next** snap, across drive boundaries.

    CBS states the pre-snap situation and nothing else, so the end state is the next snap's
    start -- which is how ESPN builds it too, and why it must not stop at a drive boundary (a
    punt ends in the receiving team's frame, on the next drive's first row). A scoring play
    takes ESPN's own convention instead (``down = -1``, the goal line, zero to the end zone)
    credited to the team the feed says **scored**, which on a return touchdown is the defense
    -- crediting the offense flips the end spot 100 yards. Clock stoppages carry no state of
    their own and are skipped when looking for the next snap; the last row of a live feed has
    no successor and advances its own start by the yardage instead. When that last row is a kickoff its
    yardage is the return, which says nothing about the kicking club's spot: it ends where ``took_over``
    (play id -> the drive's club and stated yards to the end zone) says the new drive starts, or stays at
    the tee when CBS has not stated that yet.
    """
    for i, play in enumerate(plays):
        if play["type"]["text"] in _CLOCK_STOPPAGE:
            play["end"] = {**play["start"]}
            continue
        scored = play["scoringPlay"] and (
            play["type"]["abbreviation"] in ("TD", "FG", "SF") or play["id"] in scoring_teams
        )
        if scored:
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": 10,
                "yardLine": 100 if str(team) == str(home_id) else 0,
                "yardsToEndzone": 0,
                "team": {"id": team},
            }
            continue
        nxt = next((p["start"] for p in plays[i + 1 :] if p["type"]["text"] not in _CLOCK_STOPPAGE), None)
        if nxt is not None:
            play["end"] = {
                "down": nxt["down"],
                "distance": nxt["distance"],
                "yardLine": nxt["yardLine"],
                "yardsToEndzone": nxt["yardsToEndzone"],
                "team": {"id": nxt["team"]["id"]},
            }
            continue
        start = play["start"]
        if play["type"]["text"].startswith("Kickoff"):
            play["end"] = {key: start[key] for key in ("down", "distance", "yardLine", "yardsToEndzone", "team")}
            if play["id"] in took_over:
                team, to_endzone = took_over[play["id"]]
                play["end"] = {
                    "down": 1,
                    "distance": min(10, to_endzone),
                    "yardLine": (100 - to_endzone) if str(team) == str(home_id) else to_endzone,
                    "yardsToEndzone": to_endzone,
                    "team": {"id": team},
                }
            continue
        ungained = play["type"]["text"] == "Pass Incompletion" or "Interception" in play["type"]["text"]
        gain = 0 if ungained else int(play["statYardage"] or 0)
        to_endzone = max(min((start["yardsToEndzone"] or 0) - gain, 100), 0)
        first_down = gain >= (start["distance"] or 0)
        is_home = str(start["team"]["id"]) == str(home_id)
        play["end"] = {
            "down": 1 if first_down else min((start["down"] or 0) + 1, 4),
            "distance": 10 if first_down else max((start["distance"] or 0) - gain, 0),
            "yardLine": (100 - to_endzone) if is_home else to_endzone,
            "yardsToEndzone": to_endzone,
            "team": {"id": start["team"]["id"]},
        }


def _drive(
    event_id: str,
    cbs_drive: Mapping[str, Any],
    plays: list[dict[str, Any]],
    abbrs: Mapping[str, str],
    espn_team_id: str | None,
) -> dict[str, Any]:
    """One ``drives.previous[]`` entry: ESPN's drive id is ``{espn_event_id}{cbs drive id}``."""
    result = cbs_drive.get("result")
    abbr = abbrs.get(str(espn_team_id), "")
    first, last = (plays[0] if plays else {}), (plays[-1] if plays else {})
    return {
        "id": f"{event_id}{cbs_drive.get('id')}",
        "description": f"{cbs_drive.get('drive_plays')} plays, {cbs_drive.get('yards_on_drive')} yards, "
        f"{cbs_drive.get('time_of_possession')}",
        "team": {
            "id": str(espn_team_id) if espn_team_id else None,
            "abbreviation": abbr,
            "shortDisplayName": abbr,
            "displayName": abbr,
            "name": abbr,
        },
        "start": {
            "period": {
                "number": _int(cbs_drive.get("quarter"), None) or (first.get("period") or {}).get("number"),
                "type": "quarter",
            },
            "clock": {"displayValue": _clock(str(cbs_drive.get("starting_time") or "0:00"))},
            "yardLine": _drive_start_yard_line(plays),
            "text": cbs_drive.get("starting_yardline"),
        },
        "end": {
            "period": {"number": (last.get("period") or {}).get("number"), "type": "quarter"},
            "clock": {"displayValue": _clock(str(cbs_drive.get("ending_time") or "0:00"))},
            "yardLine": (last.get("end") or {}).get("yardLine"),
            "text": cbs_drive.get("ending_yardline"),
        },
        "timeElapsed": {"displayValue": cbs_drive.get("time_of_possession")},
        "yards": _int(cbs_drive.get("yards_on_drive")),
        "isScore": cbs_drive.get("score_on_drive") == "Yes",
        "offensivePlays": _int(cbs_drive.get("drive_plays")),
        "result": _drive_result(result),
        "shortDisplayResult": _drive_result(result),
        "displayResult": result,
        "plays": plays,
    }
