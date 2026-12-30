"""Who joined and left a team's coaching staff, and when, from daily roster captures.

``commonteamroster`` answers with today's staff only, and a daily refresh overwrites
yesterday's file. So a coach fired in November is in no file by December: 2026-27
Washington lost Brian Keefe that way, and Sacramento Doug Christie. This module keeps
one log per team-season beside the captures, and never drops a row from it.

A log has the shape of a stats.nba.com answer, one table::

    {"resource": "coachingstafflog",
     "parameters": {"TeamID": ..., "Season": ...},
     "resultSets": [{"name": "CoachingStaffLog",
                     "headers": [<the Coaches headers>, "FIRST_SEEN", "GONE_BY"],
                     "rowSet": [...]}]}

``FIRST_SEEN`` is the date of the first capture that listed the coach in that role,
null for the staff already there when the log starts. ``GONE_BY`` is the date of the
first capture that no longer did, null while he is listed. Both are capture dates: a
change happened between that capture and the one before it.

One row is one coach in one role, so a promotion closes a row and opens another, and a
coach who comes back gets a new row. A respelled name is not a change.

The functions are pure; :func:`~sportsdataverse.scrape.stats.season_capture.capture_season`
reads and writes the files.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

__all__ = ["STAFF_LOG_ENDPOINT", "staff_log_from_captures", "update_staff_log"]

#: The folder the logs are filed under, beside ``commonteamroster``.
STAFF_LOG_ENDPOINT = "coachingstafflog"
_TABLE = "CoachingStaffLog"
_DATES = ("FIRST_SEEN", "GONE_BY")


def _table(payload: Any, name: str) -> dict[str, Any] | None:
    """The result table called ``name``, or None."""
    tables = payload.get("resultSets") if isinstance(payload, dict) else None
    for table in tables if isinstance(tables, list) else []:
        if isinstance(table, dict) and table.get("name") == name:
            return table
    return None


def _records(table: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The rows of a result table as dicts keyed on its headers."""
    if table is None:
        return []
    headers = table.get("headers")
    rows = table.get("rowSet")
    name = table["name"]
    if not isinstance(headers, list) or not all(isinstance(h, str) and h.strip() for h in headers):
        raise ValueError(f"{name} needs a list of column names")
    if len(set(headers)) != len(headers):
        raise ValueError(f"{name} has repeated column names")
    if name == _TABLE and not set(_DATES).issubset(headers):
        raise ValueError("not a coaching staff log")
    if name == "Coaches" and set(_DATES).intersection(headers):
        raise ValueError("Coaches columns conflict with staff log dates")
    if not isinstance(rows, list):
        raise ValueError(f"{name} needs a rowSet")
    records = []
    for i, row in enumerate(rows):
        if not isinstance(row, list) or len(row) != len(headers):
            raise ValueError(f"{name} row {i} must have {len(headers)} columns")
        record = dict(zip(headers, row, strict=True))
        _role(record)
        records.append(record)
    return records


def _role(record: dict[str, Any]) -> tuple[str, str]:
    """Use names only on feeds without an ID column. A missing ID is not a new hire."""
    key = record.get("COACH_ID", record.get("COACH_NAME"))
    role = record.get("COACH_TYPE")
    if not ((type(key) is int and key > 0) or (isinstance(key, str) and key.strip())):
        raise ValueError("Coaches need a valid identity")
    if not isinstance(role, str) or not role.strip():
        raise ValueError("Coaches need a valid role")
    return str(key), role


def update_staff_log(log: dict[str, Any] | None, roster: Any, date: str) -> dict[str, Any] | None:
    """Bring a team's staff log up to date with one roster capture.

    Args:
        log: The log so far, or None to start one.
        roster: A raw ``commonteamroster`` payload.
        date: The day it was captured, ``YYYY-MM-DD``. Captures must come in date order.

    Returns:
        The new log, or ``log`` itself when the capture changes nothing. A capture that lists
        no coach at all is a gap in the answer, not a team without a staff, and changes nothing.

    Raises:
        ValueError: If the staff log or roster has malformed columns or rows.

    Example:
        >>> from sportsdataverse.scrape.stats.staff_log import update_staff_log
        >>> coaches = {"name": "Coaches", "headers": ["COACH_ID", "COACH_TYPE"], "rowSet": [[7, "Head Coach"]]}
        >>> log = update_staff_log(None, {"resultSets": [coaches]}, "2026-10-21")
        >>> log["resultSets"][0]["rowSet"]
        [[7, 'Head Coach', None, None]]
    """
    table = _table(log, _TABLE)
    if log is not None and table is None:
        raise ValueError("not a coaching staff log")
    rows = _records(table)
    coaches = _table(roster, "Coaches")
    listed = {_role(record): record for record in reversed(_records(coaches))}
    if coaches is None or not listed:
        return log

    headers = [*coaches["headers"], *_DATES] if table is None else table["headers"]
    if ("COACH_ID" in headers) != ("COACH_ID" in coaches["headers"]):
        raise ValueError("Coaches and staff log use different identity columns")
    here = {_role(row) for row in rows if row["GONE_BY"] is None}
    if log is not None and here == set(listed):
        return log

    for row in rows:
        if row["GONE_BY"] is None and _role(row) not in listed:
            row["GONE_BY"] = date
    since = None if log is None else date
    # ``listed`` was built back to front so that a repeated coach keeps his first row
    rows += [{**record, "FIRST_SEEN": since} for role, record in reversed(listed.items()) if role not in here]
    asked = roster.get("parameters") or {}
    return {
        "resource": STAFF_LOG_ENDPOINT,
        "parameters": {key: asked.get(key) for key in ("TeamID", "Season")} if log is None else log["parameters"],
        "resultSets": [
            {"name": _TABLE, "headers": headers, "rowSet": [[row.get(header) for header in headers] for row in rows]}
        ],
    }


def staff_log_from_captures(captures: Iterable[tuple[str, Any]]) -> dict[str, Any] | None:
    """A team's staff log from its dated roster captures, for a season already under way.

    Args:
        captures: ``(date, commonteamroster payload)`` pairs in date order, e.g. the versions of
            one roster file in a raw store's git history.

    Returns:
        The log :func:`update_staff_log` would have kept, or None when no capture lists a coach.
    """
    log = None
    for date, roster in captures:
        log = update_staff_log(log, roster, date)
    return log
