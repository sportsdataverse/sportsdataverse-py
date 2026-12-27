"""Where a drive starts, read off its plays the way ESPN states it (private).

ESPN lists a kickoff as the first play of the drive it opens, and gives that drive the spot the
offense took over at, not the spot the ball was teed up on. An adapter that builds ESPN-shaped
drives from another feed has to do the same: taking the first play's own start says every drive
after a score began on the kicking team's 35.

That is ESPN's own rule: on its committed 2024 to 2026 NFL summaries 280 of 284 such drives start where the
kick ended, and most college ones do. Its older feeds state a kick's end poorly, so nothing here is held to
them. Where two kickoffs open a drive (an offside or an out-of-bounds kick taken again), the last one counts.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

#: Rows that can sit before a kickoff without being the drive's first snap.
_BEFORE_KICKOFF = ("Timeout", "Official Timeout", "Two-minute warning", "Penalty", "End ")

#: A kickoff told in words. Feeds type one by what became of it ("Fumble Recovery (Opponent)", "Penalty").
_KICKOFF_TEXT_RE = re.compile(r"(?i)\bkickoff (?:for )?\d|\bkicks\b[^.]*\bfrom\b")


def _label(play: Mapping[str, Any]) -> str:
    return str((play.get("type") or {}).get("text") or "")


def _is_kickoff(play: Mapping[str, Any]) -> bool:
    if _label(play).startswith("Kickoff"):
        return True
    return not (play.get("start") or {}).get("down") and bool(_KICKOFF_TEXT_RE.search(str(play.get("text") or "")))


def _opening_kickoff(plays: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    """The kickoff that opens the drive (the last one, when the kick was taken again), or ``None``."""
    kickoff = None
    for play in plays:
        if _is_kickoff(play):
            kickoff = play
        elif not _label(play).startswith(_BEFORE_KICKOFF):
            break
    return kickoff


def _drive_start(plays: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
    """The game state the drive starts from: its opening kickoff's ``end``, else its first play's ``start``."""
    if not plays:
        return {}
    end = (_opening_kickoff(plays) or {}).get("end") or {}
    if end.get("yardLine") is not None:
        return end
    return plays[0].get("start") or {}


def _drive_start_yard_line(plays: Sequence[Mapping[str, Any]]) -> int | None:
    """``drive.start.yardLine``: ESPN's absolute yard line (0 to 100) the offense took over at."""
    return _drive_start(plays).get("yardLine")
