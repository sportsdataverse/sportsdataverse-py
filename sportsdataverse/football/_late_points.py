"""Give a touchdown the try points ESPN booked on a later row."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

#: Rows without a score of their own: the board can only move here because an earlier play earned it.
_STOPPAGE = re.compile(r"(?i)timeout|warning|^end\b|^penalty$")
#: The row after the touchdown accounts for the points itself.
_OWN_POINTS = re.compile(
    r"(?i)extra ?point|two[- ]point|2 ?-?(?:pt|point)|conversion|\bPAT\b|touchdown|field goal (?:is )?good|safety"
)
#: A touchdown whose text tells its try, made or not, already says what it is worth.
_TRY_TOLD = re.compile(
    r"(?i)extra point|two[- ]point|2[- ]?(?:pt|point)|conversion|\bPAT\b|\bkick\b|attempt|no good|failed|blocked\)|(?:pass|run|rush)\)"
)
#: College rows are still typed "Rush" or "Pass" when the scores are repaired; the text names the touchdown.
_TOUCHDOWN = re.compile(r"(?i)touchdown|\bfor a TD\b")


def _settle_late_try_points(
    home: list[int | None],
    away: list[int | None],
    kinds: Sequence[str | None],
    texts: Sequence[str | None],
    scoring: Sequence[bool | None],
    periods: Sequence[Any],
) -> None:
    """Move the points of an untold try from the next live row onto the touchdown, in place.

    ESPN's 2005 to 2013 feeds often book six points on a touchdown and the kick's one on the kickoff or
    snap after it, so the touchdown ended a point short and a run was credited with one (NFL 2510020030584,
    a pick-six; 258 touchdowns in both leagues). Only the first live row after the touchdown counts, it must
    be no score or try itself (a two-point try can be an unnamed scoring row, 2509180263362), the other team's score must stand still, and the rest of the game must keep
    the points. A touchdown that tells its try, or is followed by one, is left alone.

    Args:
        home: Home running score per row, already repaired; changed in place.
        away: Away running score per row, already repaired; changed in place.
        kinds: ``type.text`` per row.
        texts: ``text`` per row.
        scoring: ESPN's ``scoringPlay`` per row.
        periods: Period number per row.

    Example:
        A pick-six whose kick sits on the next run::

            home = [0, 6, 7, 7]
            _settle_late_try_points(home, [0] * 4, ["Pass", "Interception Return Touchdown", "Rush", "Pass"],
                                   ["", "for 88 yards, TOUCHDOWN.", "", ""], [False, True, False, False], [1] * 4)
            print(home)  # [0, 7, 7, 7]
    """
    size = len(kinds)
    for i in range(size):
        kind, text = kinds[i] or "", texts[i] or ""
        if not _TOUCHDOWN.search(f"{kind} {text}") or _TRY_TOLD.search(text):
            continue
        j = i + 1
        while j < size and _STOPPAGE.search(kinds[j] or "") and (home[j], away[j]) == (home[i], away[i]):
            j += 1
        if j >= size or (periods[i] or 0) > 4 or periods[j] is None or periods[j] > 4:
            continue
        if scoring[j] or _OWN_POINTS.search(f"{kinds[j] or ''} {texts[j] or ''}"):
            continue
        for scores, other in ((home, away), (away, home)):
            before, after, late = (scores[i - 1] if i else 0), scores[i], scores[j]
            if before is None or after is None or late is None or after - before != 6 or late - after not in (1, 2):
                continue
            still = other[i] is not None and other[i] == (other[i - 1] if i else 0) and other[j] == other[i]
            if still and all(x is None or x >= late for x in scores[j:]):
                scores[i:j] = [late] * (j - i)
