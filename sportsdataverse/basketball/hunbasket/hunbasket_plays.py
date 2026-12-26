"""What the Hungarian play-by-play leaves to work out: true periods and clocks, player ids and where shots belong.

Everything here takes the rows :mod:`hunbasket_parsers` read off a page; nothing here reads a page.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from itertools import combinations
from typing import Any

Row = dict[str, Any]

#: The id the site gives a player it does not know: the side and a number of that one game (``SPIh3``, ``SPIv-4``).
_STAND_IN = re.compile(r"SPI[hv]-?\d+")


def _start(period: int) -> int:
    """The second of the game at which a period starts: 10-minute quarters, 5-minute overtimes."""
    return 600 * (period - 1) if period <= 5 else 2400 + 300 * (period - 5)


def _period_at(second: int) -> int:
    """The period a second of the game is in; the second between two periods is the end of the first."""
    period = 1
    while second > _start(period + 1):
        period += 1
    return period


def _by_period(plays: Sequence[Row]) -> dict[tuple[Any, str], int]:
    points: dict[tuple[Any, str], int] = {}
    for p in plays:
        if p["points"]:
            points[p["period"], p["side"]] = points.get((p["period"], p["side"]), 0) + p["points"]
    return points


def _set_time(plays: list[Row], quarters: Sequence[tuple[int, int]]) -> list[int]:
    """Set ``period`` and the clock of every play; return the periods whose points are not the page's own.

    Two things go wrong with the printed clock. When the scorer's table misses the end of a period the clock runs on,
    and every later period is printed one too low: ``Q2 / 14:00`` is the fourth minute of the third quarter. And a play
    typed in late can carry a clock near the full hour (``Q3 / 44:21``), counted back from the start of the period in
    most games (minute 5 of the first quarter), but not in all: its period is set only when the period scores tell.
    """
    clocks = [(p["site_period"], p.pop("site_clock")) for p in plays]

    def put(p: Row, period: int | None, second: int | None) -> None:
        gone = second - _start(period) if second is not None and period else None
        p["period"], p["seconds_elapsed"] = period, gone
        p["clock"] = f"{gone // 60:02d}:{gone % 60:02d}" if gone is not None else None
        p["seconds_left"] = _start(period + 1) - _start(period) - gone if gone is not None and period else None

    late: list[tuple[Row, int, int]] = []
    opened = False
    for i, (p, (printed, gone)) in enumerate(zip(plays, clocks, strict=True)):
        second = _start(printed) + gone
        if gone > 1200:
            late.append((p, printed, second - 3600))
            put(p, None, None)
            continue
        period = _period_at(second) if gone else printed
        # at 10:00 of a clock that runs on, the substitutions are the start of the next period
        ahead = next(((q, g) for q, g in clocks[i + 1 :] if q != printed or gone != g <= 1200), (0, 0))
        runs_on = second == _start(period + 1) and ahead[0] == printed and ahead[1] > gone
        opened = runs_on and (opened or p["event_type"] == "substitution")
        put(p, period + opened, second)

    want = {(n, side): v for n, q in enumerate(quarters, 1) for side, v in zip(("home", "away"), q, strict=True) if v}
    if late:
        fits = []
        for back in (True, False):
            for p, printed, second in late:
                p["period"] = (_period_at(second) if second >= 0 else None) if back else printed
            fits.append(_by_period(plays) == want)
        for p, printed, second in late:
            if fits == [True, False] and second >= 0:
                put(p, _period_at(second), second)
            else:  # no true clock, and a period only when the scores settle it
                put(p, printed if fits == [False, True] else None, None)
    got = _by_period(plays)
    return sorted({k[0] for k in {*got, *want} if got.get(k) != want.get(k) and k[0]})


def _words(name: str | None) -> frozenset:
    plain = "".join(c for c in unicodedata.normalize("NFKD", name or "") if not unicodedata.combining(c))
    return frozenset(re.findall(r"\w+", plain.casefold()))


def _own_ids(plays: Sequence[Row], box: Sequence[Row]) -> None:
    """Give a player the plays name by another id the id of the box score: same club and shirt number, or same name."""
    seen: dict[tuple[str, str], tuple[set, set]] = {}
    for p in plays:
        if p["player_id"]:
            jerseys, names = seen.setdefault((p["side"], p["player_id"]), (set(), set()))
            jerseys.add(p["jersey"])
            names.update(_words(p["player_name"]))
    own: dict[tuple[str, str], str | None] = {}
    for (side, player_id), (jerseys, names) in seen.items():
        club = [(b["player_id"], b["jersey"], _words(b["player_name"])) for b in box if b["side"] == side]
        if any(player_id == b[0] for b in club):
            continue
        fit = [b[0] for b in club if b[0] and b[1] and b[1] in jerseys and b[2] & names]
        if len(fit) != 1:
            fit = [b[0] for b in club if b[0] and names and b[2] and (names <= b[2] or b[2] <= names)]
        own[side, player_id] = fit[0] if len(fit) == 1 else None if _STAND_IN.fullmatch(player_id) else player_id
    for p in plays:
        p["player_id"] = own.get((p["side"], p["player_id"]), p["player_id"])


def _same_period(play: Row, shot: Row) -> bool:
    """The chart files a shot under the printed period, or the next one at the buzzer, and every overtime under 5."""
    ok = {play["site_period"], play["period"] or play["site_period"]}
    if not play["seconds_elapsed"]:  # at 00:00, typed in late with an impossible clock, or in a period that is unsure
        ok.add(play["site_period"] - 1)
    if play["period"] is None:
        ok.add(play["site_period"] + 1)
    if play["seconds_left"] == 0 or play["seconds_elapsed"] == 600:
        ok |= {n + 1 for n in ok}
    return str(shot.get("period")) in {str(min(n, 5)) for n in ok}


def _lay(plays: Sequence[Row], shots: Sequence[Row]) -> list[dict[int, Row]]:
    """Every way to lay ``shots`` on ``plays`` in order (``play_no`` -> shot) that leaves out nothing but dunks."""
    dunks = [p["play_no"] for p in plays if p["shot_type"] == "dunk"]
    spare = len(plays) - len(shots)
    ways = []
    for out in combinations(dunks, spare) if 0 <= spare <= len(dunks) else ():
        kept = [p for p in plays if p["play_no"] not in out]
        if all(_same_period(p, shot) for p, shot in zip(kept, shots, strict=True)):
            ways.append({p["play_no"]: shot for p, shot in zip(kept, shots, strict=True)})
    return ways


def _by_shooter(rows: Sequence[Row], who: str, made: str) -> dict[Any, tuple[list[Row], list[Row]]]:
    """``rows`` by the shooter in ``who``: the missed ones, then the ones whose ``made`` is true."""
    out: dict[Any, tuple[list[Row], list[Row]]] = {}
    for row in rows:
        out.setdefault(row.get(who), ([], []))[bool(row.get(made))].append(row)
    return out


def _place_club(tries: Sequence[Row], chart: Sequence[Row]) -> dict[int, Row] | None:
    """:func:`_place` for the attempts and chart shots of one club."""
    spots: dict[int, Row] = {}
    plays, shots = _by_shooter(tries, "site_player_id", "made"), _by_shooter(chart, "playercode", "is_successfull")
    free = [who for who in plays if who not in shots]
    used = set()
    for who, theirs in shots.items():
        fit = [who] if who in plays else [f for f in free if all(map(_lay, plays[f], theirs))]
        if len(fit) != 1 or fit[0] in used:
            return None
        used.add(fit[0])
        for mine, their in zip(plays[fit[0]], theirs, strict=True):
            ways = _lay(mine, their)
            if not ways:
                return None
            # a chart with some of a player's dunks can fit in two ways; only what all ways share is placed
            spots.update({n: shot for n, shot in ways[0].items() if all(w.get(n) is shot for w in ways)})
    left = (p for who in plays if who not in used for part in plays[who] for p in part)
    return None if any(p["shot_type"] != "dunk" for p in left) else spots


def _place(tries: Sequence[Row], chart: Sequence[Row]) -> dict[int, Row] | None:
    """``play_no`` -> the chart's shot, or None when the chart is not of these attempts.

    Shots are matched player by player, made and missed apart. A chart id the plays do not know stands for the one
    player of the club who has no chart shots yet and whose attempts it fits.
    """
    spots: dict[int, Row] = {}
    for side, site_side in (("home", "1"), ("away", "0")):
        club = _place_club(
            [p for p in tries if p["side"] == side], [s for s in chart if str(s.get("side")) == site_side]
        )
        if club is None:
            return None
        spots.update(club)
    return spots if all(str(shot.get("side")) in ("0", "1") for shot in chart) else None
