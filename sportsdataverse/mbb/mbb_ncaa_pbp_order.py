"""Event-order repairs for ``parse_ncaa_bb_game_pbp(..., order_repairs=True)``.

The basketball pbp event-order policy's stats.ncaa.org rules, kept apart from the bigballR
port they adjust: a carried sort score for rows the page posts without one, the named
in-tick repair R3 ``oreb_after_missed_last_ft``, the P6 running score, and the always-rebuilt
score with its flag, both summed along the published order. All run on the parser's row dicts.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable
from itertools import pairwise as _pairwise
from typing import Any

import polars as pl

from .mbb_ncaa_event_lineups import _SUB_TYPES

#: The columns ``order_repairs=True`` appends to the contract frame.
_ORDER_COLUMNS: dict[str, type[pl.DataType]] = {
    "game_play_number": pl.Int64,
    "order_repair": pl.Utf8,
    "home_running_score": pl.Int64,
    "away_running_score": pl.Int64,
    "score_source": pl.Utf8,
    "home_score_rebuilt": pl.Int64,
    "away_score_rebuilt": pl.Int64,
    "score_rebuilt_flag": pl.Boolean,
}

#: The field-goal event types (bigballR priority 4).
_FG_TYPES = frozenset({"Two Point Jumper", "Three Point Jumper", "Layup", "Dunk", "Tip In", "Hook"})

#: A stats.ncaa.org free-throw label that says which attempt of the trip it is ("freethrow 2of2").
_FT_OF_RE = re.compile(r"(?i)freethrow\s*(\d+)\s*of\s*(\d+)")


def _event_priority(event_type: str | None) -> int:
    """all_functions.R:324-341 — within-second ordering priority."""
    if event_type == "won Jumpball":
        return 1
    if event_type == "lost Jumpball":
        return 2
    if event_type == "Offensive Rebound":
        return 3
    if event_type in _FG_TYPES:
        return 4
    if event_type == "Assist":
        return 5
    if event_type == "Turnover":
        return 6
    if event_type == "Steal":
        return 7
    if event_type not in _SUB_TYPES:
        return 6
    return 7


def _carry_sort_scores(rows: list[dict[str, Any]]) -> None:
    """Set each row's ``_sort_score``, in place on the rows in page order.

    A row without a score sorts on the last score posted before it on the page (the page is
    clock-ordered across seconds), instead of last within its tie as in bigballR; a scoreless
    substitution keeps the bigballR slot. A scoreless assist instead takes the score of its
    own team's made field goal in the same second (the page may list the assist first), so
    the assist merge, which reads the row before the assist, still finds the basket. Only the
    sort key changes; every row keeps its null score.
    """
    last_hs = last_aw = 0
    for r in rows:
        last_hs = last_hs if r["home_score"] is None else r["home_score"]
        last_aw = last_aw if r["away_score"] is None else r["away_score"]
        # A scoreless substitution keeps bigballR's slot (last in its second): page order
        # inside a second is not game order, and carrying a score into a sub group splits it.
        scoreless_sub = r["event_type"] in _SUB_TYPES and r["home_score"] is None
        r["_sort_score"] = (None, None) if scoreless_sub else (last_hs, last_aw)
    for i, r in enumerate(rows):
        if r["event_type"] != "Assist" or r["home_score"] is not None:
            continue
        shots = [
            (abs(j - i), s)
            for j, s in enumerate(rows)
            if s["event_type"] in _FG_TYPES
            and s["event_result"] == "made"
            and s["event_team"] == r["event_team"]
            and (s["period"], s["game_seconds"]) == (r["period"], r["game_seconds"])
            and s["home_score"] is not None
        ]
        if shots:
            r["_sort_score"] = min(shots, key=lambda t: t[0])[1]["_sort_score"]


#: The most seconds between an assist and its basket when other rows separate them (few real pairs sit further apart).
_ASSIST_WINDOW = 10


def _credit_assist(target: dict[str, Any], assist: dict[str, Any]) -> None:
    """Name the passer on ``target``, in place."""
    target["player_2"] = assist["player_1"]
    target["event_description"] = f"{target['event_description']} - {assist['event_description']}"


def _is_own_basket(row: dict[str, Any], assist: dict[str, Any]) -> bool:
    """A made field goal by the assist's team in the assist's period."""
    made = row["event_type"] in _FG_TYPES and row["event_result"] == "made"
    return made and (row["period"], row["event_team"]) == (assist["period"], assist["event_team"])


def _own_row_before(rows: list[dict[str, Any]], i: int) -> dict[str, Any] | None:
    """The nearest row before assist ``i``, in its period, by its own team, that is no made shot and has no second player."""
    assist = rows[i]
    for j in range(i - 1, -1, -1):
        r = rows[j]
        if r["period"] != assist["period"]:
            break
        own = r["event_team"] == assist["event_team"] and r["event_type"] not in (None, "Assist")
        if own and r["player_2"] is None and r["event_result"] != "made":
            return r
    return None


def _merge_assists(rows: list[dict[str, Any]], *, fix_assists: bool) -> None:
    """Fold each ``Assist`` row into the basket it set up, in place on the arranged rows.

    bigballR (all_functions.R:353-362) gives an assist to the row before it, whatever that row is. In
    up to 0.7% of a season's assists (most on 2009-10 to 2018-19 pages) that is the
    other team's play, or not a made shot. With ``fix_assists`` an assist whose row before is not its
    own team's basket goes to that team's nearest basket within ``_ASSIST_WINDOW`` seconds that has no
    assister yet and was not made by the passer. With no such basket on the page it goes to the team's
    nearest earlier row that is not a made shot, so the passer keeps the assist in the box score and no
    basket is marked assisted by mistake; with no such row either, it is dropped.
    """
    pairs = _pairwise(rows)
    if not fix_assists:
        for row, nxt in pairs:
            if nxt["event_type"] == "Assist":
                _credit_assist(row, nxt)
        return
    unplaced = []
    for i, (row, nxt) in enumerate(pairs, start=1):
        if nxt["event_type"] == "Assist":
            if _is_own_basket(row, nxt):
                _credit_assist(row, nxt)
            else:
                unplaced.append(i)
    for i in unplaced:
        assist = rows[i]
        near = [
            (abs(r["game_seconds"] - assist["game_seconds"]), abs(j - i), j)
            for j, r in enumerate(rows)
            if _is_own_basket(r, assist)
            and r["player_2"] is None
            and r["player_1"] != assist["player_1"]
            and abs(r["game_seconds"] - assist["game_seconds"]) <= _ASSIST_WINDOW
        ]
        if near:
            _credit_assist(rows[min(near)[2]], assist)
            continue
        fallback = _own_row_before(rows, i)
        if fallback is not None:
            _credit_assist(fallback, assist)


def _is_missed_last_ft(row: dict[str, Any]) -> bool:
    """A missed free throw labeled as the last of its trip (k of k)."""
    m = _FT_OF_RE.search(row["event_description"] or "")
    return row["event_type"] == "Free Throw" and row["event_result"] == "missed" and m is not None and m[1] == m[2]


def _score_key(row: dict[str, Any]) -> tuple[Any, Any]:
    """The score a row sorts on: the carried ``_sort_score`` when set, else the posted score."""
    return row.get("_sort_score") or (row["home_score"], row["away_score"])


def _preceding_rebound(tick: list[dict[str, Any]], k: int, team: Any, score: tuple[Any, Any]) -> int | None:
    """Search backwards only as far as this team's preceding free-throw trip."""
    lo = k  # the trip: this team's contiguous FTs at this score (a page may list 2of2 first)
    while lo > 0 and _trip_ft(tick[lo - 1], team, score):
        lo -= 1
    for n in range(lo - 1, -1, -1):
        r = tick[n]
        if r["event_type"] == "Free Throw" and r["event_team"] == team:
            break  # an earlier trip: its rebound is not this one's
        if r["event_type"] == "Offensive Rebound" and r["event_team"] == team and _score_key(r) == score:
            return None if r.get("order_repair") else n
    return None


def _oreb_after_missed_last_ft(rows: list[dict[str, Any]], is_bad_foul: Callable[[dict[str, Any]], bool]) -> None:
    """Named repair R3 ``oreb_after_missed_last_ft``, in place on the sorted rows.

    bigballR's priority ranks an offensive rebound (3) ahead of every non-shot event (6),
    so at equal score the rebound of a missed last free throw sorts ahead of the trip
    (MBB 3953854: rebound, FT 1of2 made, FT 2of2 missed). Inside one (period, second)
    tick, an offensive rebound by the shooting team that sits before that team's missed
    last FT, sorts on the same score, and has no rebound after the FT in the tick moves to
    just after the trip's last FT. Skipped: a tick with a technical or flagrant foul
    (``is_bad_foul``); a shooting team with a miss the rebound may belong to instead
    (``_owns_its_rebound``); a rebound behind an earlier trip of the same team, or one
    already moved. Only that row moves; its ``order_repair`` is set. Pages before 2019
    carry no "NofM" label, so nothing fires on them. Idempotent: a moved rebound follows
    its FT, so the no-rebound-after condition no longer holds.
    """
    start = 0
    while start < len(rows):
        tick_of = (rows[start]["period"], rows[start]["game_seconds"])
        end = start
        while end < len(rows) and (rows[end]["period"], rows[end]["game_seconds"]) == tick_of:
            end += 1
        tick = rows[start:end]
        # A technical / flagrant FT is a dead ball with nothing to rebound, so in its
        # second an earlier offensive rebound may be genuine: leave such ticks alone.
        fts = [] if any(is_bad_foul(r) for r in tick) else [r for r in tick if _is_missed_last_ft(r)]
        for ft in fts:
            team, score = ft["event_team"], _score_key(ft)
            if _owns_its_rebound(rows, start, tick, team):
                continue
            k = next(n for n, r in enumerate(tick) if r is ft)
            if any("Rebound" in (r["event_type"] or "") for r in tick[k + 1 :]):
                continue
            m = _preceding_rebound(tick, k, team, score)
            if m is None:
                continue
            reb = tick.pop(m)
            reb["order_repair"] = "oreb_after_missed_last_ft"
            hi = k - 1  # the pop shifted the trip left by one
            while hi + 1 < len(tick) and _trip_ft(tick[hi + 1], team, score):
                hi += 1
            tick.insert(hi + 1, reb)
        rows[start:end] = tick
        start = end


def _trip_ft(row: dict[str, Any], team: Any, score: tuple[Any, Any]) -> bool:
    """A free throw by ``team`` sorting on ``score``: one attempt of the trip R3 is looking at."""
    return row["event_type"] == "Free Throw" and row["event_team"] == team and _score_key(row) == score


def _owns_its_rebound(rows: list[dict[str, Any]], start: int, tick: list[dict[str, Any]], team: str | None) -> bool:
    """Whether ``team`` has a miss that an offensive rebound in ``tick`` may belong to instead.

    That is a missed field goal by ``team`` inside the tick (a putback fouled on the rebound),
    or ``team``'s last miss before the tick in its period when no rebound follows it.
    """
    if any(r["event_type"] in _FG_TYPES and r["event_result"] == "missed" and r["event_team"] == team for r in tick):
        return True
    period = tick[0]["period"]
    for r in reversed(rows[:start]):
        if r["period"] != period:
            return False
        if "Rebound" in (r["event_type"] or ""):
            return False
        if r["event_result"] == "missed" and (r["event_type"] in _FG_TYPES or _is_missed_last_ft(r)):
            previous_team: str | None = r["event_team"]
            return previous_team == team
    return False


def _line_score_final(meta_rows: list[list[str]]) -> tuple[int, int] | None:
    """The line score's ``(home, away)`` game totals: its away row, then its home row, each ending in
    the total; None when the line score cannot be read."""
    try:
        return int(meta_rows[1][-1]), int(meta_rows[0][-1])
    except (IndexError, ValueError):
        return None


def _rebuilt_score(rows: list[dict[str, Any]], home: str, away: str) -> list[tuple[int, int]]:
    """The made shots' points summed per team along the published order: a running ``(home, away)``
    score that never falls, whatever the page posts. An own goal is two for the other team."""
    hs = aw = 0
    rebuilt = []
    for r in rows:
        if r["event_result"] == "made" and r["shot_value"]:
            if r["event_team"] == home:
                hs += r["shot_value"]
            elif r["event_team"] == away:
                aw += r["shot_value"]
        elif (r.get("event_type") or "").startswith("Wrong Basket"):
            if r["event_team"] == home:
                aw += 2
            elif r["event_team"] == away:
                hs += 2
        rebuilt.append((hs, aw))
    return rebuilt


def _orient_scores(rows: list[dict[str, Any]], home: str, away: str, shot_values: dict[str, int]) -> None:
    """Put each posted ``home_score``/``away_score`` on its own team, in place, before the rows are sorted.

    The parser reads a Score cell away-first, as bigballR does. Of 199,209 released games (2009-10 to December 2026),
    1,196 are written otherwise, nearly all of them at neutral sites: 1,106 since 2018-19 are home-first on every
    row (1613299, 6639989), 74 are home-first on the made shots alone (1717225) and 16 on the other rows alone
    (859305). So the made shots and the other rows are judged apart: a group is swapped when that brings it closer
    to the score the made shots add up to (``_rebuilt_score``, by clock). A page with no parsed shot rebuilds to
    0-0, where neither order is closer.

    The order of the rows within one second isn't known yet, so a row votes only where that can't matter: a made
    shot alone in its second, or another row in a second without one. Letting every row vote gives the same answer
    on all of those games; this keeps a page with a handful of plays right too.

    It runs before ``_arrange``, which breaks ties within a second on the posted pair: on a page that mixes the two
    orders, fouls and free throws of the same second were sorted wrong too.
    """
    clock = sorted(rows, key=lambda r: (r["period"], r["game_seconds"]))
    valued = [{**r, "shot_value": shot_values.get(r["event_type"])} for r in clock]
    pairs = list(zip(clock, _rebuilt_score(valued, home, away), strict=True))
    shots = Counter((r["period"], r["game_seconds"]) for r in clock if r["event_result"] == "made")
    for made in (True, False):
        group = [
            (r, score)
            for r, score in pairs
            if (r["event_result"] == "made") == made and r["home_score"] is not None and r["away_score"] is not None
        ]
        votes = [(r, score) for r, score in group if shots[(r["period"], r["game_seconds"])] == made]
        as_read = sum(abs(r["home_score"] - h) + abs(r["away_score"] - a) for r, (h, a) in votes)
        swapped = sum(abs(r["away_score"] - h) + abs(r["home_score"] - a) for r, (h, a) in votes)
        if swapped < as_read:
            for r, _ in group:
                r["home_score"], r["away_score"] = r["away_score"], r["home_score"]


def _posted_score(rows: list[dict[str, Any]], home: str, away: str) -> list[tuple[int, int]]:
    """The page's own posted ``(home, away)`` score per row, the last one posted carried onto a row
    without one, 0-0 before the first, and oriented by the made shots.

    ``_orient_scores`` has already put home-first pages (1613299, 6639989) right; with
    ``fix_score_order=False`` they arrive swapped, so when more made shots raise the other team's posted
    number than their own the pair is swapped here; a tie (no evidence) keeps it.
    """
    hs = aw = agree = swapped = 0
    posted = []
    for r in rows:
        ph, pa = hs, aw
        hs = hs if r["home_score"] is None else r["home_score"]
        aw = aw if r["away_score"] is None else r["away_score"]
        if r["event_result"] == "made" and r["shot_value"] and r["event_team"] in (home, away):
            own, other = (hs - ph, aw - pa) if r["event_team"] == home else (aw - pa, hs - ph)
            agree += own > 0
            swapped += other > 0
        posted.append((hs, aw))
    if swapped > agree:
        posted = [(a, h) for h, a in posted]
    return posted


def _running_score(
    rows: list[dict[str, Any]], home: str, away: str, final: tuple[int, int] | None
) -> tuple[list[tuple[int, int]], str]:
    """Policy P6: the running ``(home, away)`` score per row of the published order, and its source.

    The rebuilt score (``_rebuilt_score``) is kept (``"rebuilt"``) only when its last row reproduces
    ``final``, the line score's totals; otherwise each row carries the posted score
    (``_posted_score``, ``"ncaa"``). A line score that cannot be read (``final`` None) always gives
    ``"ncaa"``. Either way the posted ``home_score``/``away_score`` keep the page's numbers.
    """
    rebuilt = _rebuilt_score(rows, home, away)
    if _p6_source(rows, rebuilt, final) == "rebuilt":
        return rebuilt, "rebuilt"
    return _posted_score(rows, home, away), "ncaa"


def _p6_source(rows: list[dict[str, Any]], rebuilt: list[tuple[int, int]], final: tuple[int, int] | None) -> str:
    """``"rebuilt"`` when the rebuild reaches ``final`` on a page that parses a shot, else ``"ncaa"``
    (a page with no parsed shot and a 0-0 line score would otherwise "reach" it at 0-0)."""
    shots = any(r["shot_value"] is not None for r in rows)
    return "rebuilt" if shots and rebuilt and rebuilt[-1] == final else "ncaa"


def _order_series(rows: list[dict[str, Any]], home: str, away: str, final: tuple[int, int] | None) -> list[pl.Series]:
    """The ``game_play_number`` (1..n in final order), ``order_repair``, P6 running-score and
    rebuilt-score columns.

    ``home_score_rebuilt``/``away_score_rebuilt`` are the rebuilt score on every game, whether or not it
    reproduces the line score, so they never dip (ACC-2026-0129: the 3,486 released games whose posted score
    dips). They are not reconciled to the line score: a made shot whose event type has no
    ``_SHOT_VALUES`` entry is not counted, and an extra or missing scoring row carries through (239546
    rebuilds to 107-73 against a 103-71 line score). ``score_source`` is the game-level signal:
    ``"rebuilt"`` exactly when the rebuilt final equals the line score. ``score_rebuilt_flag`` marks the
    rows where the rebuilt pair differs from the posted score as ``_posted_score`` reads it; that is a
    score error on the page or a same-second ordering difference (a row sorted ahead of the basket its
    posted score already counts; 3 of 239656's 7 flagged rows). All three are null on a page that
    parses no shot (no row carries a ``shot_value``), where a rebuild would be 0-0 throughout, and
    ``score_source`` is then ``"ncaa"``. A page where only some shots parse gets a small non-null
    rebuilt score that misses the line score: ``score_source`` ``"ncaa"`` and flags on most rows.
    """
    rebuilt, posted = _rebuilt_score(rows, home, away), _posted_score(rows, home, away)
    source = _p6_source(rows, rebuilt, final)
    score = rebuilt if source == "rebuilt" else posted
    shown: list[tuple[int | None, int | None]] = [(None, None)] * len(rows)
    flag: list[bool | None] = [None] * len(rows)
    if any(r["shot_value"] is not None for r in rows):
        shown = list(rebuilt)
        flag = [rb != po for rb, po in zip(rebuilt, posted, strict=True)]
    return [
        pl.Series("game_play_number", range(1, len(rows) + 1), dtype=pl.Int64),
        pl.Series("order_repair", [r.get("order_repair") for r in rows], dtype=pl.Utf8),
        pl.Series("home_running_score", [s[0] for s in score], dtype=pl.Int64),
        pl.Series("away_running_score", [s[1] for s in score], dtype=pl.Int64),
        pl.Series("score_source", [source] * len(rows), dtype=pl.Utf8),
        pl.Series("home_score_rebuilt", [s[0] for s in shown], dtype=pl.Int64),
        pl.Series("away_score_rebuilt", [s[1] for s in shown], dtype=pl.Int64),
        pl.Series("score_rebuilt_flag", flag, dtype=pl.Boolean),
    ]


def _arrange(rows: list[dict[str, Any]], *, order_repairs: bool, is_bad_foul: Callable[[dict[str, Any]], bool]) -> None:
    """bigballR's ``arrange`` (all_functions.R:348), in place: a stable sort on (period, second,
    score, priority) with NA scores last within ties; ``order_repairs`` sorts on the carried
    score instead and then applies R3."""
    if order_repairs:
        _carry_sort_scores(rows)

    def _sort_key(r: dict[str, Any]) -> tuple[Any, ...]:
        hs, aw = r["_sort_score"] if order_repairs else (r["home_score"], r["away_score"])
        return (
            r["period"],
            r["game_seconds"],
            hs is None,
            0 if hs is None else hs,
            aw is None,
            0 if aw is None else aw,
            r["priority"],
        )

    rows.sort(key=_sort_key)
    if order_repairs:
        _oreb_after_missed_last_ft(rows, is_bad_foul)
