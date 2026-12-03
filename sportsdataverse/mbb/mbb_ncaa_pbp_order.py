"""Event-order repairs for ``parse_ncaa_bb_game_pbp(..., order_repairs=True)``.

The basketball pbp event-order policy's stats.ncaa.org rules, kept apart from the bigballR
port they adjust: a carried sort score for rows the page posts without one, and the named
in-tick repair R3 ``oreb_after_missed_last_ft``. Both run on the parser's row dicts.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Optional

import polars as pl

from .mbb_ncaa_event_lineups import _SUB_TYPES

#: The columns ``order_repairs=True`` appends to the contract frame.
_ORDER_COLUMNS: "dict[str, type[pl.DataType]]" = {"game_play_number": pl.Int64, "order_repair": pl.Utf8}

#: The field-goal event types (bigballR priority 4).
_FG_TYPES = frozenset({"Two Point Jumper", "Three Point Jumper", "Layup", "Dunk", "Tip In", "Hook"})

#: A stats.ncaa.org free-throw label that says which attempt of the trip it is ("freethrow 2of2").
_FT_OF_RE = re.compile(r"(?i)freethrow\s*(\d+)\s*of\s*(\d+)")


def _event_priority(event_type: Optional[str]) -> int:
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


def _carry_sort_scores(rows: "list[dict[str, Any]]") -> None:
    """Set each row's ``_sort_score``, in place on the rows in page order.

    A row without a score sorts on the last score posted before it on the page (the page is
    clock-ordered across seconds), instead of last within its tie as in bigballR. A scoreless
    assist instead takes the score of its own team's made field goal in the same second (the
    page may list the assist first), so the assist merge, which reads the row before the
    assist, still finds the basket. Only the sort key changes; every row keeps its null score.
    """
    last_hs = last_aw = 0
    for r in rows:
        last_hs = last_hs if r["home_score"] is None else r["home_score"]
        last_aw = last_aw if r["away_score"] is None else r["away_score"]
        r["_sort_score"] = (last_hs, last_aw)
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


def _is_missed_last_ft(row: "dict[str, Any]") -> bool:
    """A missed free throw labelled as the last of its trip (k of k)."""
    m = _FT_OF_RE.search(row["event_description"] or "")
    return row["event_type"] == "Free Throw" and row["event_result"] == "missed" and m is not None and m[1] == m[2]


def _score_key(row: "dict[str, Any]") -> "tuple[Any, Any]":
    """The score a row sorts on: the carried ``_sort_score`` when set, else the posted score."""
    return row.get("_sort_score") or (row["home_score"], row["away_score"])


def _oreb_after_missed_last_ft(rows: "list[dict[str, Any]]", is_bad_foul: "Callable[[dict[str, Any]], bool]") -> None:
    """Named repair R3 ``oreb_after_missed_last_ft``, in place on the sorted rows.

    bigballR's priority ranks an offensive rebound (3) ahead of every non-shot event (6),
    so at equal score the rebound of a missed last free throw sorts ahead of the trip
    (MBB 3953854: rebound, FT 1of2 made, FT 2of2 missed). Inside one (period, second)
    tick, an offensive rebound by the shooting team that sits before that team's missed
    last FT, sorts on the same score, and has no rebound after the FT in the tick moves to
    just after the FT. A tick with a technical or flagrant foul (``is_bad_foul``), or with a
    missed field goal by the shooting team (whose rebound it may be), is skipped. Only that row moves; its ``order_repair`` is set. Pages before 2019 carry no
    "NofM" label, so nothing fires on them. Idempotent: a moved rebound follows its FT,
    so the no-rebound-after condition no longer holds.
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
            k = next(n for n, r in enumerate(tick) if r is ft)
            if any("Rebound" in (r["event_type"] or "") for r in tick[k + 1 :]):
                continue
            # A missed field goal by the shooting team in the same second (a putback
            # fouled on the rebound) may own the offensive rebound: leave the tick alone.
            if any(
                r["event_type"] in _FG_TYPES and r["event_result"] == "missed" and r["event_team"] == ft["event_team"]
                for r in tick
            ):
                continue
            score = _score_key(ft)
            m = next(
                (
                    n
                    for n in range(k - 1, -1, -1)
                    if tick[n]["event_type"] == "Offensive Rebound"
                    and tick[n]["event_team"] == ft["event_team"]
                    and _score_key(tick[n]) == score
                ),
                None,
            )
            if m is None:
                continue
            reb = tick.pop(m)
            reb["order_repair"] = "oreb_after_missed_last_ft"
            tick.insert(k, reb)  # the pop moved the FT to k - 1, so k is just after it
        rows[start:end] = tick
        start = end


def _order_series(rows: "list[dict[str, Any]]") -> "list[pl.Series]":
    """The ``game_play_number`` (1..n in final order) and ``order_repair`` columns."""
    return [
        pl.Series("game_play_number", range(1, len(rows) + 1), dtype=pl.Int64),
        pl.Series("order_repair", [r.get("order_repair") for r in rows], dtype=pl.Utf8),
    ]


def _arrange(
    rows: "list[dict[str, Any]]", *, order_repairs: bool, is_bad_foul: "Callable[[dict[str, Any]], bool]"
) -> None:
    """bigballR's ``arrange`` (all_functions.R:348), in place: a stable sort on (period, second,
    score, priority) with NA scores last within ties; ``order_repairs`` sorts on the carried
    score instead and then applies R3."""
    if order_repairs:
        _carry_sort_scores(rows)

    def _sort_key(r: "dict[str, Any]") -> "tuple[Any, ...]":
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
