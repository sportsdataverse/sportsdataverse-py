"""The possession chain of a stats.ncaa.org play-by-play page (bigballR ``all_functions.R:380-436``).

:func:`_stamp_possessions` numbers the possessions and names the team with the ball on arranged rows. The
``fix_technicals`` and ``fix_ft_trips`` corrections are described in ``mbb_ncaa_game_pbp``.
"""

from __future__ import annotations

import re
from typing import Any

from .mbb_ncaa_event_lineups import _SUB_TYPES
from .mbb_ncaa_pbp_order import _FG_TYPES, _FT_OF_RE

#: Technical / flagrant foul detector, run over the RAW ``event_description``.
#: bigballR's event vocabulary has no technical or flagrant type — the V2 map
#: folds ``"foul technical ..."`` / ``"foul personal flagrant ..."`` into the
#: generic ``"Commits Foul"`` (:3204) and V1 spells them out in the description
#: — so the raw text is the only signal either format preserves.
_BAD_FOUL_RE = re.compile(r"(?i)technical|flagrant")


def _is_bad_foul(row: dict[str, Any]) -> bool:
    """True when the event is a technical / flagrant foul (BUG-3 detector)."""
    desc = row.get("event_description")
    return desc is not None and _BAD_FOUL_RE.search(desc) is not None


def _is_bad_ft(row: dict[str, Any], bad_secs: set[int]) -> bool:
    """True for a free throw awarded by a technical / flagrant foul.

    A bad-foul FT is one sharing a clock reading with a technical / flagrant
    foul — the same "concurrent clump" grouping hoop-explorer uses
    (``mbb_ncaa_possessions.calculate_stats``). Such an FT neither ends nor
    transfers possession, so the chain must treat it as inert.
    """
    return row["event_type"] == "Free Throw" and row["game_seconds"] in bad_secs


#: The most seconds between two throws of one trip. A page may post the second late: numbered throws
#: can sit half a minute apart (the clock left running), and the number tells a new trip from the same one.
_TRIP_GAP, _NUMBERED_TRIP_GAP = 3, 30


def _trip_ends(prs: list[dict[str, Any]], bad_secs: set[int]) -> set[int]:
    """Indexes in ``prs`` (one period's rows) of the free throws that end a possession when made.

    A trip is one team's free throws within the gaps above, technical and flagrant ones left out. Where the
    page numbers them ("freethrow 1of2") a number seen again starts a new trip and the highest one ends
    it, since the page may list the second throw first; elsewhere the last one listed does. As in bigballR, a throw
    whose next play is a defensive rebound does not: the rebound ends the possession.
    """
    trips: list[list[tuple[int, int]]] = []  # each trip's (attempt number or 0, index)
    open_trip: dict[tuple[str | None, str | None], tuple[int, list[tuple[int, int]]]] = {}
    for j, r in enumerate(prs):
        if r["event_type"] != "Free Throw" or _is_bad_ft(r, bad_secs):
            continue
        label = _FT_OF_RE.search(r["event_description"] or "")
        key = (r["event_team"], label[2] if label else None)
        number = int(label[1]) if label else 0
        gap = _NUMBERED_TRIP_GAP if label else _TRIP_GAP
        last_sec, trip = open_trip.get(key, (None, []))
        if last_sec is None or r["game_seconds"] - last_sec > gap or (label and any(n == number for n, _ in trip)):
            trip = []
            trips.append(trip)
        trip.append((number, j))
        open_trip[key] = (r["game_seconds"], trip)
    ends: set[int] = set()
    for trip in trips:
        top = max(trip)[0]
        ends.update(j for n, j in (trip if top else trip[-1:]) if n == top)
    return {j for j in ends if _next_play(prs, j) != "Defensive Rebound"}


def _next_play(prs: list[dict[str, Any]], j: int) -> str | None:
    """The event type of the first row after ``j`` that is neither a substitution nor a timeout."""
    return next((r["event_type"] for r in prs[j + 1 :] if r["event_type"] not in (*_SUB_TYPES, "Timeout")), None)


def _stamp_possessions(
    rows: list[dict[str, Any]],
    home_team: str | None,
    away_team: str | None,
    *,
    fix_technicals: bool = True,
    fix_ft_trips: bool = True,
) -> None:
    """Stamp ``poss_num`` / ``poss_team`` onto arranged pbp rows, in place.

    bigballR's sequential possession chain (``all_functions.R:380-436``),
    reset per period: a defensive rebound, a turnover, a made FG (unless it's
    an and-1) or a made FT with nothing following it arms a switch, which
    takes effect at the next distinct clock reading; an event by the wrong
    team corrects the chain immediately.

    Args:
        rows: Arranged event rows (post assist-merge), each carrying
            ``period``, ``game_seconds``, ``event_team``, ``event_type``,
            ``event_result`` and ``event_description``. Mutated in place.
        home_team: Home team name, as it appears in ``event_team``.
        away_team: Away team name, as it appears in ``event_team``.
        fix_technicals: See :func:`~sportsdataverse.mbb.mbb_ncaa_game_pbp.parse_ncaa_bb_game_pbp`. True (default)
            makes technical / flagrant free throws inert; False reproduces
            bigballR, which has no technical / flagrant rules at all.
        fix_ft_trips: See :func:`~sportsdataverse.mbb.mbb_ncaa_game_pbp.parse_ncaa_bb_game_pbp`. True (default) ends a
            possession at the last made free throw of a trip; False reproduces
            bigballR, which looks only at the row after each made one.
    """
    poss_num = 0
    max_period = rows[-1]["period"] if rows else 0
    for i in range(1, max_period + 1):
        prs = [r for r in rows if r["period"] == i]
        if not prs:
            # ponytail: R's 1:max loop would error on an empty period table;
            # real pages carry rows in every period.
            continue
        # BUG-3 fix: clock readings carrying a technical/flagrant foul. Every
        # Free Throw at one of these readings is a bad-foul FT and is INERT for
        # the chain (see _BAD_FOUL_RE + the `fix_technicals` docs).
        bad_secs: set[int] = {r["game_seconds"] for r in prs if _is_bad_foul(r)} if fix_technicals else set()
        trip_ends = _trip_ends(prs, bad_secs) if fix_ft_trips else set()
        first_non_sub = next((r for r in prs if r["event_type"] not in _SUB_TYPES), None)
        poss_team = first_non_sub["event_team"] if first_non_sub is not None else None
        other_team = away_team if poss_team == home_team else home_team
        poss_switch = False
        poss_num += 1
        for j, r in enumerate(prs):
            team = r["event_team"]
            typ = r["event_type"]
            result = r["event_result"]
            seconds = r["game_seconds"]
            bad_ft = _is_bad_ft(r, bad_secs)
            swap = poss_switch and seconds != prs[max(j - 1, 0)]["game_seconds"]
            if swap:
                poss_num += 1
                poss_team, other_team = other_team, poss_team
                poss_switch = False
            # R precedence: (shot & wrong team) | (turnover & wrong team) (:410).
            # A bad-foul FT is shot by whoever was fouled, not by whoever has
            # the ball, so it must NOT trigger the corrective re-sync flip.
            if not bad_ft and ((result is not None and team != poss_team) or (typ == "Turnover" and poss_team != team)):
                poss_num += 1 - (1 if swap else 0)
                poss_team, other_team = other_team, poss_team
                poss_switch = False
            and_one = any(
                x["event_type"] == "Free Throw" and not _is_bad_ft(x, bad_secs)
                for x in prs
                if x["game_seconds"] == seconds
            )
            if fix_ft_trips:
                ends_trip = j in trip_ends
            else:
                nxt = prs[j + 1] if j + 1 < len(prs) else None
                ends_trip = nxt is None or not (
                    nxt["event_type"] == "Defensive Rebound"
                    or (nxt["event_type"] == "Free Throw" and not _is_bad_ft(nxt, bad_secs))
                )
            if (
                typ in ("Defensive Rebound", "Turnover")
                or (typ in _FG_TYPES and result == "made" and not and_one)
                # A made bad-foul FT does not end the possession (the ball goes
                # back to whoever had it) — hoop-explorer's `bad_fouls` term.
                or (typ == "Free Throw" and result == "made" and ends_trip and not bad_ft)
            ):
                poss_switch = True
            r["poss_num"] = poss_num
            r["poss_team"] = poss_team
