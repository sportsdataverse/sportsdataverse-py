"""NCAA stats.ncaa.org play-by-play scraper — bigballR ``scrape_game`` port.

Faithful polars port of bigballR's keystone scraper + lineup engine:

* ``scrape_game``      — ``bigballR/R/all_functions.R:51-1090``
* ``convert_events``   — ``bigballR/R/all_functions.R:3179-3238``
* ``get_play_by_play`` — ``bigballR/R/all_functions.R:1857-1897``

The core is generalized over a ``period_model`` knob —
``(n_regulation_periods, regulation_period_seconds, overtime_period_seconds)``
— so the same engine serves MBB halves ``(2, 1200, 300)`` and the WBB era
model from ``wbb_period_model(season)`` (bigballR/wbigballR hardcode the MBB halves math; see
``dev/bigballr_port/spec_wbigballr_divergence.md`` §3).

Deliberate R-faithful quirks are marked with ``ponytail:`` comments citing the
R line they reproduce; the 11 fork-skew fixes from the divergence spec are
adopted (the bigballR side already carries all that apply here).

**Technical / flagrant fouls (``fix_technicals``, default True).** The R chain
has no technical or flagrant rules, so a made technical free throw flips
``poss_team`` — a possession change that never happened
(``dev/bigballr_port/possession_engine_reconciliation.md`` BUG-3). The fix
ports the semantics of hoop-explorer's ``bad_fouls`` /
``offsetting_tech_or_flagrant`` (``mbb_ncaa_possessions.calculate_stats``):
free throws sharing a clock reading with a technical / flagrant foul are inert
— no switch, no corrective flip, no and-1 — which also nets offsetting double
technicals to zero. Pass ``fix_technicals=False`` for faithful R output (the
parity tests do).

**This rule is UN-ADJUDICATED.** Two committed fixtures do exercise it (1613299
carries a coach technical, 6479639 a flagrant — 2 and 1 phantom possessions
respectively), but their R oracle encodes the BUGGY chain, so no oracle can
score the fixed output: there is no ground truth for the correct behavior. The
rule is a code-read port of hoop-explorer's, pinned by constructed sequences in
``tests/mbb/test_mbb_ncaa_technical_possessions.py``. Re-validate it against a
refereed capture when one exists.

Dropping a phantom possession also drops a possession BOUNDARY, so the lineup
walk-forward can re-home a substitution and ``sub_deviate`` can move — expected
downstream of the fix, not a second change.

**Transition (``fix_transition``, default True).** bigballR's foul branches of
``isTransition`` test ``"Draws Foul"`` (never emitted) and each row's own team;
the fix reads ``"Draw Foul"`` and the possession's first row. Pass
``fix_transition=False`` for faithful R output (the parity tests do).

**Assists (``fix_assists``, default True).** bigballR gives an assist to the row
before it, up to 0.7% of the time (2009-10) the other team's play or no made shot. The fix
gives it to its own team's basket. Pass ``fix_assists=False`` for faithful R output
(the parity tests do).

**Free-throw trips (``fix_ft_trips``, default True).** bigballR ends a possession at every made free
throw that has no free throw or defensive rebound on the very next row, so a substitution or a timeout
between two throws, or a page listing "2of2" before "1of2", splits a possession the shooting team keeps.
The fix ends it at the trip's last throw only. Pass ``fix_ft_trips=False`` for faithful R output (the
parity tests do).

**Own goals (``fix_own_goals``, default True).** bigballR reads an own goal scored after a turnover
(``2pt wrongbasket fromturnover;``) as a turnover. The fix reads it as the ``Wrong Basket`` it is. Pass
``fix_own_goals=False`` for faithful R output (the parity tests do).
"""

from __future__ import annotations

import logging
import re
import warnings
from typing import Any, Callable, Literal, NamedTuple, Optional, overload, Protocol, Sequence, Union

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.mbb.mbb_ncaa_event_lineups import _event_walk
from sportsdataverse.mbb.mbb_ncaa_descriptors import NCAA_PBP_ADDED_SCHEMA, add_ncaa_pbp_columns
from sportsdataverse.mbb.mbb_ncaa_qualifiers import _QUALIFIER_SCHEMA, _add_qualifiers

from sportsdataverse.errors import AssetFetchError, NoDataError, UnsupportedPageFormatWarning
from sportsdataverse.scrape.ncaa.identity import _utf8_id

from .mbb_ncaa_html import _extract_tables, _unsupported_layout
from .mbb_ncaa_pbp_names import _normalize_v2_name, _split_v1
from .mbb_ncaa_pbp_order import (
    _FG_TYPES,
    _FT_OF_RE,
    _ORDER_COLUMNS,
    _arrange,
    _event_priority,
    _line_score_final,
    _merge_assists,
    _order_series,
)

logger = logging.getLogger(__name__)

__all__ = [
    "PBP_SCHEMA",
    "parse_ncaa_bb_game_pbp",
    "ncaa_mbb_game_pbp",
    "ncaa_mbb_play_by_play",
]

#: bigballR's 35-column ``scrape_game`` frame, snake_cased (``Half_Status`` →
#: ``period``); mirrored by the parity oracle helper ``tests/mbb/_bigballr_oracle.py``.
_BIGBALLR_SCHEMA: "dict[str, type[pl.DataType]]" = {
    "game_id": pl.Utf8,
    "game_date": pl.Utf8,
    "home": pl.Utf8,
    "away": pl.Utf8,
    "period": pl.Int64,
    "clock": pl.Utf8,
    "game_time": pl.Utf8,
    "game_seconds": pl.Int64,
    "home_score": pl.Int64,
    "away_score": pl.Int64,
    "event_team": pl.Utf8,
    "event_description": pl.Utf8,
    "player_1": pl.Utf8,
    "player_2": pl.Utf8,
    "event_type": pl.Utf8,
    "event_result": pl.Utf8,
    "shot_value": pl.Int64,
    "event_length": pl.Int64,
    "poss_num": pl.Int64,
    "poss_team": pl.Utf8,
    "poss_length": pl.Int64,
    "is_transition": pl.Boolean,
    "home_1": pl.Utf8,
    "home_2": pl.Utf8,
    "home_3": pl.Utf8,
    "home_4": pl.Utf8,
    "home_5": pl.Utf8,
    "away_1": pl.Utf8,
    "away_2": pl.Utf8,
    "away_3": pl.Utf8,
    "away_4": pl.Utf8,
    "away_5": pl.Utf8,
    "status": pl.Utf8,
    "is_garbage_time": pl.Boolean,
    "sub_deviate": pl.Int64,
}

#: Output contract: the bigballR columns, the LiveStats qualifier columns, then the shared descriptors.
PBP_SCHEMA: "dict[str, pl.DataType]" = {**_BIGBALLR_SCHEMA, **_QUALIFIER_SCHEMA, **NCAA_PBP_ADDED_SCHEMA}

_MBB_PERIOD_MODEL: "tuple[int, int, int]" = (2, 1200, 300)

#: all_functions.R:886 — empty sub-queue sentinel, kept verbatim.
_SENTINEL = "HOPEFULLY THIS IS NOBODY'S NAME"

#: all_functions.R:648-655 — Player_1 values excluded as team-event noise.
_TEAM_PLAYER_SENTINELS = frozenset({"TEAM.TEAM", "TEAM.TEAM 30", " TEAM.TEAM", "TEAM", "TEAM.TEAM ", "TEAM.TEAM 20"})

_SUB_TYPES = ("Enters Game", "Leaves Game")
_TERMINAL_TYPES = frozenset(
    {
        "Two Point Jumper",
        "Three Point Jumper",
        "Free Throw",
        "Dunk",
        "Layup",
        "Hook",
        "Tip In",
        "Steal",
        "Defensive Rebound",
    }
)
_TRANSITION_FIRST_TYPES = frozenset(
    {"Steal", "Dunk", "Layup", "Hook", "Tip In", "Two Point Jumper", "Three Point Jumper"}
)
_SHOT_VALUES: "dict[str, int]" = {
    "Two Point Jumper": 2,
    "Layup": 2,
    "Three Point Jumper": 3,
    "Dunk": 2,
    "Free Throw": 1,
    "Tip In": 2,
    "Hook": 2,
}

# invalid-substitution detection (all_functions.R:479-481).
_SUB_NUMBER_RE = re.compile(r"\.[0-9]+")
_SUB_TEAM_RE = re.compile(r"\.TEAM$")

#: The V2 word for a basket put in by the team it counts against.
_OWN_GOAL = "wrongbasket"

#: convert_events (all_functions.R:3179-3238) — V2 → V1 event vocabulary.
#: First match wins; the order is load-bearing (deadball before defensive /
#: offensive rebound, specific jumpballs before the generic ``"rebound "``,
#: ``"foulon"`` before ``"foul "``).
_V2_EVENT_MAP: "tuple[tuple[tuple[str, ...], str], ...]" = (
    (("2pt", "jumpshot", "missed"), "missed Two Point Jumper"),
    (("3pt", "jumpshot", "missed"), "missed Three Point Jumper"),
    (("2pt", "jumpshot", "made"), "made Two Point Jumper"),
    (("3pt", "jumpshot", "made"), "made Three Point Jumper"),
    (("rebound defensivedeadball",), "Deadball Rebound"),
    (("rebound offensivedeadball",), "Deadball Rebound"),
    (("rebound defensive",), "Defensive Rebound"),
    (("layup", "missed"), "missed Layup"),
    (("layup", "made"), "made Layup"),
    (("steal",), "Steal"),
    # R maps "foulon" -> "Draw Foul" (all_functions.R:3202) while its isTransition rule
    # tests "Draws Foul" (:458), so R's foul-drawn transition branch never fires
    # (V1 pages have no foul-drawn row at all). ``fix_transition`` tests "Draw Foul".
    (("foulon",), "Draw Foul"),
    (("assist",), "Assist"),
    (("foul ",), "Commits Foul"),
    (("substitution out",), "Leaves Game"),
    (("substitution in",), "Enters Game"),
    (("hookshot", "made"), "made Hook"),
    (("hookshot", "missed"), "missed Hook"),
    (("freethrow", "made"), "made Free Throw"),
    (("freethrow", "missed"), "missed Free Throw"),
    (("timeout",), "Timeout"),
    (("dunk", "made"), "made Dunk"),
    (("dunk", "missed"), "missed Dunk"),
    (("alleyoop", "made"), "made Dunk"),
    (("alleyoop", "missed"), "missed Dunk"),
    (("block",), "Blocked Shot"),
    (("rebound offensive",), "Offensive Rebound"),
    (("rebound ",), "Deadball Rebound"),
    ((" jumpball won",), "won Jumpball"),
    ((" jumpball lost",), "lost Jumpball"),
    ((" jumpball heldball",), "Jumpball (held ball)"),
    ((" jumpball outofbounds",), "Jumpball (out of bounds)"),
    ((" jumpball lodgedball",), "Jumpball (lodged ball)"),
    (("Team, foul",), "Team Foul"),
    (("turnover",), "Turnover"),
    ((_OWN_GOAL,), "Wrong Basket (2pt Opp. Team)"),
    (("coachchallenge outofbounds",), "Challenge (Out of Bounds)"),
    (("coachchallenge goal",), "Challenge (Interference)"),
)

#: Technical / flagrant foul detector, run over the RAW ``event_description``.
#: bigballR's event vocabulary has no technical or flagrant type — the V2 map
#: folds ``"foul technical ..."`` / ``"foul personal flagrant ..."`` into the
#: generic ``"Commits Foul"`` (:3204) and V1 spells them out in the description
#: — so the raw text is the only signal either format preserves.
_BAD_FOUL_RE = re.compile(r"(?i)technical|flagrant")


def _is_bad_foul(row: "dict[str, Any]") -> bool:
    """True when the event is a technical / flagrant foul (BUG-3 detector)."""
    desc = row.get("event_description")
    return desc is not None and _BAD_FOUL_RE.search(desc) is not None


def _is_bad_ft(row: "dict[str, Any]", bad_secs: "set[int]") -> bool:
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


def _trip_ends(prs: "list[dict[str, Any]]", bad_secs: "set[int]") -> "set[int]":
    """Indexes in ``prs`` (one period's rows) of the free throws that end a possession when made.

    A trip is one team's free throws within the gaps above, technical and flagrant ones left out. Where the
    page numbers them ("freethrow 1of2") a number seen again starts a new trip and the highest one ends
    it, since the page may list the second throw first; elsewhere the last one listed does. As in bigballR, a throw
    whose next play is a defensive rebound does not: the rebound ends the possession.
    """
    trips: "list[list[tuple[int, int]]]" = []  # each trip's (attempt number or 0, index)
    open_trip: "dict[tuple[Optional[str], Optional[str]], tuple[int, list[tuple[int, int]]]]" = {}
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
    ends: "set[int]" = set()
    for trip in trips:
        top = max(trip)[0]
        ends.update(j for n, j in (trip if top else trip[-1:]) if n == top)
    return {j for j in ends if _next_play(prs, j) != "Defensive Rebound"}


def _next_play(prs: "list[dict[str, Any]]", j: int) -> Optional[str]:
    """The event type of the first row after ``j`` that is neither a substitution nor a timeout."""
    return next((r["event_type"] for r in prs[j + 1 :] if r["event_type"] not in (*_SUB_TYPES, "Timeout")), None)


def _stamp_possessions(
    rows: "list[dict[str, Any]]",
    home_team: Optional[str],
    away_team: Optional[str],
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
        fix_technicals: See :func:`parse_ncaa_bb_game_pbp`. True (default)
            makes technical / flagrant free throws inert; False reproduces
            bigballR, which has no technical / flagrant rules at all.
        fix_ft_trips: See :func:`parse_ncaa_bb_game_pbp`. True (default) ends a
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
        bad_secs: "set[int]" = {r["game_seconds"] for r in prs if _is_bad_foul(r)} if fix_technicals else set()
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


_Row = "dict[str, Any]"


class _SupportsFetchGamePbp(Protocol):
    """Structural type for the injected fetcher (``NcaaFetcher`` satisfies it).

    ``force=True`` must bypass any page cache: the driver's one retry of an empty
    scrape passes it, since re-reading the cached page would return the same empty page.
    """

    def fetch_game_pbp(self, contest_id: object, *, force: bool = False) -> str: ...  # pragma: no cover


def _empty_pbp(order_repairs: bool = False) -> pl.DataFrame:
    return pl.DataFrame(schema={**PBP_SCHEMA, **_ORDER_COLUMNS} if order_repairs else PBP_SCHEMA)


def _convert_v2_event(event: Optional[str], *, fix_own_goals: bool = True) -> Optional[str]:
    """convert_events (all_functions.R:3179-3238): V2 grammar → V1 vocabulary."""
    if event is None:
        return None
    own_goal = fix_own_goals and _OWN_GOAL in event
    for needles, out in _V2_EVENT_MAP:
        if own_goal and needles != (_OWN_GOAL,):
            continue  # its qualifiers ("fromturnover") are not the event
        if all(needle in event for needle in needles):
            return out
    return "ERROR CHECK THE EVENT"


def _pad_row(cells: "Sequence[str]", width: int) -> "list[Optional[str]]":
    """Pad a short ``<tr>`` (colspan rows) with ``None`` — rvest's NA fill."""
    row: "list[Optional[str]]" = list(cells[:width])
    while len(row) < width:
        row.append(None)
    return row


def _time_in_seconds(clock: str) -> Optional[int]:
    """all_functions.R:157-166 — ``MM:SS`` → seconds; ``End`` rows → 0."""
    parts = clock.split(":")
    if "End" in parts[0]:
        return 0
    if len(parts[0]) == 2:
        try:
            return int(parts[0]) * 60 + int(parts[1])
        except (IndexError, ValueError):
            return None
    return None


def _mmss(total: int) -> str:
    return f"{total // 60:02d}:{total % 60:02d}"


def _int_or_none(x: Optional[str]) -> Optional[int]:
    if x is None:
        return None
    try:
        return int(x.strip())
    except ValueError:
        return None


def _unique(seq: "Sequence[Any]") -> "list[Any]":
    """R ``unique()`` — first occurrence, order preserved."""
    seen: "set[Any]" = set()
    out: "list[Any]" = []
    for x in seq:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def _pop_queue(queue: "list[str]") -> "list[str]":
    """ponytail: R pops with ``x[2:length(x)]`` then drops NAs
    (all_functions.R:908-911, 961-964) — for a length-1 queue that is
    ``x[2:1] = c(NA, x[1])`` → NA-drop → the queue survives its own pop.
    """
    return queue[1:] if len(queue) > 1 else queue


def _infer_starters(
    period_rows: "list[dict[str, Any]]",
    all_rows: "list[dict[str, Any]]",
    side_team: str,
    leaving: "list[str]",
    entering: "list[str]",
    prev_starters: "list[Optional[str]]",
    start_clock: str,
    period: int,
    n_ot: int,
    *,
    dedup_leaving: bool,
) -> "list[Optional[str]]":
    """Per-period starter inference (all_functions.R:604-747 home / :750-872 away).

    ``dedup_leaving`` reproduces the home/away asymmetry: the home loop also
    rejects a leaver already seen in ``leaving`` (:617); the away loop does not
    (:761).
    """
    # ponytail: when nobody left this period, R never reassigns *_starters and
    # silently reuses the previous period's final five (stale-variable
    # carryover, load-bearing in low-sub OT periods) — modeled explicitly.
    starters: "list[Optional[str]]" = list(prev_starters)
    if leaving:
        starters = []
        for j, name in enumerate(leaving):
            # ponytail: R's `entering[1:(j-1)]` at j=1 indexes element 1 (the
            # c(1,0) quirk); deliberate correct emptiness here — the oracle
            # games do not exercise the divergent case.
            if name in entering[:j]:
                continue
            if dedup_leaving and name in leaving[:j]:
                continue
            starters.append(name)

    true_starters = [
        r["player_1"]
        for r in period_rows
        if r["event_team"] == side_team
        and r["clock"] == start_clock
        and r["clock"] != "00:00"
        and r["event_type"] == "Enters Game"
    ]
    true_nonstarters = [
        r["player_1"]
        for r in period_rows
        if r["event_team"] == side_team and r["clock"] == start_clock and r["event_type"] == "Leaves Game"
    ]
    # Self-sub at the period start cancels out (:631-633).
    swap = list(true_starters)
    true_starters = [x for x in true_starters if x not in true_nonstarters]
    true_nonstarters = [x for x in true_nonstarters if x not in swap]
    starters = [x for x in starters if x not in true_nonstarters]
    true_starters = [x for x in true_starters if x not in starters]
    starters = starters + true_starters

    if len(starters) < 5:
        split_rows = [
            r for r in period_rows if r["event_team"] == side_team and r["player_1"] not in _TEAM_PLAYER_SENTINELS
        ]
        # Self-subbed starters (:660-671) — ons that are also offs at the same
        # second, excluding the final 60 seconds of the period.
        error_catch: "list[str]" = []
        if split_rows:
            max_gs = max(r["game_seconds"] for r in split_rows)
            for t in _unique([r["game_seconds"] for r in split_rows]):
                if t >= max_gs - 60:
                    continue
                at_t = [r for r in split_rows if r["game_seconds"] == t]
                ons = [r["player_1"] for r in at_t if r["event_type"] == "Enters Game"]
                offs = [r["player_1"] for r in at_t if r["event_type"] == "Leaves Game"]
                error_catch.extend(p for p in ons if p in offs)
        error_catch = [p for p in error_catch if p not in starters]

        # Players with events who never sub (:674-675).
        excluded = set(leaving) | set(entering) | set(starters) | set(true_nonstarters)
        non_subs = _unique([r["player_1"] for r in split_rows if r["player_1"] not in excluded])

        # Players who record an event before the team's first sub-out (:678-683).
        play_before_sub: "list[str]" = []
        leave_secs = [r["game_seconds"] for r in split_rows if r["event_type"] == "Leaves Game"]
        if leave_secs:
            first_leave = leave_secs[0]
            first_gs: "dict[str, int]" = {}
            order: "list[str]" = []
            for r in split_rows:
                if r["player_1"] not in first_gs:
                    first_gs[r["player_1"]] = r["game_seconds"]
                    order.append(r["player_1"])
            play_before_sub = [p for p in order if first_gs[p] < first_leave and p not in starters]

        all_starters = _unique(list(starters) + non_subs + play_before_sub + error_catch)
        if len(all_starters) >= 5:
            starters = all_starters[:5]
        else:
            # Pad with the first distinct event-recording players (:708-724);
            # R's `[1:(5-length(...))]` NA-pads when the pool runs short.
            pool = _unique(
                [
                    r["player_1"]
                    for r in period_rows
                    if r["event_team"] == side_team
                    and r["event_type"] not in _SUB_TYPES
                    and r["player_1"] != "TEAM"
                    and r["player_1"] not in all_starters
                ]
            )
            need = 5 - len(all_starters)
            pad: "list[Optional[str]]" = list(pool[:need])
            while len(pad) < need:
                pad.append(None)
            starters = list(all_starters) + pad
    else:
        starters = starters[:5]
    starters = (list(starters) + [None] * 5)[:5]

    # NA backfill from other periods (:732-747 home / :857-872 away). The home
    # branch's `home_enter_players` reference is an R bug (used before defined
    # on period 1); the spec-directed fix is `entering`, matching the away arm.
    if any(s is None for s in starters):
        numb = sum(1 for s in starters if s is None)
        if period == 1:
            half_using = [2, 1] if n_ot == 0 else list(range(2, n_ot + 2))
        else:
            half_using = list(range(1, period + 1))
        banned = {s for s in starters if s is not None} | set(entering) | set(leaving) | {"TEAM"}
        prior = [
            r
            for r in all_rows
            if r["period"] in half_using
            and r["event_team"] == side_team
            and r["player_1"] not in banned
            and r["event_type"] != "Enters Game"
        ]
        # R `unique(x, fromLast=T)` — dedup keeping the LAST occurrence,
        # ordered by that occurrence's position.
        last_pos: "dict[str, int]" = {}
        for idx, r in enumerate(prior):
            last_pos[r["player_1"]] = idx
        ordered = sorted(last_pos, key=lambda p: last_pos[p])
        fill: "list[Optional[str]]" = []
        fill.extend(ordered[:numb] if period == 1 else list(reversed(ordered))[:numb])
        while len(fill) < numb:
            fill.append(None)
        fill_iter = iter(fill)
        starters = [s if s is not None else next(fill_iter) for s in starters]
        logger.info("5 starters not found for period %s; using estimate", period)
    return starters


def _real(starters: "list[Optional[str]]") -> "list[str]":
    """The starters bigballR's inference named, without its no-player sentinel."""
    return [x for x in starters if x is not None and x != _SENTINEL]


def _assemble(
    rows: "list[dict[str, Any]]",
    game_id: str,
    game_date: str,
    home_team: str,
    away_team: str,
    status: str,
    sub_deviate: int,
    *,
    no_player: bool,
    order_repairs: bool = False,
    mens: bool = False,
    final: "Optional[tuple[int, int]]" = None,
) -> pl.DataFrame:
    """Build the contract frame (bigballR's 35 columns plus the qualifiers) from the row dicts."""
    n = len(rows)
    data: "dict[str, list[Any]]" = {
        "game_id": [game_id] * n,
        "game_date": [game_date] * n,
        "home": [home_team] * n,
        "away": [away_team] * n,
        "period": [r["period"] for r in rows],
        "clock": [r["clock"] for r in rows],
        "game_time": [r["game_time"] for r in rows],
        "game_seconds": [r["game_seconds"] for r in rows],
        "home_score": [r["home_score"] for r in rows],
        "away_score": [r["away_score"] for r in rows],
        "event_team": [r["event_team"] for r in rows],
        "event_description": [r["event_description"] for r in rows],
        "player_1": [r["player_1"] for r in rows],
        "player_2": [r["player_2"] for r in rows],
        "event_type": [r["event_type"] for r in rows],
        "event_result": [r["event_result"] for r in rows],
        "shot_value": [r["shot_value"] for r in rows],
        "event_length": [r["event_length"] for r in rows],
        "poss_num": [r["poss_num"] for r in rows],
        "poss_team": [r["poss_team"] for r in rows],
        "poss_length": [r["poss_length"] for r in rows],
    }
    if no_player:
        # ponytail: R's NO_PLAYER select (all_functions.R:502-519) drops
        # isTransition/isGarbageTime and ships all-NA lineups; bind_rows then
        # unions them back as NA — the uniform 35-column contract does the
        # same with nulls.
        data["is_transition"] = [None] * n
        for k in range(5):
            data[f"home_{k + 1}"] = [None] * n
            data[f"away_{k + 1}"] = [None] * n
        data["status"] = [status] * n
        data["is_garbage_time"] = [None] * n
    else:
        data["is_transition"] = [r["is_transition"] for r in rows]
        for k in range(5):
            data[f"home_{k + 1}"] = [r["home_lineup"][k] for r in rows]
            data[f"away_{k + 1}"] = [r["away_lineup"][k] for r in rows]
        data["status"] = [status] * n
        data["is_garbage_time"] = [r["is_garbage_time"] for r in rows]
    data["sub_deviate"] = [sub_deviate] * n
    out = add_ncaa_pbp_columns(_add_qualifiers(pl.DataFrame(data, schema=_BIGBALLR_SCHEMA)), mens=mens)
    return out.with_columns(*_order_series(rows, home_team, away_team, final)) if order_repairs else out


class _PeriodPage(NamedTuple):
    game_date: str
    final: tuple[int, int] | None
    home_team: str
    away_team: str
    n_ot: int
    is_v2: bool
    plays: list[tuple[list[str | None], int]]


def _period_page(html: str, game_id: str, n_reg: int, reg_len: int) -> _PeriodPage | None:
    """Recognize the layout before dropping unscored rows and the format clues they carry."""
    tables = _extract_tables(html)
    if len(tables) < 3 + n_reg:
        return None

    # -- line score / metadata (R :94, :141-147) -----------------------------
    fmt = _unsupported_layout(tables, n_reg)
    if fmt is not None:
        warnings.warn(
            f"parse_ncaa_bb_game_pbp: game {game_id} is {fmt}, which this parser does not read; "
            "returning the zero-row frame.",
            UnsupportedPageFormatWarning,
            stacklevel=3,
        )
        return None
    line_score = tables[1]
    # R: ncol(half_scores) == 4 -> 0 OTs, else length - 4 (:106-110);
    # generalized: columns = Team + n_reg + n_OT + Total.
    # A line score may leave overtime out (WBB 1343453: "1 2 S" over a 75-71 overtime game), so a
    # play table past regulation counts as well.
    n_tables = sum(t[0][:1] == ["Time"] and "Score" in t[0] for t in tables[3:] if t)
    n_ot = max(0, len(line_score[0]) - (2 + n_reg), n_tables - n_reg)
    meta_rows = line_score[1:]
    datetime_str = meta_rows[2][0] if len(meta_rows) > 2 and meta_rows[2] else ""
    final = _line_score_final(meta_rows)
    game_date = datetime_str[:10]

    # -- period tables: R table[[4]], [[5]], [[5+i]] (:97-117) ---------------
    n_periods = n_reg + n_ot
    if len(tables) < 3 + n_periods:
        return None
    period_tables = [tables[2 + p] for p in range(1, n_periods + 1)]
    first_pt = period_tables[0]
    if len(first_pt) < 2 or len(first_pt[0]) < 4:
        return None
    away_team = first_pt[0][1]
    home_team = first_pt[0][3]

    raw_rows: "list[tuple[list[Optional[str]], int]]" = []
    for pnum, pt in enumerate(period_tables, start=1):
        for cells in pt[1:]:
            raw_rows.append((_pad_row(cells, 4), pnum))

    # -- V1/V2 format detection (R :124-136), on the PRE-filter rows ---------
    fh_first: "list[Optional[str]]" = _pad_row(first_pt[1], 4) if len(first_pt) > 1 else [None] * 4
    # ponytail: R hardcodes "20:00:00" (:125); derived from period_model so
    # quarter-format pages can also detect via the first-row branch.
    reg_start_hms = f"{reg_len // 60:02d}:00:00"

    def _any_contains(cells: "Sequence[Optional[str]]", needle: str) -> bool:
        return any(needle in c for c in cells if c is not None)

    is_v2 = (
        (fh_first[0] == reg_start_hms and fh_first[1] in ("game start", "period start", "jumpball startperiod"))
        or _any_contains([c[1] for c, _ in raw_rows], "commercial")
        or _any_contains(fh_first, "Technical")
        or _any_contains(fh_first, "jumpball lost")
        or _any_contains(fh_first, "jumpball won")
    )

    # -- drop rows without a Score cell (R :139) ------------------------------
    kept = [(cells, pnum) for cells, pnum in raw_rows if cells[2] is not None]
    if not kept:
        return None
    return _PeriodPage(game_date, final, home_team, away_team, n_ot, is_v2, kept)


def _play_time(value: str | None, period: int, model: tuple[int, int, int]) -> tuple[str, int]:
    """Convert time remaining to elapsed game seconds for either halves or quarters."""
    n_reg, reg_len, ot_len = model
    value = value or ""
    clock = f"0{value}"[:5] if value[1:2] == ":" else value[:5]  # some 2009-10 pages write "9:07"
    remaining = _time_in_seconds(clock)
    end = reg_len * min(period, n_reg) + ot_len * max(0, period - n_reg)
    return clock, 0 if remaining is None else end - remaining


def _event_rows(
    page: _PeriodPage, period_model: tuple[int, int, int], *, fix_own_goals: bool = True
) -> list[dict[str, Any]]:
    """Decode events in source order. Sorting and assist matching need the full game."""
    home_team, away_team, is_v2 = page.home_team, page.away_team, page.is_v2
    rows: list[dict[str, Any]] = []
    for row_cells, pnum in page.plays:
        clock, game_seconds = _play_time(row_cells[0], pnum, period_model)

        score_parts = (row_cells[2] or "").split("-")
        away_score = _int_or_none(score_parts[0] if score_parts else None)
        home_score = _int_or_none(score_parts[1] if len(score_parts) > 1 else None)

        # merge home/away event columns (R :192-200)
        p1_home = row_cells[3]
        desc = p1_home if p1_home not in (None, "") else row_cells[1]
        event_team = home_team if p1_home == desc else away_team

        events: Optional[str]
        if is_v2:
            # V2: "PLAYER, event" (R :204-241); a 3-token split means the name
            # itself contained a comma and is re-joined (:210-220).
            parts = (desc or "").split(",")
            if len(parts) == 3:
                parts = [parts[0] + parts[1], parts[2]]
            player_name = _normalize_v2_name(parts[0])
            events = _convert_v2_event(parts[1] if len(parts) > 1 else None, fix_own_goals=fix_own_goals)
        else:
            # V1: "LAST,FIRST event description" (R :243-277), or a 2009-10 mixed-case name.
            player_name, events = _split_v1(desc)

        if events is None:
            event_type: Optional[str] = None
            event_result: Optional[str] = None
        else:
            words = events.split(" ")
            if words[0] in ("made", "missed"):
                event_type = " ".join(words[1:])
                event_result = words[0]
            else:
                event_type = events
                event_result = None

        rows.append(
            {
                "period": pnum,
                "clock": clock,
                "game_time": _mmss(game_seconds),
                "game_seconds": game_seconds,
                "home_score": home_score,
                "away_score": away_score,
                "event_team": event_team,
                "event_description": desc,
                "player_1": player_name,
                "player_2": None,
                "event_type": event_type,
                "event_result": event_result,
                "priority": _event_priority(event_type),
            }
        )
    return rows


def parse_ncaa_bb_game_pbp(
    html: str,
    game_id: str,
    *,
    period_model: "tuple[int, int, int]" = _MBB_PERIOD_MODEL,
    fix_technicals: bool = True,
    event_lineups: bool = True,
    order_repairs: bool = False,
    fix_transition: bool = True,
    fix_assists: bool = True,
    fix_ft_trips: bool = True,
    fix_own_goals: bool = True,
    mens: bool = False,
) -> pl.DataFrame:
    """Parse one stats.ncaa.org play-by-play page (bigballR ``scrape_game``).

    Pure parser — HTML in, frame out, no network. Ports the full
    ``scrape_game`` algorithm (``bigballR/R/all_functions.R:51-1090``): table
    walk, V1/V2 format detection, clock math, event/player extraction,
    Event_Priority ordering, assist merge, sequential possession counting,
    invalid-substitution bailout, per-period starter inference, lineup
    walk-forward, garbage-time flag, and the deviation count.

    Args:
        html: Raw HTML of the ``/contests/{game_id}/play_by_play`` page.
        game_id: NCAA contest id (kept as Utf8 in the output — opaque id).
        period_model: ``(n_regulation_periods, regulation_period_seconds,
            overtime_period_seconds)``. MBB ``(2, 1200, 300)`` (the bigballR
            hardcoded model); for WBB pass ``wbb_period_model(season)``.
        fix_technicals: When True (default, and the CORRECT behavior), free
            throws awarded by a technical or flagrant foul are inert in the
            possession chain: they neither end nor transfer possession, and
            they cannot pose as an and-1. When False, reproduce bigballR's
            faithful behavior (``all_functions.R:380-436`` has no technical /
            flagrant rules at all, so a made technical FT sets
            ``poss_switch`` and flips ``poss_team``, inventing a possession
            change that never happened). Parity tests pass False. Same
            spirit as ``mbb_ncaa_lineups.fix_tip_in``.
        event_lineups: When True (default, and the CORRECT behavior), each row carries the five
            on the floor at that row: every substitution applies at its own dead ball, a
            player's own sub moves past his own acts within one clock reading, each team is
            balanced to five after it, a player who acts while off the floor goes on at the
            latest dead ball before the act, and a placeholder sub (``UNKNOWN.TEAM``) is skipped
            (:func:`~sportsdataverse.mbb.mbb_ncaa_event_lineups._event_walk`). When False, reproduce bigballR: its queue-paired walk, every
            row frozen on its possession's first lineup (``all_functions.R:1037-1049``, bigballR
            issue #48), and a game with a placeholder sub shipped with no lineups at all. That
            freeze dropped 1.4% of points from their scorer's lineup (2026 MBB). Parity tests
            pass False.
        fix_transition: When True (default, and the CORRECT behavior), a possession whose first
            event, the offense's ``Draw Foul`` or the defense's ``Commits Foul``, comes within 10
            seconds of the previous event, after a possession that ended on a terminal event, is a
            transition possession on every row, as bigballR's ``isTransition`` rule intends. When
            False, reproduce bigballR (``all_functions.R:455-459``): the rule tests
            ``"Draws Foul"``, a type the parse never emits (it maps ``foulon`` to ``"Draw Foul"``,
            :3202), so a foul-drawn opening is never transition, and it compares each row's own
            team to the offense, so a ``Commits Foul`` opening is transition on the defense's rows
            only, whichever team fouled. Parity tests pass False.
        fix_assists: When True (default, and the CORRECT behavior), an assist listed on its own row goes
            to its own team's basket (:func:`~sportsdataverse.mbb.mbb_ncaa_pbp_order._merge_assists`).
            When False, reproduce bigballR (``all_functions.R:353-362``), which gives it to the row
            before it even when that is the other team's play. Parity tests pass False.
        fix_ft_trips: When True (default, and the CORRECT behavior), a made free throw ends the
            possession only when it is the last of its trip: the highest number where the page numbers
            them ("freethrow 1of2"), else the last one listed. When False, reproduce bigballR
            (``all_functions.R:380-436``), which ends it unless the very next row is a free throw or a
            defensive rebound, so a substitution between the throws splits a possession the shooting
            team keeps with an offensive rebound. Parity tests pass False.
        fix_own_goals: When True (default, and the CORRECT behavior), a V2 ``wrongbasket`` row is a
            ``Wrong Basket (2pt Opp. Team)`` whatever its qualifiers. When False, reproduce bigballR
            (``all_functions.R:3179-3238``), which tests ``turnover`` first and so reads
            ``2pt wrongbasket fromturnover;`` as a turnover. Parity tests pass False.
        order_repairs: When True, apply the event-order policy's stats.ncaa.org rules (``mbb_ncaa_pbp_order``:
            carried sort score, repair ``oreb_after_missed_last_ft``) and append ``game_play_number`` (1..n),
            ``order_repair`` (the repair that moved the row), the P6 running score ``home_running_score``/
            ``away_running_score``/``score_source`` and the never-dipping ``home_score_rebuilt``/
            ``away_score_rebuilt``/``score_rebuilt_flag``, NOT reconciled to the line score (``score_source``
            "rebuilt" says they reach it; see ``_order_series``). Default False: bigballR's order, 108 columns.
        mens: A men's game, for the men's shot clock in ``is_foul_to_give`` (35 through 2014-15); False: 30.

    Page format: the layout bigballR reads, i.e. 2019-era and current
    stats.ncaa.org markup, where the line score is the page's second table and
    each period follows as its own table. The 2018-format page (line score
    first, headed ``1st Half`` ... ``Total``) is NOT read.

    Returns:
        A 108-column polars frame (bigballR's 35, the 9 LiveStats qualifier columns, the 52 shared
        descriptors of ``mbb_ncaa_descriptors``, then its 12 possession-context and game-state columns,
        with the ``in_penalty`` qualifier filled from the team-foul count; 116 with ``order_repairs``),
        one row per event in bigballR's arranged order (the
        repaired order with ``order_repairs``); a zero-row frame with the documented schema when
        the page has no usable play-by-play.

    Warns:
        UnsupportedPageFormatWarning: The page has tables but no line score
            where this layout puts it (including the 2018 format, named when detected),
            the zero-row frame is returned instead of a silent empty parse.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
            df = parse_ncaa_bb_game_pbp(html, "6470186", mens=True)
            print(df.shape)

        WBB quarters::

            from sportsdataverse.scrape.ncaa.parse import wbb_period_model
            df = parse_ncaa_bb_game_pbp(html, "5722355", period_model=wbb_period_model("2025"))

    See Also:
        * `hoopR`_ -- men's college basketball companion (R)
        * `wehoop`_ -- women's college basketball companion (R)

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    n_reg, reg_len, ot_len = period_model
    page = _period_page(html, game_id, n_reg, reg_len)
    if page is None:
        return _empty_pbp(order_repairs)
    home_team, away_team, n_ot = page.home_team, page.away_team, page.n_ot
    game_date, final = page.game_date, page.final
    rows = _event_rows(page, period_model, fix_own_goals=fix_own_goals)

    # -- arrange (R :348): stable sort, NA scores last within ties ------------
    _arrange(rows, order_repairs=order_repairs, is_bad_foul=_is_bad_foul)

    # -- assist merge (R :353-362) --------------------------------------------
    _merge_assists(rows, fix_assists=fix_assists)
    # R filter(Event_Type != "Assist") also NA-drops null event types.
    rows = [r for r in rows if r["event_type"] is not None and r["event_type"] != "Assist"]
    if not rows:
        return _empty_pbp(order_repairs)

    # -- Event_Length + Shot_Value (R :364-378) --------------------------------
    prev_gs: Optional[int] = None
    for r in rows:
        r["event_length"] = r["game_seconds"] if prev_gs is None else r["game_seconds"] - prev_gs
        prev_gs = r["game_seconds"]
        r["shot_value"] = _SHOT_VALUES.get(r["event_type"])

    # -- possession counting (R :380-436) --------------------------------------
    _stamp_possessions(rows, home_team, away_team, fix_technicals=fix_technicals, fix_ft_trips=fix_ft_trips)

    # -- possession validity + Poss_Length + isTransition (R :438-462) ---------
    last_type: "dict[int, Optional[str]]" = {}
    for r in rows:
        last_type[r["poss_num"]] = r["event_type"]
    poss_ids = sorted(last_type)
    end_flag = {p: last_type[p] in _TERMINAL_TYPES for p in poss_ids}
    valid_flag = {p: (end_flag[poss_ids[k - 1]] if k > 0 else False) for k, p in enumerate(poss_ids)}
    first_row_of_poss: "dict[int, dict[str, Any]]" = {}
    cum_len: "dict[int, int]" = {}
    for r in rows:
        p = r["poss_num"]
        cum_len[p] = cum_len.get(p, 0) + r["event_length"]
        r["poss_length"] = cum_len[p]
        if p not in first_row_of_poss:
            first_row_of_poss[p] = r
    for r in rows:
        first = first_row_of_poss[r["poss_num"]]
        first_et = first["event_type"]
        # R (:458) tests "Draws Foul", a type never emitted, and each row's own team, so it misses
        # the offense's rows after a defensive foul and flags the defense's after an offensive one. The fix reads
        # "Draw Foul" and the first row's team: transition is a property of the possession.
        drawn, team = ("Draw Foul", first["event_team"]) if fix_transition else ("Draws Foul", r["event_team"])
        head = (
            first_et in _TRANSITION_FIRST_TYPES
            or (first_et == drawn and team == r["poss_team"])
            or (first_et == "Commits Foul" and team != r["poss_team"])
        )
        r["is_transition"] = bool(first["poss_length"] <= 10 and head and valid_flag[r["poss_num"]])

    # -- invalid-substitution bailout (R :470-534) ------------------------------
    # ponytail: "Exits Game" verbatim from R (:472) — the emitted type is
    # "Leaves Game", so player_subs is entries-only; "fixing" it would change
    # the bailout behavior.
    player_subs = [r["player_1"] for r in rows if r["event_type"] in ("Enters Game", "Exits Game")]
    # Team names interpolated unescaped, matching R's paste0-into-regex (:481).
    team_pattern = re.compile(rf"^\.?({home_team.upper()}|{away_team.upper()})$")

    def placeholder(name: Optional[str]) -> bool:
        return name is not None and (
            _SUB_NUMBER_RE.search(name) is not None
            or _SUB_TEAM_RE.search(name) is not None
            or team_pattern.search(name) is not None
        )

    # event_lineups skips a placeholder sub row instead of shipping the game without lineups
    invalid_sub = not event_lineups and any(placeholder(s) for s in player_subs)
    if len({r["player_1"] for r in rows}) == 1 or invalid_sub or not player_subs:
        return _assemble(
            rows,
            game_id,
            game_date,
            home_team,
            away_team,
            "NO_PLAYER",
            len(rows),
            no_player=True,
            mens=mens,
            order_repairs=order_repairs,
            final=final,
        )

    # -- substitution-parity check (R :539-558) ---------------------------------
    status = "CLEAN"
    # R: Game_Seconds != 1200 (:541) — generalized to the interior regulation
    # period boundaries ({1200} for MBB halves; {600, 1200, 1800} for quarters).
    boundaries = {reg_len * k for k in range(1, n_reg)}
    sec_counts: "dict[int, int]" = {}
    for r in rows:
        if r["event_type"] in _SUB_TYPES and r["game_seconds"] not in boundaries:
            sec_counts[r["game_seconds"]] = sec_counts.get(r["game_seconds"], 0) + 1
    if any(c % 2 != 0 for c in sec_counts.values()):
        status = "SUB_MISTAKE"

    # -- starter inference + lineup walk-forward per period (R :560-972) --------
    reg_start = _mmss(reg_len)
    ot_start = _mmss(ot_len)
    home_prev: "list[Optional[str]]" = []
    away_prev: "list[Optional[str]]" = []
    for i in range(1, n_reg + n_ot + 1):
        prs = [r for r in rows if r["period"] == i]
        if not prs:
            continue
        start_clock = reg_start if i <= n_reg else ot_start
        home_leaving = [
            r["player_1"]
            for r in prs
            if r["event_team"] == home_team
            and r["event_type"] == "Leaves Game"
            and r["clock"] != "00:00"
            and r["clock"] != start_clock
        ]
        home_entering = [
            r["player_1"]
            for r in prs
            if r["event_team"] == home_team
            and r["event_type"] == "Enters Game"
            and r["clock"] != "00:00"
            and r["clock"] != start_clock
        ]
        away_leaving = [
            r["player_1"]
            for r in prs
            if r["event_team"] == away_team
            and r["event_type"] == "Leaves Game"
            and r["clock"] != "00:00"
            and r["clock"] != start_clock
        ]
        # ponytail: away entering omits the 00:00 guard — verbatim R asymmetry
        # (all_functions.R:596-602).
        away_entering = [
            r["player_1"]
            for r in prs
            if r["event_team"] == away_team and r["event_type"] == "Enters Game" and r["clock"] != start_clock
        ]

        home_starters = _infer_starters(
            prs,
            rows,
            home_team,
            home_leaving,
            home_entering,
            home_prev,
            start_clock,
            i,
            n_ot,
            dedup_leaving=True,
        )
        away_starters = _infer_starters(
            prs,
            rows,
            away_team,
            away_leaving,
            away_entering,
            away_prev,
            start_clock,
            i,
            n_ot,
            dedup_leaving=False,
        )
        home_prev, away_prev = home_starters, away_starters

        if event_lineups:
            skip = lambda r: placeholder(r["player_1"])  # noqa: E731
            home_real = [x for x in _real(home_starters) if not placeholder(x)]
            away_real = [x for x in _real(away_starters) if not placeholder(x)]
            home_fives, home_end = _event_walk(prs, home_team, home_real, skip)
            away_fives, away_end = _event_walk(prs, away_team, away_real, skip)
            for r, h, a in zip(prs, home_fives, away_fives, strict=True):
                r["home_lineup"], r["away_lineup"] = h, a
            # the next period's starter inference falls back to this period's last five
            home_prev, away_prev = list(home_end), list(away_end)
            continue

        # walk-forward (R :874-965)
        home_exit = list(home_leaving) if home_leaving else [_SENTINEL]
        home_enter = list(home_entering) if home_entering else [_SENTINEL]
        away_exit = list(away_leaving) if away_leaving else [_SENTINEL]
        away_enter = list(away_entering) if away_entering else [_SENTINEL]
        cur_home: "list[Optional[str]]" = list(home_starters)
        cur_away: "list[Optional[str]]" = list(away_starters)
        for r in prs:
            et = r["event_type"]
            tm = r["event_team"]
            p1 = r["player_1"]
            not_zero = r["clock"] != "00:00"
            if (
                et == "Leaves Game"
                and tm == home_team
                and p1 == home_exit[0]
                and home_enter[0] not in cur_home
                and not_zero
            ):
                cur_home = [home_enter[0] if x == home_exit[0] else x for x in cur_home]
                home_enter = _pop_queue(home_enter)
                home_exit = _pop_queue(home_exit)
            elif (
                et == "Leaves Game"
                and tm == away_team
                and p1 == away_exit[0]
                and away_enter[0] not in cur_away
                and not_zero
            ):
                cur_away = [away_enter[0] if x == away_exit[0] else x for x in cur_away]
                away_enter = _pop_queue(away_enter)
                away_exit = _pop_queue(away_exit)
            elif (
                et == "Leaves Game"
                and tm == away_team
                and p1 == away_exit[0]
                and away_enter[0] in cur_away
                and not_zero
            ):
                # entering player already on court — ignore the sub (R :934-944)
                away_enter = _pop_queue(away_enter)
                away_exit = _pop_queue(away_exit)
            elif (
                et == "Leaves Game"
                and tm == home_team
                and p1 == home_exit[0]
                and home_enter[0] in cur_home
                and not_zero
            ):
                home_enter = _pop_queue(home_enter)
                home_exit = _pop_queue(home_exit)
            r["home_lineup"] = cur_home
            r["away_lineup"] = cur_away

    # -- garbage time (R :1016-1034), on the pre-freeze lineups -----------------
    game_home_starters = rows[0]["home_lineup"]
    game_away_starters = rows[0]["away_lineup"]
    total_reg = n_reg * reg_len
    garbage_thresholds = (
        (25, total_reg - 600),
        (20, total_reg - 300),
        (15, total_reg - 120),
    )
    cum_garbage = 0
    for r in rows:
        hs, aw = r["home_score"], r["away_score"]
        if hs is None or aw is None:
            margin_ok = False
        else:
            margin_ok = any(
                abs(hs - aw) >= margin and r["game_seconds"] >= floor for margin, floor in garbage_thresholds
            )
        n_starters_on = sum(1 for x in r["home_lineup"] if x in game_home_starters) + sum(
            1 for x in r["away_lineup"] if x in game_away_starters
        )
        if margin_ok and n_starters_on <= 3:
            cum_garbage += 1
        r["is_garbage_time"] = cum_garbage >= 1

    # -- possession-lineup freeze (R :1037-1049) ---------------------------------
    poss_lineups: "dict[int, tuple[list[Optional[str]], list[Optional[str]]]]" = {}
    for r in [] if event_lineups else rows:
        p = r["poss_num"]
        if p not in poss_lineups:
            poss_lineups[p] = (r["home_lineup"], r["away_lineup"])
        r["home_lineup"], r["away_lineup"] = poss_lineups[p]

    # -- deviations (R :1055-1076) ------------------------------------------------
    n_mistakes = 0
    for r in rows:
        on_court = list(r["home_lineup"]) + list(r["away_lineup"])
        n_match = sum(1 for p in (r["player_1"], r["player_2"]) if p in on_court)
        if (
            n_match == 0
            and r["event_type"] not in ("Leaves Game", "Enters Game", "Free Throw")
            and r["player_1"] is not None
            and r["player_1"] != "TEAM"
        ):
            n_mistakes += 1

    return _assemble(
        rows,
        game_id,
        game_date,
        home_team,
        away_team,
        status,
        n_mistakes,
        no_player=False,
        mens=mens,
        order_repairs=order_repairs,
        final=final,
    )


#: A period model is either the ``(n_regulation_periods, regulation_seconds,
#: overtime_seconds)`` triple or a callable that derives that triple from the
#: fetched page (used by the WBB shims to tell halves-era pages from quarters-era
#: pages when the caller does not know the season; see rules/wbb.yaml
#: ``wbb-2016-four-quarters``).
PeriodModel = Union["tuple[int, int, int]", Callable[[str], "tuple[int, int, int]"]]


def _resolve_period_model(period_model: PeriodModel, html: str) -> "tuple[int, int, int]":
    return period_model(html) if callable(period_model) else period_model


def _contest_id(game_id: object) -> str:
    """A caller's contest id as the Utf8 the URL and the ``game_id`` column use.

    Via :func:`~sportsdataverse.scrape.ncaa.identity._utf8_id`, so a float id
    (``6470186.0``, what a pandas hop makes of an Int64 column with a null)
    builds ``contests/6470186/``, never ``contests/6470186.0/``.
    """
    out = _utf8_id(game_id)
    if out is None:
        raise ValueError(f"not an NCAA contest id: {game_id!r}")
    return out


def _fetch_and_parse(
    fetcher: _SupportsFetchGamePbp,
    game_id: str,
    period_model: PeriodModel,
    errors: str = "raise",
    *,
    force: bool = False,
    mens: bool = False,
) -> tuple[pl.DataFrame, str, bool]:
    """One game's frame, its status (``ok``, ``empty``, or why it has no rows), and whether an empty one may be retried.

    A page in a layout the format guard rejects is ``unsupported_layout: <format>``, not ``empty`` (R974-1).

    A failed fetch (``AssetFetchError``: a ban, an exhausted pool, a challenge) raises
    unless ``errors="skip"``; swallowing it made a ban read as a smaller season. A
    missing game (``NoDataError``) or a parser crash keeps R's tryCatch(-> NULL) parity.

    An empty frame is retried once (R :1873-1878), except a page the format guard
    rejected: its layout cannot change on a re-fetch, which would only spend a second
    stats.ncaa.org request and warn twice (R853-8). The retry passes ``force=True``
    so it re-fetches instead of re-reading the cached empty page.
    """
    html = None
    try:
        html = fetcher.fetch_game_pbp(game_id, force=True) if force else fetcher.fetch_game_pbp(game_id)
        model = _resolve_period_model(period_model, html)
        df = parse_ncaa_bb_game_pbp(html, str(game_id), period_model=model, mens=mens)
        fmt = None if df.height else _unsupported_layout(_extract_tables(html), model[0])
    except UnsupportedPageFormatWarning:
        # escalated by the caller (warnings "error" filter): a page we cannot read is
        # not a failed scrape, so it must neither be swallowed nor re-fetched
        raise
    except AssetFetchError as exc:
        if errors == "raise":
            raise
        logger.warning("fetch failed for game id %s: %s", game_id, exc)
        return _empty_pbp(), f"fetch_failed: {exc}", True
    except Exception as exc:  # R tryCatch(-> NULL) parity (:1870-1872)
        logger.exception("scrape failed for game id %s", game_id)
        return _empty_pbp(), f"{_failure_kind(exc, fetched=html is not None)}: {exc}", True
    if df.height:
        return df, "ok", True
    return df, f"unsupported_layout: {fmt}" if fmt else "empty", fmt is None


def _failure_kind(exc: BaseException, *, fetched: bool) -> str:
    """``scrape_status`` label for a game dropped on a non-``AssetFetchError`` exception.

    ``request_error``: the fetch itself raised, e.g. the fetch layer's ``ValueError`` for an
    HTTP 400 / 422 -- not a parser problem, so it must not read as ``parse_failed``.
    """
    if isinstance(exc, NoDataError):
        return "no_data"
    return "parse_failed" if fetched else "request_error"


def _with_status(out: pl.DataFrame, removed: list[tuple[str, str]]) -> pl.DataFrame:
    """``errors="skip"`` output: ``scrape_status`` is ``ok`` on every row, plus one row per dropped game saying why.

    Not ``status``: the play-by-play contract already has a ``status`` column (the game's state).
    """
    out = out.with_columns(pl.lit("ok").alias("scrape_status"))
    if not removed:
        return out
    stub = pl.DataFrame(
        {"game_id": [g for g, _ in removed], "scrape_status": [why for _, why in removed]},
        schema={"game_id": pl.Utf8, "scrape_status": pl.Utf8},
    )
    return pl.concat([out, stub], how="diagonal_relaxed")


def _check_errors(errors: str) -> None:
    if errors not in ("raise", "skip"):
        raise ValueError(f"errors must be 'raise' or 'skip', not {errors!r}")


def _ncaa_bb_game_pbp(
    game_id: object,
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = None,
    period_model: PeriodModel = _MBB_PERIOD_MODEL,
    return_as_pandas: bool = False,
    mens: bool = False,
) -> "Union[pl.DataFrame, Any]":
    """League-parameterized single-game scrape (wbb wrapper binds this later)."""
    game_id = _contest_id(game_id)
    if fetcher is None:
        from .mbb_ncaa_fetch import NcaaFetcher

        with NcaaFetcher.with_browser() as browser_fetcher:
            html = browser_fetcher.fetch_game_pbp(game_id)
    else:
        html = fetcher.fetch_game_pbp(game_id)
    df = parse_ncaa_bb_game_pbp(html, game_id, period_model=_resolve_period_model(period_model, html), mens=mens)
    return _as_pandas(df) if return_as_pandas else df


def _ncaa_bb_play_by_play(
    game_ids: "Sequence[object]",
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = None,
    period_model: PeriodModel = _MBB_PERIOD_MODEL,
    return_as_pandas: bool = False,
    errors: str = "raise",
    mens: bool = False,
) -> "Union[pl.DataFrame, Any]":
    """League-parameterized multi-game driver (bigballR ``get_play_by_play``)."""
    _check_errors(errors)
    # drop NA ids (R :1859); NaN and non-integral floats map to None
    ids = [g for g in map(_utf8_id, game_ids) if g is not None]

    def _run(f: _SupportsFetchGamePbp) -> tuple[list[pl.DataFrame], list[tuple[str, str]]]:
        frames: list[pl.DataFrame] = []
        removed: list[tuple[str, str]] = []
        for gid in ids:
            df, status, retry = _fetch_and_parse(f, gid, period_model, errors, mens=mens)
            if df.height == 0 and retry:
                # retry a NULL/empty scrape once (R :1873-1878); never a rejected layout (R853-8)
                df, status, _ = _fetch_and_parse(f, gid, period_model, errors, force=True, mens=mens)
            if df.height == 0:
                removed.append((str(gid), status))
            else:
                frames.append(df)
        return frames, removed

    if fetcher is None:
        from .mbb_ncaa_fetch import NcaaFetcher

        with NcaaFetcher.with_browser() as browser_fetcher:
            frames, removed = _run(browser_fetcher)
    else:
        frames, removed = _run(fetcher)

    if removed:
        logger.warning("%s removed", ",".join(g for g, _ in removed))
    out = pl.concat(frames, how="diagonal_relaxed") if frames else _empty_pbp()
    if errors == "skip":
        out = _with_status(out, removed)
    return _as_pandas(out) if return_as_pandas else out


@overload
def ncaa_mbb_game_pbp(
    game_id: object,
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def ncaa_mbb_game_pbp(
    game_id: object,
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = ...,
    return_as_pandas: Literal[True],
) -> Any: ...


def ncaa_mbb_game_pbp(
    game_id: object,
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = None,
    return_as_pandas: bool = False,
) -> "Union[pl.DataFrame, Any]":
    """Scrape one MBB game's play-by-play (bigballR ``scrape_game``).

    Fetches ``stats.ncaa.org/contests/{game_id}/play_by_play`` and parses it
    through :func:`parse_ncaa_bb_game_pbp` with the MBB period model
    ``(2, 1200, 300)``.

    Args:
        game_id: NCAA contest id (e.g. ``"6470186"``).
        fetcher: Optional injected fetcher exposing ``fetch_game_pbp`` (for
            tests/offline use). Defaults to a fresh
            ``NcaaFetcher.with_browser()`` context per call.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        The 108-column play-by-play frame (zero rows when the game is not
        found).

    Raises:
        ValueError: ``game_id`` is not an integral contest id (``None``,
            NaN, ``6470186.5``); a float such as ``6470186.0`` is accepted.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_game_pbp import ncaa_mbb_game_pbp
            df = ncaa_mbb_game_pbp("6470186")
            print(df.shape)

        Offline with an injected fetcher::

            df = ncaa_mbb_game_pbp("6470186", fetcher=my_fetcher)

        Pipeline next step (one line)::

            df.filter(pl.col("event_type") == "Three Point Jumper").head()

    See Also:
        * `hoopR`_ -- men's college basketball companion (R)

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    return _ncaa_bb_game_pbp(
        game_id,
        fetcher=fetcher,
        period_model=_MBB_PERIOD_MODEL,
        return_as_pandas=return_as_pandas,
        mens=True,
    )


@overload
def ncaa_mbb_play_by_play(
    game_ids: "Sequence[object]",
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = ...,
    return_as_pandas: Literal[False] = ...,
    errors: Literal["raise", "skip"] = ...,
) -> pl.DataFrame: ...


@overload
def ncaa_mbb_play_by_play(
    game_ids: "Sequence[object]",
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = ...,
    return_as_pandas: Literal[True],
    errors: Literal["raise", "skip"] = ...,
) -> Any: ...


def ncaa_mbb_play_by_play(
    game_ids: "Sequence[object]",
    *,
    fetcher: Optional[_SupportsFetchGamePbp] = None,
    return_as_pandas: bool = False,
    errors: Literal["raise", "skip"] = "raise",
) -> "Union[pl.DataFrame, Any]":
    """Scrape many MBB games' play-by-play (bigballR ``get_play_by_play``).

    Ports ``bigballR/R/all_functions.R:1857-1897``: drops missing ids, shares
    one fetcher session across games, retries each empty/failed game once
    (except a page the format guard rejected: its layout cannot change on a
    re-fetch), row-binds the survivors, and logs the removed ids.

    Args:
        game_ids: NCAA contest ids; ``None``/NaN entries and non-integral
            floats (``6470186.5``) are dropped, an integral float
            (``6470186.0``) is read as ``"6470186"``.
        fetcher: Optional injected fetcher exposing ``fetch_game_pbp``.
            Defaults to one shared ``NcaaFetcher.with_browser()`` context.
        return_as_pandas: Return a pandas DataFrame instead of polars.
        errors: ``"raise"`` (default): a failed fetch (a ban, an exhausted
            proxy pool, an uncleared challenge) raises ``AssetFetchError``.
            ``"skip"``: it is dropped like a missing game, and the frame gains a
            ``scrape_status`` column -- ``"ok"`` on every play row, plus one row per
            dropped game (``game_id`` and why: ``fetch_failed: ...``,
            ``no_data: ...``, ``request_error: ...``, ``parse_failed: ...``,
            ``unsupported_layout: <format>`` for a page in a layout the parser
            does not read, or ``empty``).

    Returns:
        Row-bound play-by-play for every game that scraped successfully
        (zero-row contract frame when none did). A missing game or a page
        the parser cannot read is dropped and logged (bigballR parity).

    Raises:
        AssetFetchError: A fetch failed and ``errors="raise"``.
        ValueError: ``errors`` is not ``"raise"`` or ``"skip"``.

    Warns:
        UnsupportedPageFormatWarning: Once per game whose page is in a layout
            the parser does not read, including the 2018 format. That game is not
            re-fetched. Escalated to an error, it propagates instead.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_game_pbp import ncaa_mbb_play_by_play
            df = ncaa_mbb_play_by_play(["6470186", "6479639"])
            print(df.shape)

        Pipeline next step (one line)::

            df.group_by("game_id").len()

    See Also:
        * `hoopR`_ -- men's college basketball companion (R)

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    return _ncaa_bb_play_by_play(
        game_ids,
        fetcher=fetcher,
        period_model=_MBB_PERIOD_MODEL,
        return_as_pandas=return_as_pandas,
        errors=errors,
        mens=True,
    )
