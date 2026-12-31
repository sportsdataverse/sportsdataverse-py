from __future__ import annotations

from sportsdataverse._xgb import xgb_threads as _xgb_threads

import copy
import html as html  # Re-exported through cfb.__init__.
import itertools
import json
import logging
import math
import os
import re
import time
import unicodedata
import warnings
from collections.abc import Callable as _Callable
from collections.abc import Collection as _Collection
from collections.abc import Mapping as _Mapping
from functools import reduce as reduce  # Re-exported through cfb.__init__.
from typing import Literal as _Literal, overload as _overload
from importlib.resources import files as _resource_files
from itertools import pairwise

import numpy as np
import pandas as pd
import polars as pl
import xgboost
from xgboost import Booster, DMatrix

#: ESPN's OWN verdict that a play did not count. This is the reliable negation
#: signal and it is deliberately preferred over deriving negation ourselves from
#: the infraction name, for two reasons measured on the release (see
#: ``dev/penalty-analysis/DESIGN.md``):
#:
#: * a play can carry two fouls on the same side where one is declined and the
#:   other accepted, so "declined" in the text does NOT mean the play stood; and
#: * a live-ball foul plus a dead-ball foul can BOTH be accepted, negating the
#:   play *and* adding yardage.
#:
#: ESPN's marker already reflects the net enforcement outcome across every
#: penalty on the play. Plays carrying it have a ``down_repeated`` rate of
#: 0.727-0.782 against a 0.155 no-penalty baseline.
_PENALTY_NEGATED_TEXT = r"(?i)no play|nullified by penalty"

#: A replay review's account of the call it reversed, which follows the ruling that stood. 2021+
#: feeds append the whole reversed play: "... pass incomplete ... The previous play is under
#: automatic review - "Incomplete pass". CALL OVERTURNED. (Original Play: ... TOUCHDOWN ...)",
#: 2021-23 "(OVERTURNED PLAY: ...)". 2009-16 feeds close with a note: "(Originally ruled a
#: touchdown, overturned after replay review.)", "Ruling on field of a fumble was reviewed and
#: overturned.", "(RULED TD ON FIELD, OVERTURNED AFTER REVIEW)", "Play reviewed and overtuned
#: (originally ruled a 3-yard completion)". The note is cut from its lead words only, never back
#: to a sentence break: "#6 J.Aguilar" holds a period. "Play reviewed and overturned" leads no cut:
#: 2009 writes the ruling after it ("... play reviewed and overturned. The pass was incomplete to
#: Keith Smith."), and the others carry an "originally ruled" parenthetical.
_REVIEW_TAIL_RE = r"(?i)\s*(?:The previous play is under|\(\s*(?:original|overturned) play\s*:).*$"
_REVIEW_NOTE_RE = (
    r"(?i)\s*\(?\s*(?:originally ruled|initially ruled|ruled [a-z0-9 ]{1,25} on (?:the )?field"
    r"|ruling on (?:the )?field of).*$"
)


def _ruling_text() -> pl.Expr:
    """The play text without a replay review's account of the call it reversed (``_REVIEW_TAIL_RE``)."""
    return pl.col("text").str.replace(_REVIEW_TAIL_RE, "").str.replace(_REVIEW_NOTE_RE, "")


def _review_reversed_touchdown() -> pl.Expr:
    """A touchdown replay took away: the row was reviewed, the ruling that stood names no
    touchdown, and ESPN did not score it.

    ESPN keeps the reversed call's type ("Passing Touchdown") and its text, so the row booked
    six points it never scored: in the 2004-26 releases 108 rows named a touchdown only in the
    reversed call (78 in 2026) and 95 kept a touchdown type, the scoreboard still on every one,
    EP_end 6.92. "for 29 yards to the USM00 TOUCHDOWN" in "(Original Play:
    ...)" after "pass incomplete deep left" (401856671) is the common shape.
    """
    ruling = _ruling_text()
    return (
        (pl.col("text") != ruling).fill_null(False)
        & ~ruling.str.contains(r"(?i)touchdown|for a TD").fill_null(False)
        & ((pl.col("scoringPlay") == True).fill_null(False) == False)  # noqa: E712
    )


#: A touchdown row's clock tail and everything after it. The 2025+ vendor template appends the try there, and a
#: foul after the clock can be the try's even before its first clause ("TOUCHDOWN, clock 12:34 PENALTY OhioSt False
#: Start ... from Illini03 to Illini08. NO PLAY #96 C.Hawkins kick attempt good", 401858465) or the touchdown's
#: ("TOUCHDOWN, clock 10:36 PENALTY CIN Pass Interference declined #13 ...", 401756930): a foul there never undid
#: the touchdown, which ESPN instead writes "TOUCHDOWN nullified by penalty, clock ...".
_TRY_TAIL_RE = r"(?i)(touchdown, clock \d{1,2}:\d{2}).*$"


def _ruling_head(scored: bool = True) -> pl.Expr:
    """The text of the row's own play: the ruling (:func:`_ruling_text`, without a replay review's account of the call
    it reversed), and on a row ESPN scored only up to the touchdown's clock tail (``_TRY_TAIL_RE``). ``scored=False`` (a frame without
    ``scoringPlay``) reads the whole ruling."""
    ruling = _ruling_text()
    if not scored:
        return ruling
    head = ruling.str.replace(_TRY_TAIL_RE, "$1")
    return pl.when(pl.col("scoringPlay") == True).then(head).otherwise(ruling)  # noqa: E712


def _no_play_marker(scored: bool = True) -> pl.Expr:
    """ESPN's no-play marker on the row's own play (:func:`_ruling_head`)."""
    return _ruling_head(scored).str.contains(_PENALTY_NEGATED_TEXT)


def _touchdown_negated() -> pl.Expr:
    """Whether ESPN's no-play marker, or a replay reversal, negates the touchdown a row names.

    The 2025+ vendor template appends the try to the touchdown row, penalties and all:
    "... rush left for 1 yard gain to the CIN00 TOUCHDOWN, clock 13:34 #13 S.Robertson
    pass attempt failed PENALTY CIN Pass Interference ... NO PLAY #23 M.Turner rush
    attempt Successful". On a row ESPN scored, a marker after the touchdown's clock tail is
    the try's, and the touchdown stood (16 rows in 2025-26, every one of them moving the
    score by 6-8). A touchdown that did not stand reads "TOUCHDOWN nullified by penalty,
    clock ..." and is not a scoring play; elsewhere the whole text is read, as before. A
    touchdown named only in a review's reversed call did not stand either
    (``_review_reversed_touchdown``).
    """
    return _no_play_marker() | _review_reversed_touchdown()


def _opening_kicker(plays: pl.DataFrame, home_id: int, away_id: int) -> int | None:
    """The team that kicked the opening kickoff, i.e. the team that receives the second-half kickoff.

    Read from the period-1 rows in order. ESPN's kickoff ``start.team.id`` names the kicking team,
    except on a few opening kickoffs where it names the receiver (400559176), so the first scrimmage
    snap settles it: with no turnover on the kick and no second kickoff before that snap (a return
    touchdown), the receiver snaps first. A feed that files a scrimmage play before any kickoff gets
    the first snap's defense (cfbfastR's and nflfastR's fallback). ``None`` when period 1 has no plays.
    """
    rows = plays.filter(pl.col("period.number") == 1).select("type.text", "text", "start.team.id", "start.down").rows()
    labelled = None
    for kind, text, team, down in rows:
        kind = kind or ""
        if team is None:
            continue
        if re.search(r"(?i)kickoff|onside", kind):
            if labelled is not None:
                return labelled
            labelled = int(team)
            if re.search(r"(?i)fumble|recover|muff|onside", text or ""):
                return labelled
            continue
        if re.search(r"(?i)timeout|end of|end period|extra point|two.point|2pt|coin toss|penalty", kind) or not down:
            continue
        if labelled is None or int(team) == labelled:
            return away_id if int(team) == home_id else home_id
        return labelled
    return labelled


#: Infractions that WIPE OUT the play, measured by how often the down is
#: replayed among plays with penalty text and no explicit outcome marker
#: (no-penalty baseline 0.155): false start 0.976, ineligible downfield 0.968,
#: delay of game 0.919, offside/encroachment 0.761, offensive holding 0.738,
#: illegal formation/shift/motion 0.627.
def _cfb_resource_filename(package: str, resource: str) -> str:
    """Drop-in replacement for the deprecated ``pkg_resources.resource_filename``.

    Uses :func:`importlib.resources.files` (stdlib, available since Python 3.9)
    and resolves the path eagerly. setuptools 81+ removed ``pkg_resources``,
    which made the legacy import emit a UserWarning at module load time and
    (eventually) break entirely.
    """
    return str(_resource_files(package).joinpath(resource))


def _n_capture_groups(pattern: str) -> int:
    """Count capturing groups in *pattern* (skips ``\\(`` literals and ``(?...`` groups)."""
    n = 0
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if c == "\\":
            i += 2
            continue
        if c == "(" and not (i + 1 < len(pattern) and pattern[i + 1] == "?"):
            n += 1
        i += 1
    return n


def _extract_player_name(text_expr: pl.Expr, pattern: str) -> pl.Expr:
    """Extract a player name from play text, robust to multi-alternative patterns.

    polars ``str.extract`` defaults to capture group 1. When *pattern* is an
    alternation whose branches each carry their own capture group (e.g.
    ``(A )run |(A )rush ``), the matched branch's name may live in group 2, 3,
    ... -- so the default group-1 extract returns ``None``. ESPN play text uses
    "rush"/"on-side"/"Punt by {name}"/"returned by {name}" phrasings that match
    such non-first alternatives, which is why pre-2014 games (which carry no
    structured ``participants[]`` array to overwrite the regex output) had null
    rusher / punter / kicker / returner names. This coalesces across every
    capture group so the matched branch's name is returned regardless of its
    position. Single-group patterns fall through to the plain group-1 extract.
    """
    n = _n_capture_groups(pattern)
    if n <= 1:
        return text_expr.str.extract(pattern, 1)
    groups = text_expr.str.extract_groups(pattern)
    return pl.coalesce([groups.struct.field(str(i)) for i in range(1, n + 1)])


#: Formation tags ESPN prepends to play text. The name captures are windowed
#: (e.g. ``(.{0,30} )pass ``), so a prefix short enough to fit inside the window
#: is swallowed whole into the name -- "No Huddle-Shotgun #1 C.Parker" is 29
#: characters -- and a longer one is captured TRUNCATED, starting mid-token
#: ("dle-Shotgun #5 R.Marshall", "le-Shotgun #20 N.Laughlin"). Either way it
#: reaches the box score as a phantom player, so this cannot anchor on the whole
#: tag: it consumes everything through the LAST formation token, which handles a
#: partial leading fragment as well as the intact prefix. Greedy on purpose --
#: "No Huddle-Shotgun" carries two tokens and only the last one ends the prefix.
#:
#: The keyword must END a word. v0.1.3 shipped this with a trailing ``[\s\-]*``,
#: which matches the empty string, on the stated assumption that "no real surname
#: contains huddle or shotgun". Huddleston does: "Rakeem Cato sacked by Parrish
#: Huddleston" is 2014 text, and the pattern turned that name into "ston". Rust
#: regex has no lookaround, so the word end is spelled as a required separator --
#: which also fixes a second defect, the bracketed form "[No Huddle, Shotgun], "
#: previously leaving a stray "]" on the front of the name.
_FORMATION_PREFIX = r"(?i)^.*(?:huddle|shotgun)[\s\-,\]]+"

#: ESPN renders the jersey inline ("#1 C.Parker"). It is never part of a name,
#: and leaving it on splits a player across rows when only some plays fall back
#: to the regex. Three digits: 2025's vendor feed uses #99 and higher.
_JERSEY_PREFIX = r"^\s*#\d{1,3}\s+"

#: Snap types ESPN 2010-13 sometimes files with the try's no-down sentinel (-1, -1) (NM-0293).
_SENTINEL_SNAP_TYPES = [
    "Pass Completion",
    "Pass Reception",
    "Pass Incompletion",
    "Rush",
    "Sack",
    "Interception Return",
    "Interception Return Touchdown",
    "Pass Interception Return",
    "Fumble Recovery (Own)",
    "Fumble Recovery (Opponent)",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
]

#: The clauses 2005-12 feeds put before the passer -- "OREGON drive start at 11:41 (1st), ", "1st and 10, ",
#: "Timeout OREGON, clock 00:15, ", "End of 1st half, ", "start of 3rd quarter, ", "Houst ball on Houst20, ",
#: "[PUNT], ", "Fake punt, " -- which the 30-character passer window keeps and
#: the name cleaner then nulls (NM-0293). Stripped from the text the passer is read from, and only there. Only the
#: drive-start tag may follow other words; the rest open their segment, so a trailing "... Timeout BUFFALO, clock
#: 05:44" keeps its passer.
_PASSER_PREAMBLE = (
    r"^(?:(?:[^,]*?\d{1,2}:\d{2}\s*\(\w+\)|\s*(?:(?i:\d(?:st|nd|rd|th) and (?:\d+|goal|inches))|(?i:clock)\s+\d{1,2}:\d{2}"
    r"|(?i:timeout)\s+[^,.]+|(?i:(?:end|start) of)\s+[^,.]+|\S+ (?i:ball on) \S+|\[[A-Za-z ]+\]"
    r"|(?i:fake (?:punt|field goal|fg)))),\s*)+"
)

# Preserve a surname particle between name tokens ("Jayden de Laura fumbled").
_FUMBLER_NAME = r"(?-i:[A-Z][\w'.\-]*(?:\s(?:de\s(?:la\s)?|del\s|van\s|von\s)?[A-Z][\w'.\-]*){0,2})"
#: stats.ncaa's "Last,First" ("fumbled by Ivey,Trexler", "fumble by Davis, Nate"), read back as "First Last".
_FUMBLER_LAST_FIRST = r"(?i)fumbled? by\s+(?:#\d+\s+)?(?-i:([A-Z][\w'\-]*),\s?([A-Z][\w'\-]*))"
#: The ball carrier of ESPN's own ", fumbled," line (2005-13, and the 2014+ "X run for 13 yds to the UConn 11
#: fumbled"): the returner, the interceptor, the receiver, else the rusher or sacked passer who opens the text.
_FUMBLE_CARRIERS = (
    r"(?i)\breturned by\s+(" + _FUMBLER_NAME + ")",
    r"(?i)\bintercepted by\s+(" + _FUMBLER_NAME + ")",
    r"(?i)\bpass complete to\s+(" + _FUMBLER_NAME + ")",
    r"^(?:\(\d{1,2}:\d{2}\)\s*)?(" + _FUMBLER_NAME + r")\s+(?i:rush|run|scramble|sacked)\b",
)


def _fumbler_name(text: pl.Expr, legacy: pl.Expr) -> pl.Expr:
    """The fumbler named by the play text, else null; ``legacy`` is the fixed-window fragment fallback.

    "<Name> fumbled" first (optional #NN jersey), then "fumbled by <Name>" ("fumbled by Ivey,Trexler"
    read as "Trexler Ivey"), then the ball carrier of ESPN's own ", fumbled," line ("John Clay rush
    for 21 yards, fumbled", "returned by Blake Wylie for 9 yards, fumbled"; 51,958 fumble-text plays
    2001-2026, 10,600 of them named by it and 7,500 fixed from a cut fragment), then ``legacy``
    where it starts with a capital ("h Brown rush", "of", "acked" -- 5,422 plays -- are no names).
    These shapes are not the fumbler, measured over the 2004-2026 releases (46,272 fumble-text rows):

    * a capital "Fumble" is the scoring-summary noun, not the verb: "Darron Lee 61 Yd Fumble
      Return" captured "Yd" (490 rows) and "X Fumble Recovery in End Zone" the recoverer. Such a
      line names only the returner, so the legacy fallback (which reads him as the fumbler) is off,
      and a bare "Yd" off the lowercase "61 Yd fumble recovery" is no name.
    * the subject of "<X> fumble(d) by <Y>" is the team or the yard line ("Wildcats fumble by
      Darren Sproles (KSU)", stats.ncaa "to the WYO08 fumbled by #13 C.Purdy", spaced "to the TU 10
      fumbled by"). Y is taken only in the whole-name shapes (2004's "fumble by Y (TEAM)", a #NN
      jersey before it, "Last,First"): the stats.ncaa team placeholder ("fumbled by Navy at",
      "fumbled by Old Dominion at TU 10", "fumbled by Miami (FL) at") stays null, and so does a player
      named there without a jersey, who cannot be told from the placeholder.
    * the carrier is not read past a lateral, a hand-on chain ("A rush for 20 yards, B for 11 yards,
      fumbled" is B's, which ``legacy`` keeps).
    * a 2009-16 review note is not the play ("Ruling on field of a fumble was reviewed and overturned"): with
      no fumble left ahead of it, nobody fumbled. A fumble told ahead of the note stood, on the one released
      row that has both (313370228010, "fumbled, ... overturned (runner originally ruled down by contact)").
    * "for a SAFETY TEAM fumbled", "for a TD Ladevin Fair fumbled": the score tag is no part of the name.
    * stats.ncaa's replay text keeps the overturned call after the ruling ("... CALL OVERTURNED.
      (Original Play: ... fumbled by #0 C.Bell ...)", 2023's "(OVERTURNED PLAY: ...)"): only the
      ruling is read, and the legacy fallback is off, so an overturned fumble names nobody.
    """
    review = _REVIEW_TAIL_RE
    ruling = text.str.replace(review, "").str.replace(_REVIEW_NOTE_RE, "")
    before = (
        r"(?i)(?:for a (?-i:SAFETY|TD)\s+)?(?:#\d+\s+)?(" + _FUMBLER_NAME + r")\s+(?-i:fumbled?|FUMBLED?)(\s+by\b)?"
    )
    # stats.ncaa's subject is the yard line, joined ("to the WYO08 fumbled by") or spaced ("to the TU 10 fumbled by")
    subject_is_not_fumbler = ruling.str.extract(before, 2).is_not_null() | ruling.str.contains(
        r"(?-i:[A-Z][A-Za-z&.]*) \d{1,2}\s+(?-i:fumbled?|FUMBLED?)\s+by\b"
    )
    lf = r"^(?-i:Jr|Sr|II|III|IV|V)\.?$"  # "fumble by Dix, Jr.,Stephen": a suffix is no first name
    last_first = pl.when(ruling.str.extract(_FUMBLER_LAST_FIRST, 2).str.contains(lf) == False).then(  # noqa: E712
        pl.concat_str(
            [ruling.str.extract(_FUMBLER_LAST_FIRST, 2), ruling.str.extract(_FUMBLER_LAST_FIRST, 1)], separator=" "
        )
    )
    # the carrier is read before the first "fumble" only: "..., fumbled, recovered by B, returned by B" is A's fumble
    head = ruling.str.extract(r"(?i)^(.*?)fumble", 1)
    carrier = pl.coalesce([head.str.extract(c, 1) for c in _FUMBLE_CARRIERS])
    after = r"(?i)fumbled? by\s+(?:#\d+\s+)?(" + _FUMBLER_NAME + ")"
    after_whole = r"(?i)fumbled? by\s+#\d+\s+(" + _FUMBLER_NAME + r")|fumble by\s+(" + _FUMBLER_NAME + r")\s*\("
    summary = (
        r"(?i)\d+\s+(?:yds?|yards?)\.?\s+(?:pass\s+)?fumble\s+(?:return|recovery)|fumble\s+return\s+\d+"
        r"|returned\s+(?:a\s+|the\s+)?fumble|recovery\s+of\s+fumble"
        r"|fumble\s+recovery\s+in\s+(?:the\s+)?end|recovered\s+fumble\s+in\s+(?:the\s+)?end"
    )
    named = ruling.str.extract(before, 1)
    return (
        pl.when(subject_is_not_fumbler)
        .then(pl.coalesce(ruling.str.extract(after_whole, 1), ruling.str.extract(after_whole, 2), last_first))
        .otherwise(
            pl.coalesce(
                pl.when(named.str.contains(r"^(?:Yds?|Yards?|SAFETY|TD)$") == False).then(named),  # noqa: E712
                last_first,
                ruling.str.extract(after, 1),
                # the legacy chain reads the whole text's first "fumble" window: not on a summary line, a
                # replay (ESPN's own lead-in can carry the overturned fumble: "pass complete to for 7 yds
                # fumbled, ..." ahead of "The previous play is under review"), or behind a score tag or
                # unit ("for a SAFETY fumbled")
                pl.when(
                    (ruling.str.contains(summary) == False)  # noqa: E712
                    & (text.str.contains(review) == False)  # noqa: E712
                    & ruling.str.contains(r"(?i)fumble")
                    & named.is_null()
                ).then(
                    pl.coalesce(
                        # a lateral hands the ball on: no carrier, and none past a hand-on chain ("A rush for 20 yards, B for 11 yards, fumbled": B's)
                        pl.when(
                            (ruling.str.contains(r"(?i)\blateral") == False)  # noqa: E712
                            & (
                                head.str.contains(r",\s*" + _FUMBLER_NAME + r"\s+for\s+(?:-?\d|no gain|a loss)")
                                == False
                            )
                            & (carrier.str.to_lowercase() != "team")
                        ).then(carrier),
                        # the 25-character window cuts names and clauses ("h Brown rush", "of", "acked"):
                        # only a capture that starts a word in capitals can be a name
                        pl.when(legacy.str.contains(r"^\s*[A-Z]")).then(legacy),
                    )
                ),
            )
        )
    )


def _int_play_dtypes(plays: pl.DataFrame) -> list[pl.Expr]:
    """Type back to its documented integer a column the returns table documents as one that arrived as a float.

    pandas stores an int column with any missing cell as float64, so ``json_normalize`` hands back
    ``period.number``, ``start.yardLine``, ``start.yardsToEndzone`` and the like as Float64 when any play
    leaves the key empty (a Fox-adapted or sparse game). polars 2.0's ``is_in([2, 3])`` raises on a Float64
    column checked against an integer list instead of coercing, and a Float64 yard line turns every column
    derived from it Float64 too. A column that arrived as an integer is left alone, and so is one holding a
    value the cast would change (a fraction, inf, out of range): polars truncates 1.5 to 1 without an error.
    """
    documented = _empty_from_schema("autodoc/cfb/normalize_pbp_columns").schema
    casts = []
    for c, t in documented.items():
        if not (t.is_integer() and c in plays.columns and plays.schema[c].is_float()):
            continue
        values = plays[c].drop_nulls()
        moved = values.cast(t, strict=False)
        if moved.null_count() == 0 and moved.cast(values.dtype).equals(values):
            casts.append(pl.col(c).cast(t))
    return casts


def _drive_dtypes(plays: pl.DataFrame) -> list[pl.Expr]:
    """C-L5 / R980-1: type every ``drive.*`` column a game's drives never carry (all null, dtype ``Null``).

    ``json_normalize`` builds such a column for any drive key no drive in the game has (no ``end`` block in
    2005, no ``start.clock`` in 39 games, no ``team`` in 2); each gets the type the returns table documents.
    A column that arrived typed is left alone.
    """
    documented = _empty_from_schema("autodoc/cfb/normalize_pbp_columns").schema
    return [
        pl.col(c).cast(t) for c, t in documented.items() if c.startswith("drive.") and plays.schema.get(c) == pl.Null
    ]


def _prepare_plays(drives: _Mapping[str, dict[str, object] | list[dict[str, object]]]) -> pl.DataFrame:
    """Flatten in feed order, normalize dtypes and text, and discard repeated snapshots."""
    plays = _flatten_drives(drives, current_last=True)
    plays = plays.with_columns(_int_play_dtypes(plays))
    plays = plays.with_columns(_drive_dtypes(plays))
    return _clean_feed(plays)


#: "JIMMERSON, A. rush up middle for 5 yards to the USM9, fumble forced by": stats.ncaa.org's runs before 2021 say where
#: they went, and so do a few ESPN safeties ("rush over left guard for a loss of 1 yard").
_RUN_WITH_HOLE_RE = (
    r"\brush (?:(?:up|over|around|the|left|right|middle|end|guard|tackle|reverse|quarterback|keeper|scramble|draw|play"
    r"|option|sneak) ){1,4}for\b"
)
_VENDOR_RUN_NO_GAIN_RE = r"\b(?:rushed|scrambles) (?:[^.(]*? )?for no gain\b"
# A completion in their short form: "J.Daniels complete to M.Pittman." (CBS, Fox), "passed to Tre Harris for 3 yard gain".
_VENDOR_COMPLETE_RE = r"[\w'\-] complete to [A-Z]|\bpassed to (?:[A-Z]|ncaaf\.p\.)|\bCatch made by\b"
_COMPLETE_RE = "(?i:pass complete)|" + _VENDOR_COMPLETE_RE
#: Fouls by the offense that wipe out a catch: accepted in its end zone, the foul is the safety. After an illegal
#: forward pass the catch stands.
_WIPES_OUT_CATCH_RE = (
    r"(?i)\b(?:holding|chop block|cut block|clipping|tripping|block in the back|hands to the face"
    r"|illegal (?:low )?block|illegal (?:cut|use of hands))"
)


def _catch_wiped_out() -> pl.Expr:
    """An accepted foul of :data:`_WIPES_OUT_CATCH_RE`. Only the NCAA says "NO PLAY" as well; CBS has "PENALTY on
    UK-L.Heard Offensive Holding 10 yards accepted. SAFETY."."""
    # a period after each foul's own clause, so one foul's "declined" can't reach back to another's
    clauses = pl.col("text").str.replace_all(r"PENALTY|Penalty,|accepted", ". ")
    declined = _WIPES_OUT_CATCH_RE + r"(?:\([^)]*\)|[^.(])*?declined"
    return clauses.str.replace_all(declined, "").str.contains(_WIPES_OUT_CATCH_RE)


# Fox and CBS names, "N.Weishar", "E.St.Brown" or "C.Van Andel", and who threw to whom: "B.Wimbush complete to N.Weishar. N.Weishar
# runs 12 yards for a touchdown." (2017-20), "J.Milroe pass complete. Catch made by K.Law for 22 yards. TOUCHDOWN."
_VENDOR_NAME = r"[A-Z][\w'\-]*(?:\.(?:(?:Van|Von|Vander|De|Del|Der|Den|La|Le|Di|Da|Dos|St|El) )*[A-Z][\w'\-]*)+(?: (?:Jr|Sr)\.?| I{2,3}\b| IV\b)?"
_VENDOR_PASSER_RE = (
    r"^("
    + _VENDOR_NAME
    + r") (?:steps back to pass\. (?:"
    + _VENDOR_NAME
    + r" )?)?(?i:(?:pass (?:(?:short|deep|left|right|middle) )*)?(?:in)?complete)\b"
)
# "J.McCarthy pass complete to RUT End Zone. Catch made by D.Edwards at RUT End Zone."
_VENDOR_END_ZONE_CATCH_RE = r"\bcomplete to [A-Z]+ End Zone\. Catch made by (" + _VENDOR_NAME + r")"
# "K.Eleby scrambles, runs ob at BYU 48 for 6 yards."
_VENDOR_SCRAMBLER_RE = r"^(" + _VENDOR_NAME + r") scrambles,"
_VENDOR_SHORT_RECEIVER_RE = r"^" + _VENDOR_NAME + r" complete to (" + _VENDOR_NAME + r")(?:\.|,|$| )"
# Their extra points: "N.McCord extra point is GOOD." (Fox, CBS) and "(Jared Sackett made PAT)" (Yahoo).
# The name stops at a sentence: "TOUCHDOWN. T.Pelino extra point is GOOD." is T.Pelino's kick.
_VENDOR_XP_RE = (
    r"(" + _VENDOR_NAME + r"|[A-Z][\w'\-]+(?: [A-Z][\w'\-]+)*) (?i:extra point is) (?i:(good|no good|blocked|missed))\b"
)
_VENDOR_PAT_RE = r"\(([^()]+?) (made|missed) PAT\)"


#: Play types whose touchdown belongs to a returner, a recovering defender or a kick, never to
#: the passer or rusher (the "Fumble Recovery (Own) Touchdown" is the recovering player's too).
_NOT_OFFENSE_TD_TYPE_RE = r"(?i)interception|fumble|punt|kickoff|blocked|safety|defensive"


#: Penalties named for out of bounds that say nothing about where the kick went: "PENALTY ... Blocking Out Of
#: Bounds" on a fair catch (401856802), "PENALTY UCLA Return From Out Of Bounds" after a punt that did go out
#: (401752900). "Kickoff Out of Bounds" stays: that penalty is the kick going out.
_KICK_OOB_PENALTY_NAMES_RE = r"(?i)blocking out[- ]of[- ]bounds|return from out[- ]of[- ]bounds"

#: The yard-line number of a fair catch's spot: "fair catch by Kennedy McKoy at the WVirg 3",
#: "fair catch by #16 C.Cobb at ASU01". Side-free on purpose: a free kick must travel 10 yards from
#: the kicker's 35 (20 after a safety), so a number of 25 or less is the receiver's own side.
_FAIR_CATCH_SPOT_RE = r"(?i)fair (?:catch|caught)(?: by .{0,40}?)? at (?:the )?[A-Za-z&.' ()-]*?(\d+)"


def _fair_catch_spot() -> pl.Expr:
    """The yard-line number of the play's fair-catch spot (``_FAIR_CATCH_SPOT_RE``), null without one."""
    return pl.col("text").str.extract(_FAIR_CATCH_SPOT_RE, 1).cast(pl.Int64, strict=False)


#: Any "at/to <TEAM> NN" spot. The last one is where the ball came to rest: the catch, or the
#: enforcement after it ("fair catch by #85 C.Hewitt II at LU27 PENALTY ... 15 yards from LU27 to LU42").
_REST_SPOT_RE = r"(?i)\b(?:at|to) (?:the )?(?:[A-Za-z&.'()-]+ ?){1,3}?\d{1,2}\b"


#: A flag enforced to a spot after a kickoff touchback or fair catch: "... at YSU04 PENALTY NDSU Offside
#: 5 yards from YSU25 to YSU30" (2025 feed), "... at the TEXASAM 2 TEXAS A&M Penalty, Defensive Offside
#: (-5 Yards) to the NWSt 30" (2014-2024). Offsetting and declined-only fouls name no spot after the penalty.
_KICK_PENALTY_ENFORCED_RE = r"(?i)penalty.*\bto (?:the )?[A-Za-z&.'()-]+ ?\d{1,2}\b"


def _last_spot_number() -> pl.Expr:
    """The yard-line number of the last ``_REST_SPOT_RE`` spot in the play's text, null without one."""
    return (
        pl.col("text").str.extract_all(_REST_SPOT_RE).list.last().str.extract(r"(\d+)$", 1).cast(pl.Int64, strict=False)
    )


def _points_on_row(score_col: str) -> pl.Expr:
    """What one team's best score so far gained on the row (0 before its first score, 0 on a feed drop)."""
    best = pl.col(score_col).cum_max().forward_fill().fill_null(0)
    return best - best.shift(1, fill_value=0)


#: An enforced foul's yardage: the vendor's "10 yards from TTU27 to TTU37", 2014-24's "15 yards to the GT6" /
#: "(15 Yards) to the OKLAST31", "10 yards after the change of possession", 2005-13's "penalty 10 yard holding", and
#: Fox's "10 yards, accepted" and CBS's "2 yards accepted" (ESPN writes neither beside a declined foul). A
#: "penalty 0 yard" foul counts only when the text says "accepted": without it, it is half of an offsetting pair whose
#: "off-setting" the feed cut off.
_PENALTY_ENFORCED_RE = (
    r"(?i)\b\d{1,3} (?:yards?|yds?) (?:from|to|after the)\b|\(-?\d{1,3} yards?\)"
    r"|\bpenalty [1-9]\d{0,2} (?:yards?|yds?)\b|\bpenalty 0 (?:yards?|yds?)\b[^,]*\baccepted\b"
    r"|\b\d{1,3} yards?,? accepted\b"
)
#: 2005-13 can list the accepted foul first: "SMU penalty 13 yard personal foul accepted, SMU penalty ... declined."
_PENALTY_ACCEPTED_CLAUSE_RE = r"(?i)\bpenalty \d{1,3} (?:yards?|yds?)\b[^,]*\baccepted\b"
_NOT_ENFORCED_RE = r"(?i)declined|off-?set"  # "offsetting"; Fox and CBS write "offset"


def _penalty_enforced() -> pl.Expr:
    """Whether a play with a declined / offsetting foul also enforces one (so its ``yds_penalty`` is not 0).

    Read from the ruling, without a review's "(Original Play: ...)" / "(OVERTURNED PLAY: ...)" note. A foul is
    enforced when some "PENALTY" clause states enforcement yardage and is not itself declined or offsetting
    (2014-24 lists the enforced foul first: "PENALTY GT pass interference ... 15 yards to the GT6, ..., PENALTY GT
    roughing passer declined."); when the text after the last "declined" / "offsetting" does (the vendor's one
    clause for two fouls: "PENALTY COLO Holding declined COLO Holding (#20 C.Thomas) 10 yards from TTU27 to
    TTU37"), less an offsetting foul's own "(-13 Yards)"; or, in 2005-13, when a comma clause says
    "penalty N yard ... accepted" (an offsetting pair is "0 yard ... off-setting accepted", which does not count).
    A ruling that names no "declined" / "offsetting" itself (only the stripped note does) has no such tail.
    """
    text = pl.col("text").fill_null("").str.replace(r"(?is)\s*\((?:Original|OVERTURNED) Play:.*$", "")
    after_last = text.str.contains(_NOT_ENFORCED_RE) & (
        text.str.replace(r"(?is)^.*(?:declined|off-?set(?:ting)?)", "")
        .str.replace(r"(?i)^\W*\(-?\d{1,3} yards?\)", "")
        .str.contains(_PENALTY_ENFORCED_RE)
    )
    clause = pl.element()
    penalty_clause = (
        text.str.replace_all(r"(?i)\bpenalty\b", "\x1f")
        .str.split("\x1f")
        .list.slice(1)
        .list.filter(clause.str.contains(_PENALTY_ENFORCED_RE) & ~clause.str.contains(_NOT_ENFORCED_RE))
        .list.len()
        > 0
    )
    accepted = (
        text.str.split(",")
        .list.filter(clause.str.contains(_PENALTY_ACCEPTED_CLAUSE_RE) & ~clause.str.contains(_NOT_ENFORCED_RE))
        .list.len()
        > 0
    )
    return after_last | penalty_clause | accepted


#: An overturned call's note, to its own closing parenthesis: "(Original Play: (02:14) ... (#22 ...) PENALTY ...)".
#: Not the older "(OVERTURNED PLAY: ...)": ESPN's box keeps the yards of one of its two 2021 fouls, and is over us on
#: the other.
_OVERTURNED_NOTE_RE = r"(?i)\(Original Play:(?:[^()]|\((?:[^()]|\([^()]*\))*\))*\)?"


def _penalty_accepted() -> pl.Expr:
    """Whether a penalty row counts as one of its team's penalties, as ESPN's box counts them (owner, 2026-12-16).

    A flagged row whose foul was neither declined nor offsetting, or one that declines / offsets a foul and enforces
    another (:func:`_penalty_enforced`), charged to ``penalized_team``. The team box's ``penalties`` and
    ``penalty_yards``, the situational penalties and ``tools/validation/checks/boxscore_parity.py`` all read this, so
    the published count is the one the check grades. It reads college text only: on an NFL frame the situational stats
    count with ``nfl_pbp._nfl_enforced_fouls`` instead.

    The feed can list the enforced foul again as the next row ("PENALTY WIS Offside declined ORE Personal Foul 15
    yards from WIS05 to WIS20", then "PENALTY ORE Personal Foul 15 yards from WIS05 to WIS20"): the plain row counts
    it, the mixed one does not. The next row repeats it when it gives the same enforcement spots, or names the same
    foul and player ("PENALTY WSU Personal Foul (#17 J.Smith)"). When the next row is a mixed one too, it repeats it
    when both open with the same two fouls, whatever the yards: 401858252 gives "PENALTY Syr Offside declined Syr Face
    Mask" at 2 yards, then at 15, then the face mask alone, and only that last row counts (the one such run of
    2004-2026). A plain row is listed again when the next one gives the same clause (team, foul, player, yards and spots),
    each names one foul, and either is the bare "PENALTY ..." line; a whole play filed twice is not this rule's to drop,
    nor is a repeat with other words, no yards or a row between. The last row of a run always counts. So apply this in
    play order, before any other cut.

    A foul named only in an overturned call's note (:data:`_OVERTURNED_NOTE_RE`) went with the call, and a review's own
    label, "Penalty enforcement", is no foul.
    """
    return (
        pl.struct("penalty_flag", "penalty_declined", "penalty_offset", "text")
        .map_batches(_penalty_accepted_rows, return_dtype=pl.Boolean)
        .alias("penalty_accepted")
    )


def _penalty_accepted_rows(plays: pl.Series) -> pl.Series:
    """:func:`_penalty_accepted` over a struct of the four columns it reads, in play order.

    Worked out in steps so each text pattern runs once: written as one expression, polars evaluates the shared parts
    again at every mention. Only a flagged row's text can matter, so the others are left null.
    """
    flagged = (pl.col("penalty_flag") == True).fill_null(False)  # noqa: E712
    disposed = ((pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)).fill_null(False)  # noqa: E712
    df = plays.struct.unnest().with_columns(
        flagged=flagged, disposed=disposed, text=pl.when(flagged).then(pl.col("text").cast(pl.Utf8))
    )
    df = df.with_columns(
        line=pl.col("text").fill_null("").str.replace_all(r"\s+", " ").str.strip_chars(),
        team_text=_penalty_team_text(),
        enforced=_penalty_enforced(),
        foul=pl.col("text").str.extract(r"PENALTY ([A-Z][^()]*\([^)]+\))", 1),
    )
    line, ruling = pl.col("line"), pl.col("ruling")
    df = df.with_columns(ruling=line.str.replace_all(_OVERTURNED_NOTE_RE, "").str.replace_all(r' - "[^"]*"', ""))
    both = r"PENALTY ([A-Z][^()#,;]* declined [A-Z][^()#,;\d]*(?:\([^)]*\))?)"
    df = df.with_columns(
        spot=pl.col("team_text").str.extract(r"(?i)\b(\d{1,3} yards? from [^,;]*?\d{1,2} to [^,;]*?\d{1,2})\b", 1),
        clause=ruling.str.extract(r".*PENALTY (.*)$", 1).str.extract(
            r"^(.*?\d{1,3} yards? from [^,;]*?\d{1,2} to [^,;]*?\d{1,2})\b", 1
        ),
        one=ruling.str.count_matches("PENALTY") == 1,
        bare=line.str.contains(r"^(?:\(\d{1,2}:\d\d\) )?PENALTY\b"),
        lead=line.str.extract(both, 1).str.strip_chars(),
        note_only=line.str.contains("(?i)penalty") & ~ruling.str.contains("(?i)penalty"),
    ).with_columns(
        plain=pl.col("flagged") & ~pl.col("disposed") & ~pl.col("note_only"),
        mixed=pl.col("flagged") & pl.col("disposed") & pl.col("enforced"),
    )

    def again(name: str) -> pl.Expr:
        """The next row gives the same value."""
        return pl.col(name) == pl.col(name).shift(-1)

    plain, mixed, one, bare = (pl.col(c) for c in ("plain", "mixed", "one", "bare"))
    repeated = plain.shift(-1) & again("clause") & (one & one.shift(-1)) & (bare | bare.shift(-1))
    same_foul = pl.col("text").str.contains(pl.col("foul").shift(-1), literal=True)
    listed_again = (plain.shift(-1) & (again("spot") | same_foul)) | (mixed.shift(-1) & again("lead"))
    return df.select(
        (plain & ~repeated.fill_null(False)) | (mixed & ~listed_again.fill_null(False)),
    ).to_series()


def _side_named_by_nickname() -> pl.Expr:
    """The fouling side ("home" / "away") in 2004's texts, which name it by nickname alone; null for any other text.

    The nickname has to be exactly one team's, today's or its 2004 one (:data:`_NICKNAMES_2004`). When both teams share
    it (two Tigers) the ball decides: it moved against the side that fouled. Null when neither settles it.
    """

    def squash(e: pl.Expr) -> pl.Expr:
        return e.str.to_uppercase().str.replace_all(r"[^A-Z0-9]", "")

    name = squash(pl.col("text").str.extract(_PENALTY_ON_NICKNAME, 1))
    home, away = (
        pl.any_horizontal(
            name == squash(pl.col(f"{side}TeamMascot")),
            name == pl.col(f"{side}TeamId").replace_strict(_NICKNAMES_2004, default=None, return_dtype=pl.Utf8),
        ).fill_null(False)
        for side in ("home", "away")
    )
    lost = pl.col("end.yardsToEndzone") - pl.col("start.yardsToEndzone")
    kept_ball = pl.col("start.pos_team.id") == pl.col("end.pos_team.id")
    home_ball = pl.col("start.pos_team.id") == pl.col("homeTeamId")
    return (
        pl.when(home & ~away)
        .then(pl.lit("home"))
        .when(away & ~home)
        .then(pl.lit("away"))
        .when(home & away & kept_ball & (lost != 0))
        .then(pl.when(home_ball == (lost > 0)).then(pl.lit("home")).otherwise(pl.lit("away")))
    )


def _penalty_team_text() -> pl.Expr:
    """The text the penalized-team resolver reads: on a declined / offsetting play that enforces another foul
    (:func:`_penalty_enforced`), that foul's clause, so the team whose foul was enforced is penalized (owner,
    2026-12-15); else the whole text.

    The clause is the first "PENALTY" clause that states enforcement yards and is not declined or offsetting
    ("PENALTY NIU offside defense declined, PENALTY NIU pass interference 15 yards to the PC43"), else the text after
    the last "declined" / "offsetting" when it does ("PENALTY TECH Holding declined LSU Personal Foul ... 25 yards
    from TECH34 to TECH39", "... declined, Ohio St penalty 15 yard unsportsmanlike conduct ... accepted"), else
    2005-13's comma clause "TEAM penalty N yard ... accepted". The first two are read as "PENALTY <clause>".
    """
    text = pl.col("text").fill_null("").str.replace(r"(?is)\s*\((?:Original|OVERTURNED) Play:.*$", "")
    clause = pl.element()
    penalty_clause = (
        text.str.replace_all(r"(?i)\bpenalty\b", "\x1f")
        .str.split("\x1f")
        .list.slice(1)
        .list.filter(clause.str.contains(_PENALTY_ENFORCED_RE) & ~clause.str.contains(_NOT_ENFORCED_RE))
        .list.first()
    )
    after_last = (
        text.str.replace(r"(?is)^.*(?:declined|off-?set(?:ting)?)", "")
        .str.replace(r"(?i)^\W*\(-?\d{1,3} yards?\)", "")
        .str.strip_chars_start(" ,.;")
        # 2023-24: "... declined Before the snap, HOU Illegal Substitution enforced 5 yards from ..."
        .str.replace(r"(?i)^before the snap,?\s*", "")
    )
    # the ruling itself names no marker when its declined foul sits in a stripped review note: no clause then
    has_marker = text.str.contains(_NOT_ENFORCED_RE)
    accepted = (
        text.str.split(",")
        .list.filter(clause.str.contains(_PENALTY_ACCEPTED_CLAUSE_RE) & ~clause.str.contains(_NOT_ENFORCED_RE))
        .list.first()
    )
    # a clause that does not open with a team ("RIC Offside declined 15 yards from UL 09") names no team: the whole
    # text is read then, as before
    penalty_clause = penalty_clause.str.strip_chars_start()
    team_first = r"^[A-Z]"
    enforced_clause = pl.coalesce(
        pl.when(penalty_clause.str.contains(team_first)).then(pl.lit("PENALTY ") + penalty_clause),
        pl.when(has_marker & after_last.str.contains(_PENALTY_ENFORCED_RE) & after_last.str.contains(team_first)).then(
            pl.lit("PENALTY ") + after_last
        ),
        accepted,
    )
    two_dispositions = (pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)  # noqa: E712
    return (
        pl.when(two_dispositions.fill_null(False) & _penalty_enforced())
        .then(pl.coalesce(enforced_clause, pl.col("text")))
        .otherwise(pl.col("text"))
    )


def _strip_presentational_tokens(name_expr: pl.Expr) -> pl.Expr:
    """Remove formation tags and the jersey number from an extracted name.

    The play text carries presentational tokens that are not part of anyone's
    name. ``cleaned_text`` already strips them for the verb-anchored parsers,
    but the player-name captures read raw ``text`` -- so whatever survives the
    capture window lands in the box score verbatim.

    This only affects the regex FALLBACK: when ESPN supplies a participant the
    join overwrites the name entirely. It matters where ESPN does not -- that
    feed had a null passer on 96 of 210 plays for game 401896383, which is how
    "No Huddle-Shotgun #1 C.Parker" reached the passing table as a third
    quarterback alongside the same player's real line.
    """
    return (
        name_expr.str.replace(_CLOCK_PREFIX, "")
        .str.replace(_FORMATION_PREFIX, "")
        .str.replace(_CLOCK_PREFIX, "")
        .str.replace(_JERSEY_PREFIX, "")
        .str.strip_chars()
    )


#: A play-text artifact masquerading as a name if it contains one of these as a
#: whole word (real surnames effectively never do). Used to null garbage
#: extractions like "bea loss of" / "for a loss" before the roster id-join.
_PLAYER_NAME_GARBAGE = re.compile(
    r"(?i)\b(loss|gain|yards?|incomplete|penalty|fumbled|sacked|touchdown|kickoff|punt|return|hurried by|QB)\b"
)

#: ESPN's pre-2014 play text renders a name as ``"Player Name (TEAM)"`` --
#: e.g. ``"Bryan Randall (VT) pass incomplete to the right side."``. The rusher
#: capture strips the parenthetical but the passer capture keeps it, and
#: :func:`_norm_player_name` then folds it into the join key
#: (``"matt ryan bc" != "matt ryan"``), so every 2004 passer failed the roster
#: id-join. Stripping a trailing ``(ABBR)`` at the shared cleanup chokepoint
#: fixes the emitted name column AND the join in one place.
_PLAYER_NAME_TEAM_SUFFIX = re.compile(r"\s*\([A-Za-z][\w&'.\- ]{0,11}\)\s*$")

#: A clause the regex name capture ran into, cut unconditionally: none of these can be part
#: of a person's name (lowercase connectives, ESPN's glued "tackled"/"fumble", the clock and
#: holder tags). The 25-30 character captures stop mid-clause, so the tail is a fragment --
#: "Tommylee Lewistackled b", "Kevonte Martin-Manley for", "L.Webb (H: #19 S.Ashb" -- that the
#: end-anchored narrative-tail rule never matched. 15% of 2007-13 kickoff returners and 19% of
#: 2020-26 fumblers carried one in the published data.
_PLAYER_NAME_CLAUSE_CUT = (
    # connectives end at whitespace or the end, not \b: "\b" fires at an apostrophe, so "to\b"
    # would cut a lowercase-typo "henry to'oto'o"
    r"(?:(?i:tackled)|(?i:fumble)|(?i:,\s*clock)|\s+\(H:"
    r"|\s+(?:to|at|in the|for|by|blocked|returned|recovered|the middle)(?:\s|$)"
    r"|,\s*(?:forced|recovered|returned|lateral|up)(?:\s|$)|\.\s+Downed(?:\s|$)|\s+\d+\s+Yd(?:\s|$)).*$"
)
#: A capture that starts in a clause is no name at all ("to the MiaOh 21", "by Darrell Taylor",
#: "up the middle"); a leading clock tag ("Clock 07:50, Kevin Kolb") is dropped.
_PLAYER_NAME_CLAUSE_LEAD = (
    r"^(?:(?i:clock)\s+\d{1,2}:\d{2},\s*"
    r"|(?:to|by|at|for|in|the|up|lateral|complete|incomplete|direct|from|returned|recovered|fumbled|muffed)"
    r"(?:\s|$).*$)"
)
#: After the cut, a name holding a digit (a spot such as "WAS30"), ESPN's "N/A" placeholder, a
#: single character, or ESPN's literal play text "null" (401628559's blocked punt, C-L6) is not a name.
_PLAYER_NAME_NOT_A_NAME = r"\d|^N/A(?:[\s,.]|$)|^.$|^null$"

#: Narrative tails that bleed into a captured name where the extraction regex
#: has no stopword boundary: pass-direction phrases (``"Russell Wilson deep
#: out"``, ``"Dominique Davis screen"``) and missing-space concatenations in
#: ESPN's own text (``"Raynard Hornetackled by"``). Anchored to end-of-string
#: and matched without a leading word boundary so the concatenated form sheds
#: the tail and keeps the surname.
_PLAYER_NAME_TAIL = re.compile(
    r"(?i)\s*(?:tackled\s+by|pushed\s+out\s+of\s+bounds|ran\s+out\s+of\s+bounds"
    r"|deep\s+(?:left|right|middle|out)|short\s+(?:left|right|middle)"
    r"|sideline|crossing|screen|middle|scramble)\s*\.?\s*$"
)


def _norm_player_name(name: str | None) -> str:
    """Normalize a player name for roster matching.

    ASCII-folds, lowercases, drops punctuation + generational suffixes
    (Jr/Sr/II/III/IV/V), and collapses whitespace. Returns ``""`` for empty or
    the ``"Team"`` sentinel so they never match a roster entry.
    """
    if not name or name == "Team":
        return ""
    s = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode()
    s = s.lower().strip().rstrip(".")
    s = re.sub(r"\b(jr|sr|ii|iii|iv|v)\b\.?", "", s)
    s = re.sub(r"[^a-z0-9 ]", "", s)
    return re.sub(r"\s+", " ", s).strip()


from sportsdataverse.cfb import _end_state, _play_metrics, _scores, _yardage
from sportsdataverse.cfb._end_state import _in_same_half
from sportsdataverse.cfb._yardage import (
    _RETURNER_STEPPED_OUT_RE,
    _SHORT_BLOCKED_FG_RE,
    _SHORT_BLOCKED_PUNT_RE,
    _SHORT_FUMBLE_RE,
    _SHORT_KICKOFF_RETURN_RE,
    _SHORT_PUNT_RETURN_RE,
    _VENDOR_RUN_RE,
    _fumble_return_by_spots as _fumble_return_by_spots,
    _is_fair_catch,
    _punt_for_yards,
    add_yardage as _add_yardage,
)
from sportsdataverse.cfb._play_labels import classify_plays as _classify_plays
from sportsdataverse.cfb._wp_derivation import (
    _apply_wp_derivation,
    _first_shootout_period,
    _next,
    _ot_no_touchdown_before,
)
from sportsdataverse.cfb.model_vars import (
    CFB_KICKOFF_START_IS_KICK_SPOT_FROM,
    defense_score_vec,
    end_change_vec,
    ep_class_to_score_mapping,
    ep_end_columns,
    ep_final_names,
    ep_start_columns,
    ep_start_touchback_columns,
    CFB_ESPN_TRY_ON_TD_ROW_FROM,
    CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM,
    CFB_MODEL_ERA_CUTS,
    OT_SHOOTOUT_FROM_PERIOD,
    OT_SHARED_TIMEOUT_FROM,
    MEDIA_TIMEOUT_FROM,
    VENDOR_FEED_FROM,
    TWO_MINUTE_TIMEOUT_FROM,
    int_vec,
    cfb_kickoff_out_of_bounds_spot_expr as cfb_kickoff_out_of_bounds_spot_expr,
    kickoff_turnovers,
    kickoff_vec,
    normalplay,
    offense_score_vec,
    penalty,
    punt_vec,
    qbr_vars,
    scores_vec,
    cfb_touchback_yardline_expr,
    turnover_vec,
    wp_end_columns,
    wp_final_names,
    wp_naive_end_columns,
    wp_naive_final_names,
    wp_naive_start_columns,
    wp_naive_start_touchback_columns,
    wp_start_columns,
    wp_start_touchback_columns,
)
from sportsdataverse._codegen_runtime import _download_json, _empty_from_schema, _with_play_id
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import DefaultOddsWarning as _DefaultOddsWarning  # private alias: cfb_pbp is star-imported
from sportsdataverse.errors import PlayOrderWarning as _PlayOrderWarning  # private alias, as above
from sportsdataverse.errors import NoDataError as _NoDataError  # private alias, as above

ep_model_file = _cfb_resource_filename("sportsdataverse", "cfb/models/ep_model.ubj")
wp_spread_file = _cfb_resource_filename("sportsdataverse", "cfb/models/wp_spread.ubj")
wp_naive_file = _cfb_resource_filename("sportsdataverse", "cfb/models/wp_naive.ubj")
qbr_model_file = _cfb_resource_filename("sportsdataverse", "cfb/models/qbr_model.ubj")
cp_model_file = _cfb_resource_filename("sportsdataverse", "cfb/models/cfb_cp_model.ubj")
cp_air_yards_model_file = _cfb_resource_filename("sportsdataverse", "cfb/models/cfb_cp_model_air_yards.ubj")
xpass_model_file = _cfb_resource_filename("sportsdataverse", "cfb/models/xpass_model.ubj")

ep_model = Booster({"nthread": _xgb_threads()})  # init model
ep_model.load_model(ep_model_file)

wp_model = Booster({"nthread": _xgb_threads()})  # init model
wp_model.load_model(wp_spread_file)

# Spread-free win-probability booster (12-feat = wp_final_names minus spread_time).
wp_naive_model = Booster({"nthread": _xgb_threads()})  # init model
wp_naive_model.load_model(wp_naive_file)

qbr_model = Booster({"nthread": _xgb_threads()})  # init model
qbr_model.load_model(qbr_model_file)

# Completion-probability booster (8-feat, binary:logistic) -> cp / cpoe.
cp_model = Booster({"nthread": _xgb_threads()})  # init model
cp_model.load_model(cp_model_file)

# Completion-probability booster with throw depth (11-feat) -> cp / cpoe on the
# plays that have air yards. See CP_AIR_YARDS_FEATURES and __process_cpoe.
cp_air_yards_model = Booster({"nthread": _xgb_threads()})  # init model
cp_air_yards_model.load_model(cp_air_yards_model_file)

# Expected-pass booster (7-feat, binary:logistic) -> xpass / pass_oe.
xpass_model = Booster({"nthread": _xgb_threads()})  # init model
xpass_model.load_model(xpass_model_file)

from sportsdataverse.cfb.model_cards import card_features as _card_features
from sportsdataverse.cfb._refiled_plays import drop_refiled_plays as _drop_refiled_plays
from sportsdataverse.cfb._team_codes import EXACT_TEAM_CODES as _EXACT_TEAM_CODES
from sportsdataverse.cfb._team_codes import FEED_TEAM_CODES as _FEED_TEAM_CODES
from sportsdataverse.cfb._team_codes import SETTLED_OPPONENTS as _SETTLED_OPPONENTS
from sportsdataverse.cfb.cfb_wp_overtime import (
    adjust_wp as _adjust_wp,
    infer_second_possession as _infer_second,
    ot_drive_ep as _ot_drive_ep,
    ot_drive_rows as _ot_drive_rows,
    ot_first_scored as _ot_first_scored_expr,
    ot_first_team as _ot_first_team,
    ot_forced_two_point as _ot_forced_two_point,
    ot_possession_over_wp as _ot_possession_over_wp,
    ot_shootout_attempt_wp as _ot_shootout_attempt_wp,
    ot_shootout_wp as _ot_shootout_wp,
    ot_touchdown_wp as _ot_touchdown_wp,
    tie_value as _tie_value,
)


def _play_array(value: object) -> np.ndarray:
    """Preserve the source dtype, including nullable overtime masks."""
    if not isinstance(value, np.ndarray):
        raise TypeError(f"expected a play array, got {type(value).__name__}")
    return value


def _summary_block(value: object) -> dict | None:
    if value is not None and not isinstance(value, dict):
        raise TypeError(f"expected a summary dictionary or None, got {type(value).__name__}")
    return value


def _ot_drive_ep_on(play_df: pl.DataFrame, state: tuple[str, str, str], ep: np.ndarray) -> np.ndarray:
    """``ep`` with each overtime drive row (:func:`ot_drive_rows`) replaced by the drive model at the
    ``state`` columns (yards to goal, down, distance); a row with no yards to goal (the drive model's
    NaN) keeps ``ep``."""
    is_ot = play_df.select(_ot_drive_rows(pl.col("period"), pl.col("season"))).to_series().to_numpy()
    ot_ep = _ot_drive_ep(*(play_df[c].cast(pl.Float64).to_numpy() for c in state))
    # keep ep's dtype (float32) so a game's regulation rows match a run without the override
    return _play_array(np.where(is_ot & ~np.isnan(ot_ep), ot_ep, ep).astype(ep.dtype))


# Feature orders come from each booster's published card, not restated here. The DMatrix
# is built from a pandas frame whose columns are renamed to these exact
# names so xgboost validates feature_names alignment.
CP_FEATURES = _card_features("cfb_cp_model")
#: The air-yards CP booster's features: the 8 game-state ones plus throw depth.
#: Kept as a superset rather than a replacement -- the extra game-state columns
#: cost ~0.002 logloss to retain and still carry information air yards do not
#: (a throw on 3rd and 18 down two scores is not the same proposition as the
#: same throw tied in the first quarter).
CP_AIR_YARDS_FEATURES = CP_FEATURES + ["air_yards", "pass_is_middle", "qb_hurry"]
XPASS_FEATURES = _card_features("xpass_model")

logger = logging.getLogger("sdv.cfb_pbp")
logger.addHandler(logging.NullHandler())

# The summary keys the pipeline reads (the raw allowlist): an absent one defaults to {} or [] so a summary saved
# verbatim from ESPN, which omits empty sections such as `videos`, processes like a fetched one (audit #26).
_SUMMARY_KEYS = (
    "boxscore",
    "format",
    "gameInfo",
    "drives",
    "leaders",
    "broadcasts",
    "predictor",
    "pickcenter",
    "againstTheSpread",
    "odds",
    "winprobability",
    "header",
    "scoringPlays",
    "videos",
    "standings",
    "injuries",
    "gameNotes",
)
_SUMMARY_DICT_KEYS = frozenset({"boxscore", "format", "gameInfo", "drives", "predictor", "header", "standings"})


def _summary_with_defaults(summary: dict) -> dict:
    """``summary`` restricted to ``_SUMMARY_KEYS`` in that order, each absent key defaulted."""
    return {k: summary[k] if k in summary else ({} if k in _SUMMARY_DICT_KEYS else []) for k in _SUMMARY_KEYS}


def _pipeline_payload(game_id: str | int, pbp_txt: dict, plays: list, adv_box_score: dict | None = None) -> dict:
    """The game payload both pipelines return (``advBoxScore`` follows ``boxscore`` once the box is built)."""
    header = pbp_txt["header"]
    payload = {
        "gameId": int(game_id),
        "plays": plays,
        "season": pbp_txt["season"],
        "week": header.get("week"),  # ESPN leaves it out of some headers (NFL sportsdataverse-py#1605)
        "gameInfo": pbp_txt["gameInfo"],
        "teamInfo": header["competitions"][0],
        "playByPlaySource": header.get("competitions")[0].get("playByPlaySource"),
        "drives": pbp_txt["drives"],
        "boxscore": pbp_txt["boxscore"],
    }
    if adv_box_score is not None:
        payload["advBoxScore"] = adv_box_score
    payload.update(
        {
            "header": header,
            "standings": pbp_txt["standings"],
            "leaders": np.array(pbp_txt["leaders"]).tolist(),
            "timeouts": pbp_txt["timeouts"],
            "homeTeamSpread": np.array(pbp_txt["homeTeamSpread"]).tolist(),
            "gameSpread": pbp_txt["gameSpread"],
            "homeFavorite": pbp_txt["homeFavorite"],
            "gameSpreadAvailable": pbp_txt["gameSpreadAvailable"],
            "overUnderAvailable": pbp_txt["overUnderAvailable"],
            "overUnder": pbp_txt["overUnder"],
            "odds_source": pbp_txt.get("odds_source"),
            **{key: pbp_txt[key] for key in ("odds_provider", "odds_line_type") if key in pbp_txt},
            "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
            "scoringPlays": np.array(pbp_txt["scoringPlays"]).tolist(),
            "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
            "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
            "videos": np.array(pbp_txt["videos"]).tolist(),
        }
    )
    return payload


def _warn_default_odds(game_id: str | int, odds_source: str, spread: float, total: float) -> None:
    """Warn that a game's EPA/WP inputs carry no market spread (W-M14): an unknown recorded as a number."""
    warnings.warn(
        f"CFB game {game_id}: no pregame spread is available (odds_source={odds_source!r}, "
        f"gameSpreadAvailable=False); EPA/WP use spread {spread} / total {total}, which no market set. "
        "Make it an error with warnings.simplefilter('error', DefaultOddsWarning).",
        _DefaultOddsWarning,
        stacklevel=3,
    )


def _qbr_weighted_mean(value: str, weight: str) -> pl.Expr:
    """Leverage-weighted mean of *value* over the plays where both it and *weight* are non-null.

    A play with no EPA keeps its weight but has no value, so dividing by every weight
    shrank the mean toward 0. cfbfastR's ``.qbr_weighted_mean`` drops those plays from
    the denominator too (cfbfastR-cran-parity-audit 06 P1-7). A group with no play carrying
    both is 0/0 = NaN (the old form gave 0.0 when the weights were there), which the QBR
    booster treats as missing, as it does R's NA. One difference remains: R averages over
    pass-or-rush plays, this over scrimmage plays, so penalty-only snaps still count here.
    """
    keep = pl.col(value).is_not_null() & pl.col(weight).is_not_null()
    w = pl.col(weight).filter(keep)
    return (pl.col(value).filter(keep) * w).sum() / w.sum()


#: The total every odds path falls back to when no provider has one (the pickcenter path used 55.0, R828-3).
_DEFAULT_TOTAL = 55.5

_FLAG_TEXT = {"true": True, "1": True, "false": False, "0": False}


def _quote_number(raw: object) -> float | None:
    """ESPN can omit value while retaining a signed display line."""
    if isinstance(raw, dict):
        for key in ("value", "alternateDisplayValue", "american"):
            line = _quote_number(raw.get(key))
            if line is not None:
                return line
        return None
    if not isinstance(raw, (int, float, str)) or isinstance(raw, bool):
        return None
    try:
        number = float(raw)
    except (ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _book_name(item: dict) -> str:
    provider = item.get("provider")
    return str(provider.get("name") or "").strip() if isinstance(provider, dict) else ""


# Named books in archived core feeds. Forecasts (AccuScore, TeamRankings,
# numberFire), consensus rows and in-game variants are not pregame books.
_PREGAME_BOOKS = (
    "espn bet",
    "draftkings",
    "draft kings",
    "caesars sportsbook",
    "caesars",
    "caesar's",
    "caesars sportsbook (colorado)",
    "caesars sportsbook (new jersey)",
    "caesars sportsbook (pennsylvania)",
    "caesars sportsbook (tennessee)",
    "westgate",
    "fanduel",
    "mgm",
    "pointsbet",
    "unibet",
    "sugarhouse",
    "wynn",
    "cg technology",
    "titanbets",
    "5dimes.eu",
    "betonline.ag",
    "bovada.lv",
    "betus.com",
)


def _book_order(item: dict) -> tuple[int, str]:
    """Use the same book even when the API returns the items in another order."""
    return _PREGAME_BOOKS.index(_book_name(item).casefold()), str(item["provider"].get("id", ""))


def _market_points(raw: object) -> float | None:
    """Reject American prices filed as points in the 2022 and 2023 core archives."""
    value = _quote_number(raw)
    return value if value is not None and abs(value) < 100 else None


def _book_line(item: dict) -> tuple[float, float | None, bool, str] | None:
    """Read the home handicap, never the odds paid on that handicap."""
    home = item.get("homeTeamOdds")
    home = home if isinstance(home, dict) else {}
    for kind in ("close", "current", "open"):
        quote = home.get(kind)
        spread = _market_points(quote.get("pointSpread")) if isinstance(quote, dict) else None
        if spread is None and kind == "current":
            spread = _market_points(item.get("spread"))
        if spread is None:
            continue
        market = item.get(kind)
        total = _market_points(market.get("total")) if isinstance(market, dict) else None
        if total is None and kind == "current":
            total = _market_points(item.get("overUnder"))
        # A negative sentinel or an impossible implied team score is no market total.
        if total is not None and total <= abs(spread):
            total = None
        return spread, total, spread <= 0, kind
    return None


def _pregame_line(items: object) -> tuple[float, float | None, bool, str, str] | None:
    """Select a single named pregame book and matching quote for historical replay."""
    if not isinstance(items, list):
        return None
    books = [i for i in items if isinstance(i, dict) and _book_name(i).casefold() in _PREGAME_BOOKS]
    for book in sorted(books, key=_book_order):
        line = _book_line(book)
        if line is not None:
            return (*line, _book_name(book))
    return None


def _optional_flag(value: object, key: str) -> bool | None:
    """A tri-state ``odds_override`` flag: a bool, ``"true"``/``"false"``/``"1"``/``"0"``, or None (unknown).

    ``bool("False")`` is True, so a string flag is read by its text; anything else raises (R895-5). A
    missing value from a pandas row (NaN, ``pd.NA``, ``NaT``) is unknown, as a missing key is (R895-7).
    """
    if value is None or isinstance(value, bool):
        return value
    if pd.api.types.is_scalar(value) and pd.isna(value):
        return None
    flag = _FLAG_TEXT.get(str(value).strip().lower())
    if flag is None:
        raise ValueError(f"odds_override[{key!r}] must be True/False, 'true'/'false'/'1'/'0' or None; got {value!r}")
    return flag


def _required_flag(value: object, key: str) -> bool:
    """A required two-state ``odds_override`` flag: a bool, 1/0 or ``"true"``/``"false"``/``"1"``/``"0"``.

    ``bool("False")`` is True, so a string flag is read by its text; anything else, None included, raises (WB-cfb-8).
    """
    flag = value if isinstance(value, bool) else _FLAG_TEXT.get(str(value).strip().lower())
    if flag is None:
        raise ValueError(f"odds_override[{key!r}] must be True/False, 1/0 or 'true'/'false'/'1'/'0'; got {value!r}")
    return flag


def _resolved_total_flag(flag: bool | None, spread_available: bool, total: float) -> bool:
    """``overUnderAvailable`` for an ``odds_override``, never None (ACC-2026-0112).

    An override that says (``flag`` True/False) is taken as is. One that does not (the key missing,
    None, or a pandas NaN) was left null, and the cfb-raw reprocess passes no key, so the published
    ``espn_cfb_pbp`` carried the column null in every season. It resolves to True only when a market
    line was found: a market spread and a total other than the 55.5 default. A market total of exactly
    55.5 reads False then; a producer that knows passes the key. EPA / WP read ``overUnder`` and
    ``gameSpread``, never the flag.
    """
    if flag is not None:
        return flag
    return bool(spread_available) and math.isfinite(float(total)) and float(total) != _DEFAULT_TOTAL


def _validated_odds_override(odds_override: object) -> dict:
    """``CFBPlayProcess``'s ``odds_override``, validated and coerced (its flags read strictly, the total's resolved).

    Raises:
        ValueError: ``odds_override`` is not a dict, lacks a required key, or carries a flag that does not parse.
    """
    if not isinstance(odds_override, dict):
        raise ValueError(
            "odds_override must be a dict with keys {gameSpread, overUnder, homeFavorite, gameSpreadAvailable}",
        )
    required = {"gameSpread", "overUnder", "homeFavorite", "gameSpreadAvailable"}
    missing = required.difference(odds_override)
    if missing:
        raise ValueError(f"odds_override is missing required keys: {sorted(missing)}")
    spread_available = _required_flag(odds_override["gameSpreadAvailable"], "gameSpreadAvailable")
    total = float(odds_override["overUnder"])
    return {
        "gameSpread": float(odds_override["gameSpread"]),
        "overUnder": total,
        "homeFavorite": _required_flag(odds_override["homeFavorite"], "homeFavorite"),
        "gameSpreadAvailable": spread_available,
        "overUnderAvailable": _resolved_total_flag(
            _optional_flag(odds_override.get("overUnderAvailable"), "overUnderAvailable"),
            spread_available,
            total,
        ),
    }


def _odds_columns(init: dict) -> dict[str, pl.Expr]:
    """The game's odds model inputs and their availability flags, one value on every play.

    The flags are Boolean and never null (ACC-2026-0112): True only when a market line was found. A None
    flag raises rather than read as False.
    """
    return {
        "gameSpread": pl.lit(float(np.asarray(init["gameSpread"]).item())).abs(),
        "homeFavorite": pl.lit(bool(np.asarray(init["homeFavorite"]).item())),
        "gameSpreadAvailable": pl.lit(
            _required_flag(init["gameSpreadAvailable"], "gameSpreadAvailable"), dtype=pl.Boolean
        ),
        "overUnder": pl.lit(float(np.asarray(init["overUnder"]).item())),
        "overUnderAvailable": pl.lit(
            _required_flag(init["overUnderAvailable"], "overUnderAvailable"), dtype=pl.Boolean
        ),
    }


def _warn_default_total(game_id: str | int, odds_source: str, total: float) -> None:
    """Warn that a game with a market spread has no market total (R828-3): the total is a default.

    The ``overUnderAvailable`` play column records it per game (R837-2). The fourth-down surface keeps
    its recommendation on the default total (owner ruling R837-3); the column lets a consumer drop it.
    """
    warnings.warn(
        f"CFB game {game_id}: no pregame total is available (odds_source={odds_source!r}); the overUnder "
        f"column (overUnderAvailable=False) and the fourth-down decision surface (team implied totals) use "
        f"{total}, which no market set. "
        "Make it an error with warnings.simplefilter('error', DefaultOddsWarning).",
        _DefaultOddsWarning,
        stacklevel=3,
    )


def _warn_period_steps_back(play_df: pl.DataFrame, game_id: str | int) -> None:
    """Warn when ``period.number`` decreases along the final row order (C-M18): a wrong id or label."""
    if "period.number" not in play_df.columns:
        return
    back = play_df.with_columns(_prev_id=pl.col("id").shift(1)).filter(
        (pl.col("period.number").diff() < 0).fill_null(False)
    )
    if back.height:
        warnings.warn(
            f"CFB game {game_id}: the period steps back along the play order between play ids "
            f"{back.select('_prev_id', 'id').rows()}; the row order or the period label is wrong there, "
            "so the features read from a neighbouring row (scores, EPA lookbacks, WPA) read the wrong one.",
            _PlayOrderWarning,
            stacklevel=3,
        )


def _note_only() -> pl.Expr:
    """A period marker or possession note that ESPN typed a run, pass, sack or punt (24 rows, 2004-2025)."""
    return (
        pl.col("text").cast(pl.String).str.contains(_NOTE_ONLY_RE) & pl.col("type.text").str.contains(_NOTE_TYPES_RE)
    ).fill_null(False)


def _reconcile_play_scores(play_df: pl.DataFrame) -> pl.DataFrame:
    """Repair ``homeScore`` / ``awayScore`` before the end markers are dropped and any margin is derived."""
    # An "End of Game" / "End of OT" marker is dropped after this, but it is often the only row
    # that carries the final score: ESPN drops the winning touchdown row from overtime feeds
    # (2021 401301042 ends 23-30 on its last play and 29-30 on the marker; 2024 401628428
    # 38-38 against a 43-41 marker). Carry a marker's higher score back onto the play before
    # it, so the game still ends at its final; a lower score on a marker is a glitch and is
    # ignored.
    marker = pl.col("type.text").str.contains("(?i)end of|(?i)end period") | _note_only()
    # A premature End of Game can sit between the tying touchdown and the
    # actual winner (401525495, 401525905). Do not move the winning points
    # into the previous round when the next score confirms both totals.
    period = pl.col("period.number")
    later_score = (
        (period >= 5)
        & (pl.col("type.text") == "End of Game")
        & (pl.col("homeScore").shift(1) == pl.col("awayScore").shift(1))
        & (period.shift(-1) == period + 1)
        & pl.col("scoringPlay").shift(-1)
        & (pl.col("homeScore") == pl.col("homeScore").shift(-1))
        & (pl.col("awayScore") == pl.col("awayScore").shift(-1))
    )
    marker = marker & ~later_score.fill_null(False)
    play_df = play_df.with_columns(
        *[
            pl.when(marker.shift(-1).fill_null(False) & (pl.col(c).shift(-1) > pl.col(c)))
            .then(pl.col(c).shift(-1))
            .otherwise(pl.col(c))
            .alias(c)
            for c in ("homeScore", "awayScore")
        ]
    )
    # A few feeds keep homeScore/awayScore reversed for the whole game (2006 262590245,
    # 2016 400876038 / 400876049, 2018 401135269): the away team's points sit under
    # homeScore from its first score to the last row, so every margin in the game read
    # for the wrong side. The header's final is the one statement of the score that does
    # not come from a play row; when the last row is that final reversed, and the two
    # sides differ, the columns are swapped back before any margin is derived.
    _reversed = (
        (pl.col("homeScore").last() == pl.col("awayFinalScore").first())
        & (pl.col("awayScore").last() == pl.col("homeFinalScore").first())
        & (pl.col("homeFinalScore").first() != pl.col("awayFinalScore").first())
    ).fill_null(False)
    return play_df.with_columns(
        homeScore=pl.when(_reversed).then(pl.col("awayScore")).otherwise(pl.col("homeScore")),
        awayScore=pl.when(_reversed).then(pl.col("homeScore")).otherwise(pl.col("awayScore")),
    )


def _ot_second(play_df: pl.DataFrame, team_col: str) -> np.ndarray | None:
    """Per row: is ``team_col`` second in its overtime period? Null where unknown."""
    if not {"period", "start.pos_team.id", team_col}.issubset(play_df.columns):
        return None
    first = _ot_first_team(play_df.columns)
    return _play_array(
        play_df.select(
            pl.when((pl.col("period") >= 5) & first.is_not_null()).then(pl.col(team_col) != first).alias("s")
        )["s"].to_numpy()
    )


def _ot_first_scored(play_df: pl.DataFrame, inclusive: bool = False) -> np.ndarray | None:
    """Per row: has the period's first team scored on an earlier row (this one too when ``inclusive``)?

    None when the frame lacks the columns. A second-team snap at level after that score is a feed defect
    the overtime WP values at the tie value (``cfb_wp_overtime.ot_state_impossible``). So is one before
    a first-team score ESPN files late in the period: the first team's possession comes first, so its
    score does too, and a second-team row reads it wherever ESPN files it (401677087 files San José
    State's second-overtime field goal after South Florida's level snaps, which read 0.90 as the second
    team needing only a field goal).
    """
    if not {"period", "start.pos_team.id", "type.text"}.issubset(play_df.columns):
        return None
    keys = [c for c in ("game_id",) if c in play_df.columns] + ["period"]
    flags = play_df.select(
        *keys,
        _ot_first_scored_expr(play_df.columns, inclusive=inclusive).alias("s"),
        _ot_first_scored_expr(play_df.columns, inclusive=True).alias("any"),
        (pl.col("start.pos_team.id") != _ot_first_team(play_df.columns)).fill_null(False).alias("second"),
    )
    return _play_array(flags.select(pl.col("s") | (pl.col("any").any().over(keys) & pl.col("second")))["s"].to_numpy())


def _ot_forced(play_df: pl.DataFrame) -> np.ndarray | None:
    """Per row: must a touchdown in this period be followed by a two-point try? None when unknown."""
    if not {"season", "period"}.issubset(play_df.columns):
        return None
    return _play_array(
        _ot_forced_two_point(
            play_df["season"].cast(pl.Float64, strict=False).to_numpy(),
            play_df["period"].cast(pl.Float64, strict=False).to_numpy(),
        )
    )


def _with_ot_second(play_df: pl.DataFrame) -> pl.DataFrame:
    """``play_df`` plus ``ot_second_possession`` and ``ot_first_scored`` (the fourth-down and two-point surfaces read them)."""
    second = _ot_second(play_df, "start.pos_team.id")
    if second is None:
        return play_df
    # Nullable booleans round-trip through NumPy as objects. Keep them flippable on try rows.
    out = play_df.with_columns(pl.Series("ot_second_possession", second.tolist(), dtype=pl.Boolean))
    first_scored = _ot_first_scored(play_df)
    return out if first_scored is None else out.with_columns(pl.Series("ot_first_scored", first_scored))


def _wp_predict(
    play_df: pl.DataFrame,
    model: Booster,
    names: list[str],
    tb_cols: list[str],
    start_cols: list[str],
    end_cols: list[str],
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Project the WP feature columns, rename to the booster's feature names, and
    predict the start-touchback / start / end win-probabilities. Shared by the
    spread (13-feat) and naive (12-feat) models — the only differences are the
    column-source lists and feature-name list passed in.

    The boosters were trained without any game that reached overtime; each
    prediction goes through :func:`~sportsdataverse.cfb.cfb_wp_overtime.adjust_wp`,
    which mixes in the overtime a regulation state may reach and values overtime
    states by the overtime rules.
    """
    tb = play_df[tb_cols]
    tb.columns = names
    start = play_df[start_cols]
    start.columns = names
    end = play_df[end_cols]
    end.columns = names
    forced = _ot_forced(play_df)
    return (
        _adjust_wp(model.predict(DMatrix(tb)), tb, forced=forced).astype(np.float32),
        _adjust_wp(
            model.predict(DMatrix(start)),
            start,
            second=_ot_second(play_df, "start.pos_team.id"),
            forced=forced,
            first_scored=_ot_first_scored(play_df),
        ).astype(np.float32),
        _adjust_wp(
            model.predict(DMatrix(end)),
            end,
            second=_ot_second(play_df, "end.pos_team.id"),
            forced=forced,
            first_scored=_ot_first_scored(play_df, inclusive=True),
        ).astype(np.float32),
    )


def _ot_end_state_wp(play_df: pl.DataFrame, naive: bool) -> tuple[np.ndarray, np.ndarray]:
    """Overtime end states no snap follows from: ``(mask, wp)`` for the start team.

    Within a possession the chain keeps the end-state prediction, and in overtime
    that end state is often not a live snap -- a touchdown, a made kick, a try. The
    overtime rules value them: a finished possession at the end margin, or a
    touchdown whose try is still to come. Since 2014 ESPN puts the try on the
    touchdown row (``pointAfterAttempt``, and the end margin moves 7 or 8), and then
    the realized margin is what the possession ended at. Possession changes borrow
    the next row instead.
    """
    kept = (pl.col("start.pos_team.id") == pl.col("end.pos_team.id")).fill_null(False)
    live = pl.col("end.down").is_between(1, 4) & pl.col("end.yardsToEndzone").is_between(1, 99)
    touchdown = pl.col("type.text").str.contains("(?i)touchdown") | (pl.col("td_play") == True)  # noqa: E712
    try_on_row = (pl.col("end.pos_score_diff") - pl.col("pos_score_diff_start")) >= 7
    if "pointAfterAttempt.text" in play_df.columns:
        attempt = pl.col("pointAfterAttempt.text").cast(pl.Utf8).str.strip_chars()
        try_on_row = try_on_row | (attempt.is_not_null() & (attempt != "") & (attempt != "Not Available"))
    f = play_df.select(
        ((pl.col("period") >= 5) & kept & ~live.fill_null(False)).alias("mask"),
        (touchdown & ~try_on_row).fill_null(False).alias("td"),
        pl.col("pos_score_diff_start").cast(pl.Float64),
        pl.col("end.pos_score_diff").cast(pl.Float64),
        pl.col("start.pos_team_spread").cast(pl.Float64),
    )
    tie = _tie_value(None, n=f.height) if naive else _tie_value(f["start.pos_team_spread"].to_numpy())
    second = _infer_second(_ot_second(play_df, "start.pos_team.id"), f["pos_score_diff_start"].to_numpy())
    forced = _ot_forced(play_df)
    wp = np.where(
        f["td"].to_numpy(),
        _ot_touchdown_wp(f["pos_score_diff_start"].to_numpy(), tie, second, forced),
        _ot_possession_over_wp(f["end.pos_score_diff"].to_numpy(), tie, second, forced),
    )
    return f["mask"].to_numpy(), wp


#: A try or kick in parentheses closing a touchdown row: "(Aaron Boumerhi KICK)", "(Logan Spry
#: PAT MISSED)", "(Two-Point Pass Conversion Failed)".
_TRY_PAREN_RE = r"(?i)\([^()]*\b(?:kick|pat|two-point|2-point)\b[^()]*\)"


#: An untyped row that is not a play: a period or game marker (2004 files "Start of the 2nd
#: quarter." / "End of the game." with no type), "Begin Drive", "PURDUE drive start at 15:00
#: (OT ).", an empty row, or a try alone in parentheses -- "(Sean O'Haire Kick)" ahead of the
#: touchdown row that carries it (401752914), "(Two-Point Pass Conversion Failed)" twice in one
#: overtime (401426542). It is dropped before the plays are ordered; as "Unknown" the model
#: scored it as a snap (99 of 183 such rows on the 2004-26 finals above |EPA| 1), and a
#: game-closing marker took the end of the game from the last play.
_UNTYPED_ADMIN_RE = (
    r"(?i)(start|end) of (the )?.*(quarter|half|game|overtime|regulation)|^\s*$|^begin drive\b"
    r"|\bdrive start at\b|^\s*\([^()]*\b(?:kick|pat|two-point|2-point)\b[^()]*\)\s*$"
)


def _type_espn_scored_rows(play_df: pl.DataFrame) -> pl.DataFrame:
    """Type the rows ESPN scored that no text rule did: the score kind and side from the row.

    The last pass of the play-type fixes. A row ESPN marks ``scoringPlay`` whose type is still
    not a score realized the play's model end state instead of the points. Who scored is the
    start team's margin change on the row: +6 to +8 the offense, -6 to -8 the defense, +3 a
    field goal. Where ESPN's scoreboard does not move on the row (2006-11 feeds freeze it
    across a pick-six) the play family says, if the text or ESPN's ``scoringType`` says
    touchdown. On the 20,080 finals of 2004-26 that is ~650 rows, among them frozen-board
    pick-sixes ("... returned for 47 yards for a TOUCHDOWN.", 169), 2004-07 fumble returns
    ("Vernon Gholston 21 yd fumble return.", 177), 2014+ fumble returns closed by the kick
    ("... recovered by NCCtl C.J. Moore, return for 23 yds (Joe Smith Kick)", 168) and field
    goals typed as the snap before them. A row whose margin credits the other side than its
    family (ESPN's start team is the returner) is left as it is, as the text rules leave it.
    """
    need = {"scoringPlay", "type.text", "text", "start.pos_score_diff", "end.pos_score_diff"}
    if not need <= set(play_df.columns):
        return play_df
    ty = pl.col("type.text").fill_null("")
    tx = pl.col("text").fill_null("")
    delta = pl.col("end.pos_score_diff") - pl.col("start.pos_score_diff")
    scored = (pl.col("scoringPlay") == True) & ~ty.is_in(  # noqa: E712
        [*scores_vec, *offense_score_vec, *defense_score_vec, *_TRY_TYPES, "Kickoff Return Touchdown"]
    )
    espn_td = (
        pl.col("scoringType.name").cast(pl.Utf8).fill_null("") == "touchdown"
        if "scoringType.name" in play_df.columns
        else pl.lit(False)
    )
    td_evidence = (
        tx.str.contains(r"(?i)touchdown|\bfor a TD\b") | tx.str.contains(_TRY_PAREN_RE) | espn_td
    ) & ~_touchdown_negated()
    fam_int = ty.is_in(int_vec) | tx.str.contains(r"(?i)intercept")
    fam_punt = ty.is_in(punt_vec) | tx.str.contains(r"(?i)\bpunt")
    fam_blocked_punt = (ty == "Blocked Punt") | (fam_punt & tx.str.contains(r"(?i)block"))
    fam_fg = ty.is_in(["Blocked Field Goal", "Field Goal Missed", "Missed Field Goal Return"]) | tx.str.contains(
        r"(?i)field goal|\bfg\b"
    )
    # by type only: a kickoff's start team is the receiver, so its margin reads the other way
    fam_kick = ty.is_in(kickoff_vec)
    fam_fumble = tx.str.contains(r"(?i)fumble")
    fam_pass = ty.str.contains(r"(?i)^pass|reception|completion") | tx.str.contains(r"(?i)\bpass(?:ed)?\b")
    fam_rush = ty.is_in(["Rush", "Sack"]) | tx.str.contains(r"(?i)\brush|\brun\b|\bsacked\b|\bscrambl")
    # the defense's plays: an interception, its fumble recovery, a blocked kick returned
    defence_family = (
        fam_int
        | (ty == "Fumble Recovery (Opponent)")
        | fam_blocked_punt
        | (fam_fg & tx.str.contains(r"(?i)block") & tx.str.contains(r"(?i)return"))
    )
    moved = delta.abs().is_between(6, 8)
    frozen = (delta == 0) & td_evidence
    td = moved | frozen
    defence = (moved & (delta < 0)) | (frozen & defence_family)
    # a frozen board cannot say whose fumble recovery a rush or pass ended in: left as it is
    offence = (moved & (delta > 0) & ~defence_family) | (frozen & ~defence_family & ~fam_fumble & (fam_pass | fam_rush))
    field_goal = ((delta == 3) | (delta == 0)) & ~fam_kick & tx.str.contains(r"(?i)field goal\b.*\bgood|\bfg good")
    new_type = (
        pl.when(scored & field_goal & ~td)
        .then(pl.lit("Field Goal Good"))
        .when(scored & defence & fam_int)
        .then(pl.lit("Interception Return Touchdown"))
        .when(scored & defence & fam_blocked_punt)
        .then(pl.lit("Blocked Punt Touchdown"))
        .when(scored & defence & fam_punt)
        .then(pl.lit("Punt Return Touchdown"))
        .when(scored & defence & fam_fg)
        .then(
            pl.when(tx.str.contains(r"(?i)block"))
            .then(pl.lit("Blocked Field Goal Touchdown"))
            .otherwise(pl.lit("Missed Field Goal Return Touchdown"))
        )
        .when(scored & defence & fam_kick)
        .then(pl.lit("Kickoff Team Fumble Recovery Touchdown"))
        # the defense scores on a rush or pass only through a turnover: a fumble, or a sack's
        # (2005-07: "Joel Klatt sacked by Stryker Sulak at the Colo 0 for a loss of 8 yards.");
        # "run for 3 yds for a TD" with the runner's margin falling is left as it is
        .when(
            scored
            & defence
            & (fam_fumble | (ty == "Fumble Recovery (Opponent)") | (ty == "Sack") | tx.str.contains(r"(?i)\bsacked\b"))
        )
        .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
        .when(scored & offence & fam_kick)
        .then(pl.lit("Kickoff Return Touchdown"))
        .when(scored & offence & fam_punt)
        .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
        .when(scored & offence & fam_fumble)
        .then(pl.lit("Fumble Recovery (Own) Touchdown"))
        .when(scored & offence & fam_pass)
        .then(pl.lit("Passing Touchdown"))
        .when(scored & offence & fam_rush)
        .then(pl.lit("Rushing Touchdown"))
        .otherwise(pl.col("type.text"))
    )
    return play_df.with_columns(new_type.fill_null(pl.col("type.text")).alias("type.text"))


#: A two-point try on its own row, once the processor has typed it (the 2004-13 "2pt Conversion" and the
#: kick-typed or untyped tries are retyped to the first two).
_TWO_POINT_TRY_TYPES = ("Two-Point Conversion Good", "Two-Point Conversion Missed", "Two Point Pass", "Two Point Rush")


#: The text of a try the defense returned for two, whatever ESPN typed the row. Shapes,
#: all 2007-13 (2014+ ESPN types the row "Defensive 2pt Conversion" itself): "... returned
#: for 2-point defensive conversion by X", "... returned by X for defensive PAT", "...
#: returned for 2 defensive point conversion by X" (2008), "Blocked PAT returned by X for a
#: TWO-POINT CONVERSION" (2007), "Pass intercepted by X and returned for two-points." (2009).
#: 2004's "Kelvin Hayden (MSU), missed PAT returned." comes with no type at all (see the
#: retype). Over every raw try row 2004-26 it matches the 44 returns and nothing else.
_DEFENSIVE_TRY_RETURN = (
    r"(?i)for (?:a )?(?:2-point |two-point |2 )?defensive (?:pat|two-point conversion|(?:point )?conversion)"
    r"|returned\b.{0,60}\bfor (?:a )?(?:two|2)[- ]?point(?:s\b| conversion)"
    r"|missed pat returned"
)


def _shootout_attempt() -> pl.Expr:
    """A two-point shootout attempt: a try with no touchdown before it in an overtime shootout period."""
    return (_ot_no_touchdown_before(()) & pl.col("type.text").is_in(_TRY_TYPES)).fill_null(False)


def _shootout_attempt_team(attempt: pl.Expr) -> pl.Expr:
    """``start.pos_team.id`` for a shootout attempt in a period whose two attempts share a team, else null.

    One of the two is then filed under the wrong team. A made attempt takes the team the score says
    made it, and a failed one the other team once the period's made attempt is known. Neither end
    team names the attempter: a failed attempt's is the other team (401866418), and since 2025 a made
    one's is too (401856866 3OT: BYU's successful attempt ends with Kansas). ``attempt`` is
    ``_shootout_attempt()`` stored as a column first: evaluated inside ``over``, its shifts would run
    per period and miss the row before each period's first.
    """
    team = pl.col("start.pos_team.id")
    attempts = team.filter(attempt)
    # A shootout period starts level (or the game is over), so a made attempt that leaves one team 2 up
    # is that team's, and one that levels it is the team behind after the other attempt. ESPN's raw
    # order puts the two attempts anywhere (401416595: the first two rows), so nothing reads a neighbor.
    # A score that lags the attempts breaks the level start (401677180: margins +4 then +2): left alone.
    home, away = (pl.col(c).cast(pl.Int64) for c in ("homeScore", "awayScore"))
    margin = home - away
    level = margin.filter(attempt).abs().max() <= 2
    shared = (attempts.len() == 2) & (attempts.n_unique() == 1) & level
    other_margin = margin.filter(attempt).sum() - margin  # the period's other attempt
    scorer = (
        pl.when(margin == 2)
        .then(pl.col("homeTeamId"))
        .when(margin == -2)
        .then(pl.col("awayTeamId"))
        .when((margin == 0) & (other_margin == 2))
        .then(pl.col("awayTeamId"))
        .when((margin == 0) & (other_margin == -2))
        .then(pl.col("homeTeamId"))
        .cast(pl.Int32)
    )
    made = attempt & (pl.col("scoringPlay") == True).fill_null(False)  # noqa: E712
    made_by = scorer.filter(made).first()  # read by a failed attempt, so the period's one made attempt
    home_id, away_id = pl.col("homeTeamId").cast(pl.Int32), pl.col("awayTeamId").cast(pl.Int32)
    not_made_by = pl.when(made_by == home_id).then(away_id).when(made_by == away_id).then(home_id)
    return pl.when(shared & attempt).then(pl.when(made).then(scorer).otherwise(not_made_by)).over("period.number")


def _ot_try_team(scoring_plays: list[dict] | None, init: dict, columns: _Collection[str]) -> pl.Expr:
    """The team of an overtime two-point row ESPN files with no start team, else null.

    A made offensive try takes the team the scoring summary credits, a miss the team of the drive.
    A defensive return credits the opponent, so it must leave the attempting offense unchanged.
    Evaluate it before ``start.team.id`` is filled from the neighboring rows: left to that fill, an attempt
    alone under its period label (``_shootout_attempt_team`` needs two) took the team of the row before it.
    401112489's winning try went to North Carolina and two North Carolina misses to Virginia Tech; 401127093,
    401309856, 401415637, 401424408, 401426542 and 401520256 each credit the winning try to the loser. The
    scoring summary comes first: 401520256 files Indiana's winning try in an Akron drive.
    """
    credited = {
        str(s["id"]): int(s["team"]["id"])
        for s in scoring_plays or []
        if s.get("id") and (s.get("team") or {}).get("id")
    }
    abbreviations = {
        str(init["homeTeamAbbrev"]): int(init["homeTeamId"]),
        str(init["awayTeamAbbrev"]): int(init["awayTeamId"]),
    }
    ot_try = (
        (pl.col("period.number") >= 5)
        & pl.col("start.team.id").is_null()
        & (pl.col("type.text").is_in(_TWO_POINT_TRY_TYPES) | pl.col("text").str.contains(r"(?i)two[- ]point"))
        & ~pl.col("type.text").fill_null("").str.contains(r"(?i)touchdown|field goal|defensive")
        & ~pl.col("text").fill_null("").str.contains(_DEFENSIVE_TRY_RETURN)
    ).fill_null(False)
    by_summary = pl.when(pl.col("scoringPlay") == True).then(
        pl.col("id").cast(pl.Utf8).replace_strict(credited, default=None, return_dtype=pl.Int32)
    )
    by_drive = (
        pl.col("drive.team.abbreviation")
        .cast(pl.Utf8)
        .replace_strict(abbreviations, default=None, return_dtype=pl.Int32)
        if "drive.team.abbreviation" in columns
        else pl.lit(None, dtype=pl.Int32)
    )
    return pl.when(ot_try).then(pl.coalesce(by_summary, by_drive))


def _restore_failed_shootout_attempts(df: pl.DataFrame) -> pl.DataFrame:
    """Recover explicit failed tries coded as recoveries by either team (401858528819, 401856866796)."""
    if not (df["period.number"] >= 5).any():
        return df
    c = pl.col
    failed = (
        c("type.text").is_in(["Fumble Recovery (Own)", "Fumble Recovery (Opponent)"])
        & (c("period.number") >= _first_shootout_period())
        & (c("start.down") == 0)
        & (c("start.distance") == 0)
        & (c("start.yardsToEndzone") == 3)
        & c("scoringPlay").eq(False)
        & c("text").str.contains(r"(?i)\b(pass|rush) attempt failed\.?\s*$")
        & ~c("text").str.contains(r"(?i)fumble|penalty|no play")
    )
    passing = c("text").str.contains(r"(?i)pass attempt failed")
    # A premature final on the miss is safe to unwind only when the other side's
    # successful attempt immediately confirms those two points in this round.
    opponent = c("start.team.id").shift(-1)
    paired = (
        failed
        & (opponent != c("start.team.id"))
        & (c("period.number").shift(-1) == c("period.number"))
        & c("type.text").shift(-1).is_in(["Two Point Rush", "Two Point Pass"])
        & c("scoringPlay").shift(-1)
    )
    for side in ("home", "away"):
        score = c(side + "Score")
        gain = pl.when(opponent == c(side + "TeamId").cast(pl.String)).then(2).otherwise(0)
        paired &= (score == score.shift(-1)) & (score.diff() == gain)
    return df.with_columns(
        pl.when(failed)
        .then(pl.when(passing).then(pl.lit("Two Point Pass")).otherwise(pl.lit("Two Point Rush")))
        .otherwise(c("type.text"))
        .alias("type.text"),
        pl.when(failed)
        .then(pl.when(passing).then(pl.lit("15")).otherwise(pl.lit("16")))
        .otherwise(c("type.id"))
        .alias("type.id"),
        *[pl.when(paired).then(c(key).shift(1)).otherwise(c(key)).alias(key) for key in ("homeScore", "awayScore")],
    )


def _ot_shootout_state_wp(play_df: pl.DataFrame, naive: bool) -> tuple[np.ndarray, np.ndarray, np.ndarray] | None:
    """Two-point shootout attempts: ``(mask, wp_before, wp_after)`` for the row's team.

    The booster scored an attempt's placeholder start (the 3) as a live overtime snap, and
    its end as a finished possession that hands the other team a drive from the 25: a made
    first attempt read -0.40 (401282146). In a shootout the other team gets one attempt.
    Which attempt of the period a row is comes from the row order: ESPN often files the
    second attempt under the first team (the fill copies it; 17 of 31 pairs 2019-26), and
    then the value is the other team's, restated for the team on the row.
    """
    if not {"period.number", "end.homeScore", "end.awayScore", "homeTeamId"}.issubset(play_df.columns):
        return None
    team = pl.col("start.pos_team.id")
    home = pl.when(team == pl.col("homeTeamId")).then(1.0).otherwise(-1.0)
    f = (
        play_df.select(
            (_ot_no_touchdown_before(play_df.columns) & pl.col("type.text").is_in(_TRY_TYPES))
            .fill_null(False)
            .alias("mask"),
            pl.col("period.number"),
            team.alias("team"),
            pl.col("pos_score_diff_start").cast(pl.Float64).alias("m0"),
            (home * (pl.col("end.homeScore").cast(pl.Float64) - pl.col("end.awayScore").cast(pl.Float64))).alias("m1"),
            pl.col("start.pos_team_spread").cast(pl.Float64).alias("spread"),
        )
        .with_columns(
            second=pl.col("mask") & (pl.col("mask").cast(pl.Int32).cum_sum().over("period.number") >= 2),
            first_team=pl.col("team").filter(pl.col("mask")).first().over("period.number"),
        )
        .with_columns(
            flip=(pl.col("second") & (pl.col("team") == pl.col("first_team"))).fill_null(False),
            # the period's first attempt does not start tied, so no score in that period is the game's
            untied=(pl.col("mask") & (pl.col("second") == False) & (pl.col("m0") != 0))
            .fill_null(False)
            .any()
            .over("period.number"),
        )
    )
    flip, second = f["flip"].to_numpy(), f["second"].to_numpy()
    sign = np.where(flip, -1.0, 1.0)
    tie = _tie_value(None, n=f.height) if naive else _tie_value(f["spread"].to_numpy())
    tie = np.where(flip, 1.0 - tie, tie)
    m0, m1 = f["m0"].to_numpy(), f["m1"].to_numpy()
    before = _ot_shootout_attempt_wp(sign * m0, tie, second)
    after = _ot_shootout_wp(sign * m1, tie, second)
    before, after = np.where(flip, 1.0 - before, before), np.where(flip, 1.0 - after, after)
    # A shootout period opens tied, so when its first attempt does not, no score in that period
    # is the game's: 401628439 carries 50-42 on all twelve attempts (the linescore has 40-40
    # entering the shootout, 44-42 final), 401112489 37-34 on three (41-41), and 401677180's
    # scores run Toledo 2 ahead from the third overtime (ESPN 42-44 where the linescore has
    # 42-42), so its fifth opens on -2 and read 0.12. Over the 2019-26 shootout games this
    # catches every attempt whose own margin is beyond 2 as well. The value is left null (NaN
    # here, null in the column), not pinned to 0/1 from that score and not re-derived from the
    # linescore.
    impossible = f["untied"].to_numpy()
    return f["mask"].to_numpy(), np.where(impossible, np.nan, before), np.where(impossible, np.nan, after)


# ---------------------------------------------------------------------------
# Module-level pure-function helpers (no network, no class state)
# ---------------------------------------------------------------------------


_PENALTY_TOKEN_RES = [
    # 2021-25: "PENALTY Before the snap, TOW Illegal Formation enforced 5 yards"
    (re.compile(r"PENALTY[,:]?\s+(?:on\s+|Before the snap,\s+)?([A-Z][\w.&'-]*(?:\s+[A-Z][\w.&'-]*){0,2})"), "prefix"),
    (re.compile(r"([A-Z(][\w.&'()-]*(?:\s+[A-Z(][\w.&'()-]*){0,2})\s+Penalty,"), "suffix"),
    # 2004-13: "HAWAII penalty 15 yard personal foul accepted", "Ucla penalty 32 yard ...".
    # 92-96% of that era's penalty rows; without it every one fell to the foul-label
    # fallback, which charges a non-defensive foul to the offense.
    (re.compile(r"([A-Z(][\w.&'()-]*(?:\s+[A-Z(][\w.&'()-]*){0,2})\s+penalty\s+-?\d+\s+yard"), "suffix"),
]

# 2004 names the fouling team by its nickname alone, last in the text: "15 yard penalty on Sooners."
_PENALTY_ON_NICKNAME = r"\byard penalty on (?:the )?([A-Z][\w &'-]*)\.?\s*$"
# The 2004 nicknames ESPN's team records no longer carry, by team id. Each comes from that season's fouls: in every game
# with the name, the other school's fouls use the nickname it still has (20 games, 144 fouls).
_NICKNAMES_2004 = {
    62: "WARRIORS",  # Hawai'i
    183: "ORANGEMEN",  # Syracuse
    249: "EAGLES",  # North Texas
    2032: "INDIANS",  # Arkansas State
    2433: "INDIANS",  # Louisiana Monroe
}

_SQUASH_RE = re.compile(r"[^A-Z0-9]")


def _timeout_team_token() -> pl.Expr:
    """A Timeout row's team token: the lower-cased text without "timeout" and the clock tail."""
    return (
        pl.col("text")
        .str.to_lowercase()
        .str.replace(r"(?:[,;]\s*|\s+)(?:clock\b|\d{1,2}:\d{2}\s+remaining\b).*$", "")
        .str.replace(r"\btimeout\b", "")
        .str.strip_chars(" .,;")
    )


def _timeout_initials_side(row: dict) -> str | None:
    """ "home" / "away" when the timeout token's initialism is exactly one team's abbreviation, else None.

    Older feeds spell a team out where the header abbreviates it: "SOUTHERN CAL" (USC), "BRIGHAM
    YOUNG" (BYU), "LOUISIANA STATE" (LSU), "TENN MARTIN" (UTM), "SOUTHERN METHODIST UNIVERSITY"
    (SMU), "NORTH CAROLINA ST" (NCST). The token's initials, with a university "U" before or
    after them, or the initials of all but its last word plus that word, are compared with both
    abbreviations from the header; a strict winner is charged. This outranks a partial substring
    match ("SOUTHERN CAL" contains Cal's abbreviation but is USC's timeout) but never a name part
    that covers the whole token ("OREGON ST" is Oregon State's, although OSU is Ohio State's) --
    the caller applies that guard.
    """
    words = [
        w for w in re.split(r"[\s\-]+", (row["_timeout_token"] or "").upper().replace("&", "").replace(".", "")) if w
    ]
    if len(words) < 2:
        return None
    initials = "".join(w[0] for w in words)
    forms = {initials, initials + "U", "U" + initials, "".join(w[0] for w in words[:-1]) + words[-1]}
    home = _squash_team(row["homeTeamAbbrev"]) in forms
    away = _squash_team(row["awayTeamAbbrev"]) in forms
    if home == away:
        return None
    return "home" if home else "away"


def _timeout_team_side(row: dict) -> str | None:
    """ "home" / "away" for a timeout token that no team name part contains, else None.

    Older feeds shorten the name -- "CENTRAL MICH", "WESTRN MICHIGAN", "NORTHERNIL", "UL LAFAYETTE",
    "GA SOUTHERN" -- so the token is scored like a penalty team token (exact, prefix, consonant
    skeleton, derived initialism against both teams' abbreviation / location / name) and charged
    only to a strict winner; a tie stays unmatched.
    """
    return _token_side(_squash_team(row["_timeout_token"]), row)


def _timeout_team_match_len(names: list[object]) -> pl.Expr:
    """Length of the longest of *names* found in a Timeout row's team token (0 when none is).

    The token is the lower-cased text without the word "timeout" and the clock tail ("Timeout
    Indiana, clock 03:30" -> "indiana"; 2004's "Huskies timeout; 00:40 remaining 2nd quarter" ->
    "huskies"), matched literally, each part also without its parentheses ("Miami (OH)" is
    written "MIAMI OH"). Empty or missing name parts are skipped: "" is contained in every
    string, so an empty mascot used to charge every timeout to that team.
    """
    token = _timeout_team_token()
    parts = {str(n).strip().lower() for n in names if n is not None}
    parts = (parts | {n.replace("(", "").replace(")", "") for n in parts}) - {""}
    hits = [pl.when(token.str.contains(n, literal=True)).then(len(n)).otherwise(0) for n in parts]
    return pl.max_horizontal(hits) if hits else pl.lit(0)


def _squash_team(s: str | None) -> str:
    """Uppercase and strip non-alphanumerics for team-token comparison."""
    return _SQUASH_RE.sub("", s.upper()) if s else ""


def _is_char_subseq(needle: str, hay: str) -> bool:
    """True when ``needle``'s characters appear in ``hay`` in order.

    Handles ESPN's vowel-dropped / truncated team spellings ("WESTRN MICHIGAN",
    "WESTMICH" vs "Western Michigan") that neither equality nor prefix match.
    """
    it = iter(hay)
    return all(c in it for c in needle)


def _score_team_match(tok: str, cands: list) -> int:
    """0 = no match, 1 = subsequence/alias, 2 = prefix either way, 3 = exact."""
    best = 0
    for c in cands:
        if not c:
            continue
        if tok == c:
            return 3
        if c.startswith(tok) or tok.startswith(c):
            best = max(best, 2)
        elif len(tok) >= 3 and _is_char_subseq(tok, c):
            # consonant-skeleton vendor codes ("TLN" = Tulane, "MTN" = Middle
            # Tennessee); length >= 3, and the binary home-vs-away contest
            # still requires a strict winner
            best = max(best, 1)
    return best


#: The feed's own short names that no payload spelling gives: 2012-16 cuts "TEXAS-SAN ANTONIO" to "TEXASSAN" (fouls,
#: timeouts), and Merrimack College, MRMK in the payload, is "MC".
_FEED_TEAM_ALIASES = {"UTSANANTONIO": "TEXASSAN", "UTSA": "TEXASSAN", "MERRIMACK": "MC"}


def _team_alias_initialisms(name: str | None) -> list[str]:
    """Derived initialism aliases for a school name (weak-tier candidates).

    Vendor texts use university-style initialisms the payload never carries:
    "UT" for Texas, "VU" for Vanderbilt, "OSU" for Ohio State. Generate both
    U+initial and initial+U for single-word names (skipping names that are
    already all-caps initialisms like "TCU" -- prefixing those invents the
    OPPONENT's alias) and word-initials / initials+U / U+initials for
    multi-word names. Matched at the weak tier so real abbreviation matches
    always win.
    """
    if not name:
        return []
    words = name.split()
    out = []
    if len(words) == 1:
        if not name.isupper():
            # both orders: "UT" (Texas), "VU" (Vanderbilt), "LU" (Liberty)
            out.append("U" + _squash_team(name)[:1])
            out.append(_squash_team(name)[:1] + "U")
    else:
        initials = "".join(w[0] for w in words if w).upper()
        out.extend([initials, initials + "U", "U" + initials])
    if alias := _FEED_TEAM_ALIASES.get(_squash_team(name)):
        out.append(alias)
    out.extend(_FEED_TEAM_CODES.get(_squash_team(name), ()))
    return out


def _team_candidates(row: _TextRow) -> tuple[list[str], list[str], list[str], list[str]]:
    """The home/away candidate strings a text team token is scored against.

    Shared by the penalized-team resolver and the enforcement-spot resolver so the
    two cannot drift apart on which spellings ESPN is allowed to use.
    """
    home = [
        _squash_team(row["homeTeamAbbrev"]),
        _squash_team(row["homeTeamName"]),
        _squash_team(row["homeTeamNameAlt"]),
        _squash_team((row["homeTeamName"] or "") + (row["homeTeamMascot"] or "")),
    ]
    away = [
        _squash_team(row["awayTeamAbbrev"]),
        _squash_team(row["awayTeamName"]),
        _squash_team(row["awayTeamNameAlt"]),
        _squash_team((row["awayTeamName"] or "") + (row["awayTeamMascot"] or "")),
    ]
    return home, away, _team_alias_initialisms(row["homeTeamName"]), _team_alias_initialisms(row["awayTeamName"])


def _resolve_team_side(
    tok: str, home: list[str], away: list[str], home_alias: list[str], away_alias: list[str]
) -> _Side | None:
    """Score one squashed team token against both sides; "home" / "away" / None.

    Attribution is a binary choice per game, so the token only has to match one
    side better than the other. A tie falls to the weak alias tier, and an
    unbroken tie returns None rather than guessing -- a wrong side is worse than
    no side, since it mirrors the resulting field position.
    """
    if len(tok) < 2:
        return None
    # "UMass" -> "MASS", "UFL" -> "FL": the university-style U prefix appears in
    # text for schools whose payload spellings never carry it.
    for t in [tok] + ([tok[1:]] if tok.startswith("U") and len(tok) >= 4 else []):
        hs = _score_team_match(t, home)
        aws = _score_team_match(t, away)
        if hs == aws:
            # weak tier: derived initialism aliases, exact-match only
            hs = int(t in home_alias)
            aws = int(t in away_alias)
        if hs > aws:
            return "home"
        if aws > hs:
            return "away"
    return None


def _school_spellings(tok: str) -> set[str]:
    """A school code ending in ST can also spell out STATE."""
    return {tok, tok[:-2] + "STATE"} if tok.endswith("ST") else {tok}


def _spelled_side(tok: str, row: _TextRow) -> _Side | _Literal["both"] | None:
    """ "home" / "away" for a token that is one school's payload spelling, letter for letter ("FLORIDAST" is Florida
    State's), else None. "both" when it spells both."""
    home, away, _, _ = _team_candidates(row)
    spellings = _school_spellings(tok)
    hit_h, hit_a = not spellings.isdisjoint(home), not spellings.isdisjoint(away)
    return "both" if hit_h and hit_a else "home" if hit_h else "away" if hit_a else None


def _code_side(tok: str, row: _TextRow) -> _Side | None:
    """ "home" / "away" for a token that is one school's whole :data:`EXACT_TEAM_CODES` code, else None.

    "GS" is not Georgia State's "GSU". A code that is also the opponent's initials or the start of its name ("UT" for
    Tennessee against Texas or Utah) counts only where :data:`SETTLED_OPPONENTS` says whose it is.
    """
    home, away, home_alias, away_alias = _team_candidates(row)
    home_name, away_name = _squash_team(row["homeTeamName"]), _squash_team(row["awayTeamName"])

    def is_code(name: str, other: str, spellings: list[str], initials: list[str]) -> bool:
        if tok not in _EXACT_TEAM_CODES.get(name, ()):
            return False
        shared = tok in initials or any(c.startswith(tok) for c in spellings)
        return not shared or other in _SETTLED_OPPONENTS.get(tok, ())

    hit_h, hit_a = is_code(home_name, away_name, away, away_alias), is_code(away_name, home_name, home, home_alias)
    return None if hit_h == hit_a else "home" if hit_h else "away"


def _exact_side(tok: str, row: _TextRow) -> _Side | None:
    """ "home" / "away" for a token that spells one school or, failing that, is its code; else None."""
    side = _spelled_side(tok, row) or _code_side(tok, row)
    return None if side == "both" else side


def _run_side(words: list[str], row: _TextRow) -> _Side | None:
    """The side of the longest leading run of two or more ``words`` that names one school exactly, else None."""
    for k in range(len(words), 1, -1):
        if side := _exact_side(_squash_team(" ".join(words[:k])), row):
            return side
    return None


def _token_side(tok: str, row: _TextRow) -> _Side | None:
    """ "home" / "away" / None for one squashed team token: an exact spelling or code first, else the scored match."""
    return _exact_side(tok, row) or _resolve_team_side(tok, *_team_candidates(row))


#: The enforcement spot: "to the FlaSt 23", "to LOUISVILLE38", "to the 50 yard line".
#: The team class must exclude digits -- a greedy [A-Za-z0-9]* swallows the leading
#: digit of the yardline, turning "to the FLORIDAST13" into team "FLORIDAST1" at the
#: 3-yard line. That single character cost 85 points of agreement while developing
#: this (12.4% -> 97.3% against end.yardsToEndzone on no-play penalties).
_PENALTY_SPOT_RE = re.compile(r"(?i)\bto\s+(?:the\s+)?([A-Za-z][A-Za-z.'&-]*)\s*(\d{1,2})\b")
_PENALTY_SPOT_MID_RE = re.compile(r"(?i)\bto\s+the\s+50\s+yard\s+line\b")


def _spot_from_text(txt: str | None, row: _TextRow) -> str | None:
    """The LAST "to the <TEAM> <NN>" in ``txt``, as ``"<side>:<yardline>"`` or None.

    Shared by the penalty-enforcement and kick-return resolvers. The last mention is
    the answer in both: a play can name several spots and the final one is where the
    ball came to rest.
    """
    if not txt:
        return None
    matches = list(_PENALTY_SPOT_RE.finditer(txt))
    mid = list(_PENALTY_SPOT_MID_RE.finditer(txt))
    # Midfield competes on POSITION, not precedence. Returning "mid:50" for any
    # midfield clause ignored a later team-qualified spot, so "to the 50 yard line ...
    # to TEAM 35" resolved to the 50 rather than where the ball actually ended.
    #
    # The comparison is >= because the two patterns match the SAME text at the same
    # offset: _PENALTY_SPOT_RE's "the" is optional, so it also reads "to the 50" as
    # team "the" at yardline 50. On a tie the midfield reading is the right one -- the
    # alternative is a team token that resolves to nobody.
    if mid and (not matches or mid[-1].start() >= matches[-1].start()):
        return "mid:50"
    if not matches:
        return None
    tok_raw, yardline = matches[-1].group(1), matches[-1].group(2)
    side = _token_side(_squash_team(tok_raw), row)
    return None if side is None else f"{side}:{int(yardline)}"


#: A kickoff/punt row whose text reports where the return finished. Both era forms
#: end the same way -- "returned by Nick Santa Cruz for 24 yards to the TTB 24."
#: (2004-2013), ", Trey Sanders return for 15 yds to the Camp 20" (2014+), and
#: "#27 J.Norman return 22 yards to the EMU22" (2025) -- so the spot regex serves
#: all three.
#: Rows that are not snaps and may sit between a play and the one that follows it.
_ADMIN_ROW_RE = r"(?i)^(?:timeout|end period|end of (?:half|game)|official)"
#: rows that stop the clock without a snap; possession reads across them (EX-3.4-b)
_STOPPAGE_TYPES = ["Timeout", "End Period", "End of Half"]
#: the snap state a Timeout row takes from the next real snap (ACC-0348)
_TIMEOUT_START_STATE = (
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.yardLine",
    "start.downDistanceText",
)
#: EX-3.4-c: the play types whose degenerate end block takes the next snap's start
_DEGENERATE_END_TYPES_RE = r"^(?:Rush|Pass|Pass Reception|Pass Incompletion|Pass Completion|Sack|Penalty)$"
#: a row that follows a play without being a scrimmage snap of the team that ran it
_NOT_A_SNAP_RE = r"(?i)kickoff|onside|extra point|two.point|2pt|coin toss"

#: ESPN's down-and-distance text for a ``start.distance`` of 0 that is not labeled
#: "Goal", and the "at <spot>" tail both texts share.
#: Play types after which the next snap starts a new series.
_POSSESSION_END_RE = (
    r"(?i)touchdown|field goal|punt|safety|interception|fumble recovery \(opponent\)|turnover|downs|kickoff"
)
_AMP0_RE = r"& 0 at"
_SPOT_RE = r"at (.+)$"


#: A touchdown's gain is its distance to the end zone: "Lincoln Pare 1 Yd Run (Tyler Robles Kick)",
#: "... pass complete to Diondre Overton for 8 yds for a TD", "... for a 11 yard touchdown".
# ESPN period markers and 2011-13 possession notes it sometimes types as a run or a pass
_SNAP_NOTE_RE = r"(?i)^\s*(?:(?:end|start) of\b|\S+ ball on \S+ \d{1,2}\.?\s*$)"
# a period marker or possession note and nothing else, on a row typed a snap: "End of 4th Quarter" (Rush),
# "OKST ball on OKST 25." (Passing Touchdown), "Start of 2nd quarter, BYU ball on BYU28." (Punt). A kickoff or
# field goal keeps its row, the only record of that kick; a play whose text opens with the marker keeps its row too
_BALL_ON = r"\S+ ball on \S+ ?\d{1,2}"
_NOTE_ONLY_RE = rf"(?i)^\s*(?:{_BALL_ON}|(?:end|start) of (?:the )?(?:\S+ )?(?:quarter|half|game|ot|overtime)(?:, {_BALL_ON})?)\.?\s*$"
_NOTE_TYPES_RE = r"(?i)^(?:rush|pass|sack|punt)"
_TD_GAIN_RE = r"(?i)\b(\d{1,3}) Yd (?:Run|Rush|pass)\b|\bfor (?:a )?(\d{1,3})[ -](?:yards?|yds?|yd)\b"


def _prev_snap(col: str) -> pl.Expr:
    """``col`` on the last row before this one that is not a timeout or period marker (null if null there).

    Each real row heads a group of the markers after it, and the row before any row is in the group of
    the last real row before it.
    """
    real = ~pl.col("type.text").str.contains(r"(?i)^(?:timeout|end\b)").fill_null(False)
    return pl.when(real).then(pl.col(col)).first().over(real.cast(pl.Int32).cum_sum()).shift(1)


def _snap_spot_expr(has: set[str], scrimmage: pl.Expr, down_bad: pl.Expr, spot_bad: pl.Expr) -> tuple[pl.Expr, pl.Expr]:
    """The repaired ``start.yardsToEndzone`` and the touchdown mask (see ``_repair_snap_spot_and_down``)."""
    text = pl.col("text").cast(pl.String).fill_null("")
    turnover = text.str.contains(r"(?i)intercept|fumble")
    # a touchdown the row itself scores: 2012 types some plain completions "Passing Touchdown" (scoringPlay False)
    scored = text.str.contains(r"(?i)touchdown|\bTD\b")
    if "scoringPlay" in has:
        scored = scored | pl.col("scoringPlay").eq(True).fill_null(False)
    td = scrimmage & pl.col("type.text").str.contains(r"(?i)touchdown").fill_null(False) & ~turnover & scored
    td_gain = pl.coalesce(
        text.str.extract(_TD_GAIN_RE, 1).cast(pl.Int64, strict=False),
        text.str.extract(_TD_GAIN_RE, 2).cast(pl.Int64, strict=False),
        # ESPN's own gain when the text names none; its 100 on a "0 Yd pass" is no distance
        pl.when(pl.col("statYardage").is_between(1, 99)).then(pl.col("statYardage")) if "statYardage" in has else None,
    )

    prev_spot = pl.lit(None, dtype=pl.Int64)
    if {"end.yardsToEndzone", "start.pos_team.id", "end.pos_team.id"} <= has:
        # only within one possession: across a punt or a score ESPN files the end spot in the kicking team's frame
        same_drive = (_prev_snap("start.pos_team.id") == pl.col("start.pos_team.id")) & (
            _prev_snap("end.pos_team.id") == pl.col("start.pos_team.id")
        )
        prev_spot = pl.when(same_drive.fill_null(False)).then(_prev_snap("end.yardsToEndzone")).otherwise(None)
    # a kickoff's end spot is still ESPN's 0 here: a touchback puts the snap at the 25 (2012 on), the 20 before
    # (one downed at the 0 is dead in the end zone too: 2006's "kickoff for 65 yards downed at the Bayl 0")
    prev_text = _prev_snap("text").cast(pl.String)
    touchback = _prev_snap("type.text").str.contains(r"(?i)kickoff").fill_null(False) & prev_text.str.contains(
        r"(?i)touchback|downed at the \S+ 0\b"
    ).fill_null(False)
    touchback_spot = cfb_touchback_yardline_expr(pl.col("season")) if "season" in has else pl.lit(75)
    end_plus_gain = pl.lit(None, dtype=pl.Int64)
    if {"end.yardsToEndzone", "statYardage", "start.team.id", "end.team.id"} <= has:
        kept = (pl.col("start.team.id") == pl.col("end.team.id")) & ~text.str.contains(r"(?i)penalty") & ~turnover
        end_plus_gain = (
            pl.when(kept.fill_null(False) & pl.col("end.yardsToEndzone").is_between(1, 99))
            .then(pl.col("end.yardsToEndzone") + pl.col("statYardage"))
            .otherwise(None)
        )
    # a loss from ESPN's 0 only adds up from the defense's goal line ("loss of 24 yards to the NCSt 24")
    lost_from_0 = pl.lit(False)
    if "statYardage" in has:
        lost_from_0 = ((pl.col("start.yardsToEndzone") <= 0) & (pl.col("statYardage") < 0)).fill_null(False)
    overtime = (pl.col("period.number") >= 5).fill_null(False) if "period.number" in has else pl.lit(False)
    spot = pl.col("start.yardsToEndzone")
    new_spot = (
        pl.when(td & (down_bad | spot_bad) & td_gain.is_not_null())
        .then(td_gain.clip(1, 99))
        .when(spot_bad & prev_spot.is_between(1, 99).fill_null(False))
        .then(prev_spot)
        .when(spot_bad & touchback)
        .then(touchback_spot)
        .when(spot_bad & ~td & end_plus_gain.is_between(1, 99).fill_null(False))
        .then(end_plus_gain)
        .when(spot_bad & td)
        .then(pl.when(spot <= 0).then(pl.lit(1)))  # a touchdown at the 0 ran in from inside the 1; at 100, unknown
        .when(spot_bad & overtime)
        .then(pl.lit(25))  # every overtime possession starts at the 25
        .when(spot_bad & lost_from_0)
        .then(pl.lit(1))  # the 1, so its EPA stays the loss ESPN's own end spot and gain describe
        .when(spot_bad)
        .then(pl.lit(99))  # the drive's first snap from the offense's own goal line, as ESPN's gain has it
        .otherwise(spot)
    )
    return new_spot, td


def _snap_prev_state(has: set[str]) -> tuple[pl.Expr, pl.Expr]:
    """Whether the snap before ended at this spot with a down 1-4 for this offense, and whether this snap opens a possession."""
    spot = pl.col("start.yardsToEndzone")
    # a kickoff row already names the receiver as its pos_team, so the snap after it opens a possession too
    after_kickoff = _prev_snap("type.text").str.contains(r"(?i)kickoff").fill_null(False)
    prev_ok = pl.lit(False)
    if {"end.down", "end.distance", "end.yardsToEndzone"} <= has:
        prev_ok = (_prev_snap("end.yardsToEndzone") == spot) & _prev_snap("end.down").is_between(1, 4)
        if {"start.pos_team.id", "end.pos_team.id"} <= has:  # the snap before left this offense the ball
            prev_ok = prev_ok & (_prev_snap("end.pos_team.id") == pl.col("start.pos_team.id"))
        prev_ok = prev_ok.fill_null(False) & ~after_kickoff  # a kickoff's end state is not a down to carry on
    new_possession = after_kickoff
    if "start.pos_team.id" in has:
        new_possession = new_possession | (_prev_snap("start.pos_team.id") != pl.col("start.pos_team.id")).fill_null(
            True
        )
    return prev_ok, new_possession


def _repair_snap_spot_and_down(play_df: pl.DataFrame) -> pl.DataFrame:
    """Give a run or pass with ESPN's impossible snap state a real spot and, where it can, a down (NM-0319).

    Runs once the rush / pass flags are final. What ``__helper_cfb_pbp_features`` leaves behind: ESPN's
    down 0 on 2004-05 drive starts and on scoring-summary touchdown rows (overtime most of all), one 2010
    down 5, and spots of 0, 100 or past 100 (about 275 rows 2004-26). Nulling them (the parallel NM-0293
    branch) nulled WPA on real plays, 401761632's game-winning overtime touchdown among them.

    * Spot. A touchdown run or catch the row scores started as far out as it gained (its text's "1 Yd
      Run" or "for 8 yds", else ESPN's gain), the rule the try-sentinel repair already uses, also when
      only its down is wrong: ESPN's summary rows carry a stray spot ("Drue Harris 27 Yd Run" at the
      2). With no gain it takes its drive's last spot, else the 1 for a spot of 0 and none for 100.
      Any other run or pass with a spot outside 1-99 starts where the snap before it ended in the same
      possession; after a kickoff touchback (or one downed at the 0) at the 25 (2012 on) or the 20,
      which the kickoff row's end spot does not say yet here; else where it ended plus what it
      gained when that lands inside 1-99, the ball stayed with the offense and no penalty moved it;
      else at the 25 in overtime; else at the offense's own 1, where ESPN's own gain starts a drive it
      filed at the 0 or 100 ("rush for 21 yards to the SmHou 21"). A loss from ESPN's 0 ("for a loss
      of 24 yards to the NCSt 24") only adds up from the defense's goal line: it starts at the 1, so its
      EPA is the loss ESPN's own end spot and gain describe (the true spot is unknowable). A spot
      repaired to null is not refilled from ESPN's yard line. A period marker or possession note ESPN
      typed a play ("End of OT", "WFrst ball on Syrac 25.") is no snap and is left alone.
    * Down. A down outside 1-4 is the end state of the snap before when that snap ended at this spot
      with this offense holding the ball (as the try-sentinel repair), 1st and 10 (goal to go inside
      the 10) on the first snap of a possession or a touchdown with no such snap, and null otherwise. A
      repaired down carries that distance; a null one a null distance. A spot that moved caps the
      distance at the goal line, and ESPN's distance 0 there is 10 (or goal to go) on 1st down, else null.
    """
    needed = {"rush", "pass", "start.down", "start.distance", "start.yardsToEndzone", "text", "type.text"}
    if not needed <= set(play_df.columns):
        return play_df
    text = pl.col("text").cast(pl.String).fill_null("")
    # period markers and 2011-13 possession notes ESPN typed a run or a pass ("End of OT", "WFrst ball
    # on Syrac 25.") are no snap and get no down or spot; __add_downs_data drops the rows that say nothing else
    scrimmage = (pl.col("rush").eq(True) | pl.col("pass").eq(True)).fill_null(False)
    scrimmage = scrimmage & ~text.str.contains(_SNAP_NOTE_RE)
    down_bad = scrimmage & ~pl.col("start.down").is_between(1, 4).fill_null(True)
    spot_bad = scrimmage & ~pl.col("start.yardsToEndzone").is_between(1, 99).fill_null(True)
    has = set(play_df.columns)
    new_spot, td = _snap_spot_expr(has, scrimmage, down_bad, spot_bad)
    spot = pl.col("start.yardsToEndzone")
    play_df = play_df.with_columns(
        _snap_fix=(down_bad | spot_bad), _spot_bad=spot_bad, _spot_moved=(new_spot != spot).fill_null(False)
    ).with_columns(new_spot.cast(play_df.schema["start.yardsToEndzone"]).alias("start.yardsToEndzone"))
    if "start.yardLine" in has:  # else the yardage step refills a null spot from ESPN's yard line
        play_df = play_df.with_columns(
            pl.when(pl.col("_spot_bad") & pl.col("start.yardsToEndzone").is_null())
            .then(None)
            .otherwise(pl.col("start.yardLine"))
            .alias("start.yardLine")
        )

    spot = pl.col("start.yardsToEndzone")
    prev_ok, new_possession = _snap_prev_state(has)
    first_and_ten = pl.min_horizontal(pl.lit(10), spot)
    prev_distance = _prev_snap("end.distance") if "end.distance" in has else pl.lit(None, dtype=pl.Int64)
    repaired = play_df.with_columns(
        pl.when(down_bad & prev_ok)
        .then(_prev_snap("end.down") if "end.down" in has else None)
        .when(down_bad & (new_possession | td))
        .then(pl.lit(1))
        .when(down_bad)
        .then(None)
        .otherwise(pl.col("start.down"))
        .cast(play_df.schema["start.down"])
        .alias("start.down"),
        pl.when(down_bad & prev_ok & (prev_distance > 0))
        .then(pl.min_horizontal(prev_distance, spot))
        .when(down_bad & prev_ok & (prev_distance == 0).fill_null(False))
        .then(spot)  # ESPN writes "& Goal" as distance 0
        .when(down_bad & prev_ok)
        .then(None)  # the down came from the snap before, whose distance is unknown: so is this one
        .when(down_bad & (new_possession | td))
        .then(first_and_ten)
        .when(down_bad)
        .then(None)
        .when(pl.col("_spot_moved") & pl.col("_snap_fix") & (pl.col("start.distance") > 0).fill_null(False))
        .then(pl.min_horizontal(pl.col("start.distance"), spot))
        .when(pl.col("_spot_moved") & pl.col("_snap_fix") & (pl.col("start.down") == 1).fill_null(False))
        .then(first_and_ten)  # ESPN's "1st & 0" on a snap that moved: 10, or goal to go
        .when(pl.col("_spot_moved") & pl.col("_snap_fix"))
        .then(None)
        .otherwise(pl.col("start.distance"))
        .cast(play_df.schema["start.distance"])
        .alias("start.distance"),
    )
    downs = {
        f"down_{d}": pl.when(pl.col("_snap_fix"))
        .then((pl.col("start.down") == d).fill_null(False))
        .otherwise(pl.col(f"down_{d}"))
        for d in (1, 2, 3, 4)
        if f"down_{d}" in has
    }
    return repaired.with_columns(**downs).drop("_snap_fix", "_spot_bad", "_spot_moved")


def _repair_amp0_distance(plays: pl.DataFrame) -> pl.DataFrame:
    """Resolve ESPN's "& 0 at" downs from the previous snap's end state.

    ESPN writes "& 0 at" for two different things: goal-to-go after the ball moved
    back ("2nd & 0 at LSU 14" follows a sack that ended "2nd & Goal at LSU 14") and
    a distance it simply lost ("2nd & 0 at UWA 21" follows a play that ended
    "2nd & 18 at UWA 21"). The previous real snap's end state -- same down, same
    spot -- tells them apart: goal-to-go becomes the yards to the goal, as the
    "Goal" rewrite that runs just before this does, and a lost distance becomes the
    previous end distance, capped at the yards to the goal (the line to gain cannot
    lie past the goal line). When the end state does not resolve the row -- a
    penalty that backs a goal-to-go series up often carries none ("1st & 0 at TULN
    15" after "1st & Goal at TULN 10") -- the previous snap's START text decides: a
    series that started "Goal" with the same offense stays goal-to-go until
    possession changes.
    The series must still be the same one -- same period, no possession-ending
    previous snap, no down reset -- or a team opening an overtime period would inherit
    its own goal line. Anything else stays 0. Across 2,472 such rows in the 2014-2026
    finals: 2,127 goal-to-go by end state, 24 lost distances, 150 goal-to-go by
    series (63 confirmed by the row's own end or the next down reading "Goal"), the
    rest left at 0.

    The spot is compared as text: on field-goal rows ``start.yardsToEndzone`` runs
    one yard deeper than the text ("4th & 0 at SYR 13" with 14), so a numeric match
    misses them. The previous snap skips up to two admin rows (timeouts, period
    ends), as the next-play lookups below do.
    """
    need = {"start.downDistanceText", "end.downDistanceText", "end.down", "end.distance"}
    if not need.issubset(plays.columns):
        return plays

    def prev(col: str) -> pl.Expr:
        return (
            pl.when(pl.col("type.text").shift(1).str.contains(_ADMIN_ROW_RE))
            .then(
                pl.when(pl.col("type.text").shift(2).str.contains(_ADMIN_ROW_RE))
                .then(pl.col(col).shift(3))
                .otherwise(pl.col(col).shift(2)),
            )
            .otherwise(pl.col(col).shift(1))
        )

    # Cast: a game whose payload carries the field but never fills it types the
    # column Null, and str.extract on a Null column raises.
    text = pl.col("start.downDistanceText").cast(pl.String)
    prev_text = prev("end.downDistanceText").cast(pl.String)
    base = (
        (pl.col("start.distance") == 0)
        & text.str.contains(_AMP0_RE)
        & pl.col("start.down").is_between(1, 4)
        & pl.col("start.yardsToEndzone").is_between(1, 99)
        & (pl.col("type.text").str.contains(r"(?i)kickoff|extra point|two[- ]point|2pt") == False)  # noqa: E712
        & (pl.col("type.text").is_in(_TRY_TYPES) == False)  # noqa: E712
    )
    amp0 = (
        base
        & (prev("end.down") == pl.col("start.down"))
        & (prev_text.str.extract(_SPOT_RE, 1) == text.str.extract(_SPOT_RE, 1))
    )
    # same offense, previous snap started "Goal": the series is still goal-to-go --
    # unless its end text says otherwise. In the finals that end text is empty (119)
    # or also reads "Goal" at another spot (45), never a non-goal down, but a
    # conflicting one must not be overridden.
    series_goal = (
        base
        & (prev_text.is_null() | (prev_text == "") | prev_text.str.contains(r"(?i)goal"))
        & prev("start.downDistanceText").cast(pl.String).str.contains(r"(?i)goal")
        & (prev("start.team.id") == pl.col("start.team.id"))
        # ...and the series is still the same one: same period, the previous snap did
        # not end the possession, and the down did not reset. ESPN files overtime
        # possessions under one drive, so a team opening OT2 after closing OT1 would
        # otherwise inherit its own goal line ("1st & 0 at OHIO 25" -> 25, 400869264).
        & (prev("period.number") == pl.col("period.number"))
        & (prev("type.text").cast(pl.String).str.contains(_POSSESSION_END_RE) == False)  # noqa: E712
        & (pl.col("start.down") >= prev("start.down"))
        if {"start.team.id", "period.number"} <= set(plays.columns)
        else pl.lit(False)
    )
    return plays.with_columns(
        pl.when(amp0 & prev_text.str.contains(r"(?i)goal"))
        .then(pl.col("start.yardsToEndzone"))
        .when(amp0 & (prev("end.distance") > 0))
        .then(
            pl.min_horizontal(prev("end.distance"), pl.col("start.yardsToEndzone")).cast(
                plays.schema["start.distance"], strict=False
            )
        )
        .when(series_goal)
        .then(pl.col("start.yardsToEndzone"))
        .otherwise(pl.col("start.distance"))
        .alias("start.distance"),
    )


_RETURN_RE = re.compile(r"(?i)\breturn")
#: ...on a KICKOFF row specifically. Without this the resolver also fired on fumble
#: recoveries, whose text carries "returned to the WEST 45" and matches _RETURN_RE.
#: Two such rows changed in the backtest (401099813 p14 and p84). They may well be
#: the same defect -- both agreed with the next play, which is what the gate tests --
#: but the text-versus-field adjudication behind part (e) was measured on kickoff
#: returns only, so shipping fumble returns on it would be asserting more than was
#: checked.
#: KICKOFFS ONLY, and that scope is load bearing.
#:
#: Punt and interception returns look like candidates -- adjudicated against the
#: next real play on 2025, the text wins 93-26 on punts and 57-8 on interceptions.
#: But widening to them was backtested and REJECTED: on the 26 rows it moved, the
#: EPA distribution got worse rather than better (rows above |EPA| 4 went 1 -> 7,
#: maximum 4.22 -> 5.02), and spot checks disagree with the text as well as the
#: field -- "punt 58 yards to the LOU28 #5 C.Lacy return 21 yards to the LOU49"
#: was rewritten to 80 when the return plainly ends around 51.
#:
#: The next-play agreement that gate tests is evidently satisfiable by a value that
#: is still wrong on these classes, so they stay out until that is understood.
#: Fumble returns are out regardless: there the stored field beats the text 27-9.
_RETURN_CLASS_RE = re.compile(r"(?i)kickoff")
#: A return that reaches the endzone, or one wiped out, does not report a spot the
#: EP model should read: the scoring conventions and the nullification both put the
#: end state somewhere the text does not describe.
_RETURN_EXCLUDE_RE = re.compile(r"(?i)touchdown|nullif")


def _parse_return_spot(row: dict) -> str | None:
    """Resolve where a kick return finished, as ``"<side>:<yardline>"`` or None.

    Same contract as :func:`_parse_penalty_spot`, reading ``text`` rather than
    ``penalty_text``. The LAST spot in the text is the answer -- a return can be
    followed by an enforcement that moves the ball again, and the final mention is
    where it came to rest.
    """
    txt = row["text"]
    if not txt or not _RETURN_CLASS_RE.search(txt):
        return None
    if not _RETURN_RE.search(txt) or _RETURN_EXCLUDE_RE.search(txt):
        return None
    return _spot_from_text(txt, row)


def _parse_penalty_spot(row: _TextRow) -> str | None:
    """Resolve the penalty's enforcement spot to ``"<side>:<yardline>"`` or None.

    ``side`` is "home", "away", or "mid" for the 50. The caller turns that into a
    distance to the endzone once it knows which side has the ball -- the spot alone
    is ambiguous, and reading it as a distance is the bug this exists to prevent
    (a 15-yard flag pinning a team on its own 20 published as +5.52 EPA).

    The LAST spot in the clause is the enforcement result: the richer format states
    both ("15 yards from OU 47 to NEB38"), and the from-spot is where the ball was.
    """
    return _spot_from_text(row["penalty_text"], row)


#: "recovered by <TEAM>" in any case: 2014+ vendor text writes the school mixed-case
#: ("recovered by AlbSt", "Tenn", "MisSt"), which an ALL-CAPS pattern never sees.
_RECOVERY_TOKEN_RE = re.compile(r"(?i)recovered by\s+(?:the\s+)?([A-Za-z&][A-Za-z&.'\-]*)")
#: 2004-06 texts name the recoverer and put the school in parentheses after the
#: name: "recovered by Omar Jacobs (BGSU)". Matched on the text after the token.
#: The run of capitalized words starting at the token ("AlbSt Kimar Martin", "Troy Smith").
_CAPITALISED_RUN_RE = re.compile(r"[A-Z][A-Za-z&.'\-]*(?:\s+[A-Z][A-Za-z&.'\-]*){0,2}")
_RECOVERER_TEAM_PAREN_RE = re.compile(r"[A-Za-z.' \-]{0,40}?\(([A-Za-z&.]{2,10})\)")


def _is_plain_word(tok: str) -> bool:
    """A capitalized lower-case word ("Omar", "Tenn"), as opposed to a vendor code ("AlbSt", "SFLA")."""
    return len(tok) > 1 and tok[0].isupper() and tok[1:].islower()


def _recovery_abbrev_side(token: str, row: _TextRow, *, plain: bool, paren: bool) -> _Side | None:
    """Resolve an unambiguous prefix match in either direction against the two team codes."""

    if paren or (plain and len(token) < 3):  # "Al" is a name, not ALA's prefix.
        return None

    def matches(abbrev: str | None) -> bool:
        code = _squash_team(abbrev)
        return bool(code) and (code.startswith(token) or token.startswith(code))

    home = matches(row["homeTeamAbbrev"])
    away = matches(row["awayTeamAbbrev"])
    if home == away:
        return None
    return "home" if home else "away"


def _recovery_token_side(tok: str, row: _TextRow, *, paren: bool = False) -> _Side | None:
    """ "home" / "away" for one "recovered by" token, or None.

    An abbreviation match (equal, or either a prefix of the other) wins when it
    picks exactly one side. A vendor code ("AlbSt", "SFLA") is then scored like
    a penalty team token. Two token shapes get a stricter score, because the
    loose letter-subsequence tier misreads them:

    * a plain capitalized word may be the recoverer's first name ("recovered
      by Omar Jacobs"): it matches exactly, by prefix ("Houst"), as the mascot
      ("Hilltoppers"), or as a vowel-dropped spelling of the school name itself
      ("Eastrn", "Prdue", "Lvile"). "Omar" fits only by reaching into the mascot
      ("OKLAHOMA" + "SOONERS"), so it charges no one.
    * a 2004-06 parenthesized code ("(OSU)" for Oregon State) is an initialism:
      it matches exactly, by mascot, by prefix only from three letters ("(GA)"
      is Georgia, though Georgia Southern's abbreviation GASO starts with it),
      then by initialism on a tie. "OSU" is also a letter subsequence of
      "WASHINGTONSTATECOUGARS".
    """
    u = _squash_team(tok)
    if len(u) < 2:
        return None
    if side := _exact_side(u, row):
        return side
    plain = _is_plain_word(tok)
    if side := _recovery_abbrev_side(u, row, plain=plain, paren=paren):
        return side
    home, away, home_alias, away_alias = _team_candidates(row)
    if not (plain or paren):
        return _resolve_team_side(u, home, away, home_alias, away_alias)

    def score(cands: list[str], mascot: str | None) -> int:
        prefix = not paren or len(u) >= 3
        best = (
            3 if u in cands else 2 if prefix and any(x and (x.startswith(u) or u.startswith(x)) for x in cands) else 0
        )
        if u == _squash_team(mascot):
            best = max(best, 2)
        # the school name itself (abbreviation, name, alt name -- not name+mascot), same initial
        if plain and not best and len(u) >= 4 and any(x and x[0] == u[0] and _is_char_subseq(u, x) for x in cands[:3]):
            best = 1
        return best

    hs, aws = score(home, row["homeTeamMascot"]), score(away, row["awayTeamMascot"])
    if hs == aws:
        hs, aws = int(u in home_alias), int(u in away_alias)
    if hs == aws:
        return None
    return "home" if hs > aws else "away"


#: An enforced kick-catch interference: the receiving team keeps the ball, so the other team's recovery does not stand.
_CATCH_INTERFERENCE_RE = re.compile(
    r"(?i)\bkick catch(?:ing)? interference\b(?!(?:(?!\bpenalty\b).)*\b(?:declined|off-?set(?:ting)?)\b)"
)


def _interference_side(row: _TextRow, text: str, start: int) -> _Side | None:
    """Attribute only the foul containing the interference, including team-first penalty text."""
    # Strip the ball recovery before reading team-first text like "recovered by LSU ARKANSAS Penalty".
    text = _RECOVERY_TOKEN_RE.sub("", text[:start])
    # ESPN can omit a second PENALTY after a declined or offsetting foul.
    clauses = re.split(r"(?i)\b(?:declined|off-?set(?:ting)?)\b", text)
    if len(clauses) > 1:
        text = clauses[-1].strip(" ,.;")
        if not re.search(r"(?i)\bpenalty\b", text):
            text = "PENALTY " + text
    markers = list(re.finditer(r"\bpenalty\b", text, re.I))
    if len(markers) > 1:
        last = markers[-1]
        if last.group() == "PENALTY":
            text = text[last.start() :]
        else:
            text = text[: last.start()].rsplit(",", 1)[-1] + text[last.start() :]
    return _parse_penalty_team_side({**row, "text": text})


def _standing_recoveries(sides: list[_Side | None], row: _TextRow) -> list[_Side | None]:
    """``sides`` without the recoveries of the team penalized for kick-catch interference."""
    text = row["_clean_text"]
    if not text or not (match := _CATCH_INTERFERENCE_RE.search(text)):
        return sides
    penalized = _interference_side(row, text, match.start())
    return [None if side == penalized else side for side in sides]


def _parse_recovery_sides(row: _TextRow) -> list[_Side | None]:
    """The ordered recovering sides of a play's "recovered by <TEAM>" clauses.

    One entry per clause (a ball that changes hands twice has two), each
    ``"home"`` / ``"away"`` or None when the clause names no team. A
    parenthesized school after the recoverer's name ("recovered by Omar Jacobs
    (BGSU)") is preferred to the first word when it names a side. Reads the overturn-stripped text in
    ``row["_clean_text"]`` and the team name columns. Measured on the published
    2010 / 2016 / 2022 seasons, resolving mixed-case tokens lifts team
    fumbles-lost parity from 84 / 87 / 86% to 93 / 97 / 87%.
    """
    text = row["_clean_text"]
    if not text:
        return []
    sides: list[_Side | None] = []
    for m in _RECOVERY_TOKEN_RE.finditer(text):
        paren = _RECOVERER_TEAM_PAREN_RE.match(text, m.end(1))
        tok = m.group(1)
        # "(OH)" in "Miami (OH)" is part of the school's name, not a code: only a paren
        # that resolves wins; otherwise the token reads as usual.
        side = _recovery_token_side(paren.group(1), row, paren=True) if paren else None
        if side:
            sides.append(side)
            continue
        run = _CAPITALISED_RUN_RE.match(text, m.start(1))
        words = run.group(0).split() if run else [tok]
        # a run of two or more that spells a school: "NC STATE", "FLORIDA ST Name"
        if side := _run_side(words, row):
            sides.append(side)
        elif len(words) == 2 and not tok.isupper():
            # Exactly two capitalized words then a clause ("recovered by Troy Smith at the ...")
            # is the recoverer's name, not school + player ("recovered by AlbSt Kimar Martin").
            # It names a team only as a whole school spelling ("Eastrn Michigan").
            sides.append(_two_word_school_side("".join(words), row))
        else:
            sides.append(_recovery_token_side(tok, row))
    return _standing_recoveries(sides, row)


#: The words after "recovered by": a team token and/or the recoverer's name ("CARK Cameron Keys",
#: "Omar Jacobs (BGSU)", "AlbSt Kimar Martin Jr."), up to a clause break.
_RECOVERER_RUN_RE = re.compile(r"[A-Za-z&][A-Za-z&.'\-]*(?:\s+[A-Z][A-Za-z.'\-]*){0,4}")


#: The jersey form 2025+ vendor text uses: "recovered by UKY #91 J.Williams", the team token optional.
_RECOVERER_JERSEY_RE = re.compile(r"(?:[A-Za-z&][A-Za-z&.'\-]*\s+)?#(\d{1,2})\s+([A-Za-z])\.\s?([A-Za-z][A-Za-z'\-]*)")


def _jersey_key(jersey: str | int | None, first: str | None, last: str | None, *, initial: bool = True) -> str | None:
    """``"#91 j williams"``: jersey, first initial, first word of the surname, as box and text both spell it.

    ``initial=False`` gives ``"#91 williams"``, jersey + surname only (the hurrier match: a nickname's
    initial need not be the roster first name's).
    """
    surname = _norm_player_name(last).split()
    first_initial = _norm_player_name(first)[:1]
    number = str(jersey or "").strip()
    if not number or not surname or (initial and not first_initial):
        return None
    number = str(int(number)) if number.isdigit() else number  # "07" is "#7"; a box jersey can be "9F"
    return f"#{number} {first_initial} {surname[0]}" if initial else f"#{number} {surname[0]}"


#: A name as the 2025+ vendor text writes it: "B.Mohr", "M.Abou Jaoude", "J.van den Berg", "A.Holmes Jr.",
#: "R.Aguirre, Jr.". A suffix, a lowercase particle or a capitalized word continues it; any other word ends it
#: ("PENALTY", "and", "for", "return"), as do a comma (other than before a suffix), a period and "(". In the 2025-26
#: text the only multi-word surname it reads is "Abou Jaoude"; a capitalized clause word straight after a name
#: ("B.Mohr End Of Play", no comma) would join it, and none does.
_JERSEY_FORM_NAME = (
    r"[A-Za-z]\.\s?[A-Za-z][A-Za-z'\-]*"
    r"(?:,?\s(?:(?:Jr|Sr)\.?|(?:III|II|IV|V)\b)|\s(?:(?:van|von|den|der|de|la|le|du|del)\b|[A-Z][a-z][A-Za-z'\-]*))*"
)
#: "QB hurried by #94 B.Mohr" / "hurried by #8 J.Fedd and #59 J.Lopez" (2025+ text; no play names a third).
#: Only "hurried by" folds case (the inline toggle): the name rules above need case.
_QB_HURRY_JERSEY_RE = (
    rf"(?i:hurried by)\s+#(?P<jersey>\d{{1,2}})\s+(?P<name>{_JERSEY_FORM_NAME})"
    rf"(?:\s+and\s+#(?P<jersey2>\d{{1,2}})\s+(?P<name2>{_JERSEY_FORM_NAME}))?"
)
#: The pre-2014 form, a full name: "hurried by Kalvin Cressel.", "hurried by T.J. Greenstone.". Two to four
#: capitalized words, so "hurried by Team.", "hurried by PENALTY SYR ..." and the 2022-24 "hurried by HARVEY,
#: Jahfari" give no name.
_QB_HURRY_FULL_NAME_RE = r"(?i:hurried by)\s+(?P<name>[A-Z][A-Za-z.'\-]*(?:\s[A-Z][a-z][A-Za-z'\-]*){1,3})"


def _qb_hurrier_cols() -> list[pl.Expr]:
    """``qb_hurry_player_name`` / ``_jersey`` (and ``...2`` for a second hurrier), read from the play text.

    The ids come later, in ``__attach_player_ids``, from the defense's roster and box score.
    """
    jersey_form = pl.col("text").str.extract_groups(_QB_HURRY_JERSEY_RE)
    return [
        pl.coalesce(jersey_form.struct.field("name"), pl.col("text").str.extract(_QB_HURRY_FULL_NAME_RE, 1)).alias(
            "qb_hurry_player_name"
        ),
        jersey_form.struct.field("jersey").alias("qb_hurry_player_jersey"),
        pl.lit(None, dtype=pl.Int64).alias("qb_hurry_player_id"),
        jersey_form.struct.field("name2").alias("qb_hurry_player_name2"),
        jersey_form.struct.field("jersey2").alias("qb_hurry_player_jersey2"),
        pl.lit(None, dtype=pl.Int64).alias("qb_hurry_player_id2"),
    ]


def _box_recoverer_side(text: str, start: int, box_sides: dict[str | None, _Side]) -> _Side | None:
    """ "home" / "away" for the recoverer named at ``text[start:]``, from the box score, or None.

    Reads the jersey form ("UKY #91 J.Williams") first, then a full name: the longest run of
    words, with and without the leading team token. A name counts only when the box score places
    it on exactly one side (``box_sides`` holds only those).
    """
    jm = _RECOVERER_JERSEY_RE.match(text, start)
    if jm:
        side = box_sides.get(_jersey_key(jm.group(1), jm.group(2), jm.group(3)))
        if side:
            return side
    run = _RECOVERER_RUN_RE.match(text, start)
    words = run.group(0).split() if run else []
    for k in range(len(words), 1, -1):
        for cand in (words[1:k], words[:k]):
            side = box_sides.get(_norm_player_name(" ".join(cand)))
            if side:
                return side
    return None


def _recovery_sides_by_recoverer(box_sides: dict) -> _Callable[[_TextRow], list[_Side | None]]:
    """``_parse_recovery_sides``, with each clause's side taken from its recoverer's box-score team.

    ESPN's "recovered by <TEAM> <Name>" token is not reliable: on 401752674 (2025) it reads CARK for
    two Missouri recoveries, which turned an own recovery into a turnover and a turnover into an own
    recovery. The recoverer is a named athlete, and the box score (in the summary, so offline
    rebuilds have it too) says which team he played for. The text token stays the fallback for a
    recoverer the box score does not list, or lists on both sides.
    """

    def parse(row: _TextRow) -> list[_Side | None]:
        sides = _parse_recovery_sides(row)
        text = row["_clean_text"]
        if not text or not box_sides:
            return sides
        for i, m in enumerate(_RECOVERY_TOKEN_RE.finditer(text)):
            side = _box_recoverer_side(text, m.start(1), box_sides)
            if side and i < len(sides):
                sides[i] = side
        return _standing_recoveries(sides, row)

    return parse


def _two_word_school_side(run: str, row: _TextRow) -> _Side | None:
    """ "home" / "away" when a two-word run spells one side's school name, else None.

    The run must fit inside the school name -- as a prefix, or letter by letter with the
    same initial -- so "EASTRNMICHIGAN" is Eastern Michigan while "TROYSMITH" is no team.
    """
    u = _squash_team(run)
    home, away, _, _ = _team_candidates(row)

    def fits(cands: list[str]) -> bool:
        return any(x and x[0] == u[0] and (x.startswith(u) or _is_char_subseq(u, x)) for x in cands[1:3])

    hit_h, hit_a = fits(home), fits(away)
    if hit_h == hit_a:
        return None
    return "home" if hit_h else "away"


def _penalty_run_side(words: list[str], direction: str, row: _TextRow) -> _Side | None:
    """Resolve the longest school spelling or code in the words next to a penalty."""
    runs = [words[:k] if direction == "prefix" else words[-k:] for k in range(len(words), 0, -1)]
    toks = [t for t in (_squash_team(" ".join(run)) for run in runs) if len(t) >= 2]
    # a code in any run first ("ASU HL" is a letter subsequence of GEORGIASOUTHERNEAGLES), up to a run that
    # spells a school ("NC State" is not North Carolina's "NC")
    for tok in toks:
        if _spelled_side(tok, row):
            break
        if side := _code_side(tok, row):
            return side
    for tok in toks:
        if side := _token_side(tok, row):
            return side
    return None


def _parse_penalty_team_side(row: _TextRow) -> _Side | None:
    """Resolve the PENALIZED team from play text to ``"home"`` / ``"away"`` / None.

    Attribution is a binary choice per game, so the extracted team token only
    has to match ONE side's candidate strings (abbreviation, school name, alt
    name, name+mascot) better than the other's. Ambiguous or unmatched tokens
    return None so the caller can fall back to the penalty-label heuristic
    instead of guessing wrong. Measured on the published 2025 season: 98.6%
    of penalty rows resolve, with rule-identity precision (False Start 99.0%
    offense, Roughing the Passer 99.3% defense, Defensive Offside 100%).
    """
    text = row["text"]
    if not text:
        return None
    for rx, direction in _PENALTY_TOKEN_RES:
        for m in rx.finditer(text):
            words = m.group(1).split()
            # "recovered by LSU ARKANSAS Penalty," names two schools. The first
            # token belongs to the recovery. Do not let its code win the foul.
            if (
                direction == "suffix"
                and len(words) > 1
                and re.search(r"(?i)\brecovered by\s+$", text[: m.start(1)])
                and not _spelled_side(_squash_team(" ".join(words)), row)
                and _recovery_token_side(words[0], row)
                and all(word.isupper() for word in words[1:])
                and (foul := _penalty_run_side(words[1:], direction, row))
            ):
                return foul
            if side := _penalty_run_side(words, direction, row):
                return side
    return None


_SPOT_TOKEN_RE = r"(?:([A-Za-z][A-Za-z&.\-]*(?: [A-Za-z][A-Za-z&.\-]*)?)\.? ?)?(\d{1,2})\b"
_CATCH_SPOT_RE = r"(?i)(?:caught at|thrown to) (?:the )?" + _SPOT_TOKEN_RE
_END_SPOT_RE = r"(?i)to the " + _SPOT_TOKEN_RE


def _spot_key(abbr: pl.Expr) -> pl.Expr:
    """Normalize a text abbreviation for matching: upper-case, no spaces or dots."""
    return abbr.str.to_uppercase().str.replace_all(r"[ .]", "")


def _with_catch_spot(play_df: pl.DataFrame) -> pl.DataFrame:
    """Read the catch location and resolve abbreviations against this game's end spots."""
    play_df = play_df.with_columns(
        _catch_abbr=_spot_key(pl.col("text").str.extract(_CATCH_SPOT_RE, 1)),
        _catch_yardline=pl.col("text").str.extract(_CATCH_SPOT_RE, 2).cast(pl.Int64),
    )
    # Learn this game's text abbreviations from its end spots, then side the
    # catch spot with that map first; ESPN's abbreviation is only the fallback.
    sides = _spot_side_map(play_df)
    if sides.height:
        return play_df.join(sides, on="_catch_abbr", how="left")
    return play_df.with_columns(_catch_team=pl.lit(None, dtype=play_df.schema["pos_team"]))


def _spot_side_map(play_df: pl.DataFrame) -> pl.DataFrame:
    """Learn which team each text abbreviation refers to, from this game's end spots.

    For every play whose text carries a "... to the ABC nn" spot (the LAST one
    when there are several) and whose ESPN ``end.yardsToEndzone`` is known, the yardline is either ``nn`` (ABC is the
    defending team's side) or ``100 - nn`` (ABC is the possessing team's side).
    Each such play votes; the majority per abbreviation wins, with a floor of two
    votes and 60% agreement so a single mis-stated spot cannot flip a side. The
    50 is skipped (it votes for both).

    Returns:
        polars.DataFrame: ``_catch_abbr`` (normalized key) -> ``_catch_team``
        (team id, same dtype as ``pos_team``); empty when the frame lacks the
        columns the vote needs.
    """
    needed = {"text", "end.yardsToEndzone", "pos_team", "def_pos_team"}
    if not needed.issubset(play_df.columns):
        return pl.DataFrame(schema={"_catch_abbr": pl.Utf8, "_catch_team": play_df.schema["pos_team"]})
    # A play can carry several "to the ..." spots (a fumble return, a penalty
    # restatement); ESPN's end.yardsToEndzone describes the LAST one.
    last_spot = pl.col("text").str.extract_all(_END_SPOT_RE).list.last()
    votes = (
        play_df.select(
            _catch_abbr=_spot_key(last_spot.str.extract(_END_SPOT_RE, 1)),
            _yl=last_spot.str.extract(_END_SPOT_RE, 2).cast(pl.Int64),
            _end=pl.col("end.yardsToEndzone").cast(pl.Int64),
            _pos=pl.col("pos_team"),
            _def=pl.col("def_pos_team"),
        )
        .drop_nulls(["_catch_abbr", "_yl", "_end"])
        .filter(pl.col("_yl") != 50)
        .with_columns(
            _catch_team=pl.when(pl.col("_end") == 100 - pl.col("_yl"))
            .then(pl.col("_pos"))
            .when(pl.col("_end") == pl.col("_yl"))
            .then(pl.col("_def"))
            .otherwise(None)
        )
        .drop_nulls("_catch_team")
        .group_by("_catch_abbr", "_catch_team")
        .len()
    )
    if votes.height == 0:
        return votes.select("_catch_abbr", "_catch_team")
    return (
        votes.with_columns(_total=pl.col("len").sum().over("_catch_abbr"))
        .sort(["_catch_abbr", "len"], descending=[False, True])
        .unique(subset=["_catch_abbr"], keep="first", maintain_order=True)
        .filter((pl.col("len") >= 2) & (pl.col("len") >= 0.6 * pl.col("_total")))
        .select("_catch_abbr", "_catch_team")
    )


def _flag_stale_post_final(df: pl.DataFrame, cand: pl.Expr) -> pl.DataFrame:
    """Flag a stale block filed after "End of 4th quarter" as late, when the game would end on it.

    A non-scoring play filed after the regulation-ending marker ("End of 4th quarter") at a score
    that is not the marker's is a stale late filing, whatever its clock: ESPN filed a whole block
    at one clock (401762508's three Memphis incompletions at Q2 0:23) or at the marker's own 0:00
    (401757303), so the clock test flags only the block's first row, if any, and the rest end the
    game on their stale score. 2025's 401757303, 401761635 and 401762508 ended on such a block.
    Sets ``_late`` and ``_post`` on those rows; ``df`` carries the ``_late``/``_post``/``_per``
    working columns of ``_reorder_late_inserts``.
    """
    finals = ("homeFinalScore", "awayFinalScore")
    if {"homeScore", "awayScore", "scoringPlay", *finals} <= set(df.columns):
        reg_end = ((pl.col("_per") == 4) & pl.col("type.text").str.contains(r"(?i)^end\b")).fill_null(False)
        marker = [pl.when(reg_end).then(pl.col(c)).forward_fill().shift(1) for c in ("homeScore", "awayScore")]
        df = df.with_columns(
            _stale=(
                reg_end.cum_max().shift(1).fill_null(False)
                & cand
                & (pl.col("scoringPlay") == False)
                & ((pl.col("homeScore") != marker[0]) | (pl.col("awayScore") != marker[1]))
            ).fill_null(False)
        )
        # Only where the game would end on one: its last scored row is a stale filing the clock
        # test leaves in place, off the header's final (none before the game is final). A stale
        # row the clock test already moves is left to it (401756966).
        last = df.filter(pl.col("homeScore").is_not_null()).tail(1)
        final = (df[finals[0]].max(), df[finals[1]].max())
        if (
            last.height
            and None not in final
            and last["_stale"][0]
            and not last["_late"][0]
            and (last["homeScore"][0], last["awayScore"][0]) != final
        ):
            df = df.with_columns(_late=pl.col("_late") | pl.col("_stale"), _post=pl.col("_stale"))
        df = df.drop("_stale")
    return df


def _drop_reissued_copies(df: pl.DataFrame) -> pl.DataFrame:
    """Drop stale post-final filings that re-issue a play ESPN already has in place.

    A stale filing with an in-place row of the same sequence and text (bar the leading clock) is
    ESPN re-issuing a play it has in place, and goes (401761635's 10-7 copy, three of 401757303's
    42-23 copies). A shared sequence alone is not enough: ESPN reuses one for a different play
    (401752755 seq 43), and those move like any late insert. ``_pos`` is renumbered after the drop.
    """
    if "text" in df.columns:
        df = df.with_columns(_txt=pl.col("text").str.replace(r"^\(\d+:\d+\)\s*", "").str.to_lowercase())
        in_place = df.filter(pl.col("_late") == False).select("_seq", "_txt").unique().with_columns(_dup=pl.lit(True))
        df = (
            df.join(in_place, on=["_seq", "_txt"], how="left", maintain_order="left")
            .filter(~(pl.col("_post") & pl.col("_dup")).fill_null(False))
            .drop("_pos", "_txt", "_dup")
            .with_row_index("_pos")
        )
    return df


def _add_try_targets(df: pl.DataFrame, target: pl.DataFrame) -> pl.DataFrame:
    """Give a late try row the slot right after its touchdown.

    A try row fails the drive test when ESPN files it under a pseudo drive ("...0") or
    sequences it past the kickoff that follows (401628559: a defensive two with id
    ...104999903 and sequence 102998955, after the next drive's kneel). It belongs right
    after its touchdown: the last one sequenced before it in the same period. Only
    defensive twos meet this in 2014-2026 (7 rows, 2020-24).
    """
    tries = df.filter(pl.col("_late") & pl.col("type.text").is_in(_TRY_TYPES)).join(target, on="_pos", how="anti")
    if tries.height:
        tds = df.filter((pl.col("_late") == False) & pl.col("type.text").str.contains("(?i)touchdown")).select(
            _tpos="_pos", _tseq="_seq", _tper="_per"
        )
        target = pl.concat(
            [
                target,
                tries.select("_pos", "_seq", "_per")
                .join(tds, how="cross")
                .filter((pl.col("_tseq") < pl.col("_seq")) & (pl.col("_tper") == pl.col("_per")))
                .sort("_tseq")
                .group_by("_pos")
                .agg(pl.col("_tpos").last()),
            ]
        )
    return target


def _reorder_late_inserts(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Move plays ESPN inserted late (2014+ feed) back to where their sequence says they belong.

    ESPN occasionally adds a play after the fact with a fresh, *later* ``id`` but the
    ``sequenceNumber`` and clock of its true position, so id order shows it 30+ rows late
    and the EP/WP lag reads a foreign play's end state (401856766 p130: EPA +7.30 for a
    7-yard run). A row is a late insert when its sequence drops below the running maximum
    AND its clock is earlier than the previous row's. It moves to just after the last
    unflagged row with a smaller sequence, and only when that neighborhood is its own
    drive (the target row or the one after it). Measured on the published seasons: 2025
    286 better / 18 worse neighborhoods, 2014-24 <=3 worse per season; pre-2014
    ``sequenceNumber`` is not chronological and the detector is catastrophic there, so
    the pass is gated to season >= 2014 (ledger section 3.3e).

    Stale filings after "End of 4th quarter" are flagged by ``_flag_stale_post_final`` and their
    re-issued copies dropped by ``_drop_reissued_copies``.
    """
    needed = {"season", "drive.id", "start.adj_TimeSecsRem"}
    if not needed <= set(plays_df.columns) or plays_df.height < 3:
        return plays_df
    if (plays_df["season"].cast(pl.Int32, strict=False).max() or 0) < 2014:
        return plays_df
    df = plays_df.with_row_index("_pos").with_columns(
        _seq=pl.col("sequenceNumber").cast(pl.Int64, strict=False),
        _t=pl.col("start.adj_TimeSecsRem").cast(pl.Float64, strict=False),
        _drv=pl.col("drive.id").cast(pl.Utf8),
        _per=pl.col("period.number").cast(pl.Int32, strict=False),
    )
    cand = (
        (pl.col("_seq") < pl.col("_seq").cum_max())
        & (pl.col("_per") < 5)
        & ~pl.col("type.text").str.contains("(?i)timeout|end")
    )
    # null anywhere (first row's shift, a null sequence) means "not late", and the
    # row must stay a valid target candidate rather than vanish from both filters
    df = df.with_columns(
        _late=(cand & (pl.col("_t") > pl.col("_t").shift(1) + 5)).fill_null(False), _post=pl.lit(False)
    )
    df = _flag_stale_post_final(df, cand)
    if not df["_late"].any():
        return plays_df
    df = _drop_reissued_copies(df)
    plays_df = df.drop("_pos", "_seq", "_t", "_drv", "_per", "_late", "_post")
    if not df["_late"].any():
        return plays_df
    fixed = df.filter(pl.col("_late") == False).select("_pos", "_seq", "_drv")
    late = df.filter(pl.col("_late")).select("_pos", "_seq", "_drv")
    target = (
        late.join(fixed.rename({"_pos": "_tpos", "_seq": "_tseq", "_drv": "_tdrv"}), how="cross")
        .filter(pl.col("_tseq") < pl.col("_seq"))
        # the target is the row with the GREATEST sequence below this one, not the
        # last-positioned one: an unflaggable misfiled row with a low sequence can sit
        # far later in id order (401754582, seq 81 filed at Q2 0:00) and must not attract
        # the moving row.
        .sort(["_tseq", "_tpos"])
        .group_by("_pos")
        .agg(pl.col("_tpos").last(), pl.col("_tdrv").last(), pl.col("_drv").first())
        .join(
            df.select((pl.col("_pos") - 1).alias("_tpos"), pl.col("_drv").alias("_ndrv")),
            on="_tpos",
            how="left",
        )
        .filter((pl.col("_tdrv") == pl.col("_drv")) | (pl.col("_ndrv") == pl.col("_drv")))
        .select("_pos", "_tpos")
    )
    target = _add_try_targets(df, target)
    if target.height == 0:
        return plays_df
    return (
        df.join(target, on="_pos", how="left")
        .with_columns(
            _key=pl.when(pl.col("_tpos").is_not_null())
            .then(pl.col("_tpos").cast(pl.Float64) + 0.5)
            .otherwise(pl.col("_pos").cast(pl.Float64))
        )
        # Several late inserts can share one target slot (401856766: seq 91 and 92
        # both belong after seq 90); the sequence decides among them, then, in a stale
        # post-final block only, the down (401762508 files its 1st-, 2nd- and 3rd-down
        # incompletions all as seq 92 at one clock, 3rd first).
        .sort(
            [
                "_key",
                "_seq",
                *(
                    [pl.when(pl.col("_post")).then(pl.col("start.down").cast(pl.Int64, strict=False))]
                    if "start.down" in df.columns
                    else []
                ),
            ],
            maintain_order=True,
            nulls_last=True,
        )
        .drop("_pos", "_seq", "_t", "_drv", "_per", "_late", "_post", "_tpos", "_key")
    )


def _place_tries_filed_after_the_kickoff(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Put a try ESPN filed after the next kickoff back behind its touchdown.

    ESPN sometimes files a defensive two with an id and sequence past the kickoff that
    follows its touchdown, at the touchdown's clock: touchdown, kickoff, then "Zack Sanchez
    return for defensive PAT" (400547867, 400548185, 400548250, 400852742, 401524046). No
    clock steps back, so ``_reorder_late_inserts`` never flags it; the kickoff took the
    touchdown's end state and the try the kickoff's. A try row right after a kickoff, whose
    touchdown is the row before that in the same period and at the same clock, swaps with
    the kickoff. Over the corpus (2004-2026, id order) the shape occurs in exactly those five
    games, all 2014-23, all defensive twos.
    """
    if not {"type.text", "period.number", "start.adj_TimeSecsRem"} <= set(plays_df.columns):
        return plays_df
    t, per, clk = pl.col("type.text"), pl.col("period.number"), pl.col("start.adj_TimeSecsRem")
    misfiled = (
        t.is_in(_TRY_TYPES)
        & t.shift(1).is_in(kickoff_vec)
        & t.shift(2).str.contains("(?i)touchdown")
        & (per == per.shift(2))
        & (clk == clk.shift(2))
    ).fill_null(False)
    if not plays_df.select(misfiled.any()).item():
        return plays_df
    return (
        plays_df.with_row_index("_pos")
        .with_columns(_key=pl.when(misfiled).then(pl.col("_pos") - 1.5).otherwise(pl.col("_pos")))
        .sort("_key", maintain_order=True)
        .drop("_pos", "_key")
    )


#: A play's start state within its ESPN drive and period (the textless-echo and copy rules' key).
_ECHO_STATE = ["drive.id", "period.number", "start.team.id", "start.down", "start.distance", "start.yardsToEndzone"]


def _drop_textless_echoes(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Drop the textless echoes of :func:`_drop_espn_play_copies` (it needs no clock, so the play invariants
    run it on the raw drives too, ahead of :func:`_overtime_refilings`).

    A textless echo is a row with no text whose drive has a texted row of the same type, period and start
    state. ESPN files it before the play at the previous play's clock (401403886, 2022: ten punts and sacks,
    each booked twice) or after it (2007-15), not always next to it (292760096 files 124, 125, 127, 128: two
    echoes, then their plays). The texted twin stays.
    """
    twin = [*_ECHO_STATE, "type.text"]
    if not {*twin, "text"} <= set(plays_df.columns):
        return plays_df
    marker = pl.col("type.text").str.contains(r"(?i)^(?:timeout|end\b)").fill_null(False) | pl.col("text").str.contains(
        r"(?i)^end of"
    ).fill_null(False)
    textless = pl.col("text").cast(pl.Utf8).str.strip_chars().fill_null("") == ""
    rows_ = plays_df.with_row_index("_p")
    echo_of_text = (
        rows_.filter(textless & ~marker & (pl.col("start.yardsToEndzone") != 0))
        .drop_nulls(twin)
        .join(rows_.filter(~textless).select(twin).drop_nulls().unique(), on=twin, how="semi")["_p"]
    )
    return rows_.filter(~pl.col("_p").is_in(echo_of_text.implode())).drop("_p")


def _drop_espn_play_copies(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Drop the play copies ESPN files that the adjacent-copy dedupe cannot see.

    Each repeats a real play under a fresh ``id``; 401752854 (Oregon @ Penn State 2025) carries
    all three:

    * **Stub echo** -- the row after a play repeats its text, period and start down/distance
      but carries ``start.yardsToEndzone`` 0 where the play has a spot (the echo's real spot
      is in ``start.yardLine``; pre-2005 feeds, with no spot on any row, are not stubs).
      The adjacent-copy rule compares the start spot, so the pair survived. The echo goes,
      but its play type is kept: it corrects the original's (401752854 files its punts,
      kickoffs, a run and a missed field goal first as "Pass Completion").
    * **Stale drive copy** -- ESPN files a batch of a drive's plays at the drive's start clock
      (or the period's), ahead of the same plays at their real clocks (Q4 15:00: four plays
      that recur at 14:55, 14:23, 14:15, 13:00). A row is a copy when a later row in its drive
      has the same period, start state and play type at a lower clock, and its clock is a
      batch: at least two of its rows have such a twin with identical text. The batch's
      reworded rows (a penalty in gamebook form, an incompletion naming no target) go with
      it. A real play has no later twin in its own drive, and a replayed down twins at most
      one row at a clock.
    * **Copy across a marker** -- the same play (text, period, clock, start state) filed on
      both sides of a timeout or end-of-period row, which the adjacent-copy rule never
      compares. The first copy goes, as it does there.
    * **Textless echo** -- a row with no text beside a texted row of the same type, period and
      start state, filed before the play at the previous play's clock (2009-13, 2021-22) or
      after it (2007-15). It goes; the texted twin stays.
    * **Copy outside its drive** -- the same play (drive, period, clock, start state, type and
      text) filed under a second id that the id sort puts outside its drive, where neither
      neighbor is in that drive (401420836: an 11:58 rush among the 14:43 plays two drives
      earlier, and a 10:44 punt after the next drive's first run). The stranded copy goes;
      the copy inside its drive stays, so a down replayed in its own drive is never touched.
      A clock that half its period's rows share (a clockless feed's 0:00, an old overtime's
      15:00) tells no plays apart, and such a row is never called a copy. "Half" is a safe
      margin, not a boundary the data sets: the one known wrong drop (401327913's kickoffs)
      sat at 95%, and 0.6-0.9 would drop only more real copies (17 rows at 0.6). Over the
      23,024 cfb-raw games this step drops 490 rows in 235 games (213 of them punts), each
      with its twin kept (489 fewer rows after the whole pipeline); 438 sit next to that twin
      in ESPN's feed.

    * **Stale overtime filing** -- an overtime drive whose plays ESPN filed twice, the stale copy
      under an earlier period's label: :func:`_drop_overtime_refilings`, which runs right after.

    Timeouts and end-of-period rows are never dropped, except inside a stale overtime filing, and
    neither is a play without a start spot (``start.yardsToEndzone`` 0), which leaves the spotless
    2004 feed to the adjacent rule.
    """
    state = _ECHO_STATE
    if not {*state, "type.text", "text", "start.adj_TimeSecsRem"} <= set(plays_df.columns):
        return plays_df
    marker = pl.col("type.text").str.contains(r"(?i)^(?:timeout|end\b)").fill_null(False) | pl.col("text").str.contains(
        r"(?i)^end of"
    ).fill_null(False)
    plays_df = _drop_textless_echoes(plays_df)
    same_as_prev = [pl.col(c) == pl.col(c).shift(1) for c in ["text", *state[1:5]]]
    zero_spot = (pl.col("start.yardsToEndzone") == 0) & (pl.col("start.yardsToEndzone").shift(1) != 0)
    stub = (zero_spot & pl.all_horizontal(same_as_prev)).fill_null(False) & ~marker
    df = plays_df.with_row_index("_pos").with_columns(_stub=stub)
    retype = (pl.col("_stub").shift(-1) == True) & pl.col("type.text").shift(-1).is_not_null()
    df = df.with_columns(
        [
            pl.when(retype).then(pl.col(c).shift(-1)).otherwise(pl.col(c)).alias(c)
            for c in ("type.id", "type.text", "type.abbreviation")
            if c in df.columns
        ]
    ).filter(pl.col("_stub") == False)
    key = [*state, "type.text"]
    # a play with no start spot (every row of a pre-2005 feed) has too little state to twin
    rows = df.filter(~marker & (pl.col("start.yardsToEndzone") != 0)).select(
        "_pos", *key, "text", _t="start.adj_TimeSecsRem"
    )
    # a null key never twins: polars (1.40-1.44) matches rows whose join key has four or more null
    # columns, despite nulls_equal=False, so drop them before the self-join
    keyed = rows.drop_nulls(key)
    twins = (
        keyed.join(keyed.select(*key, _lpos="_pos", _ltext="text", _lt="_t"), on=key)
        .filter((pl.col("_lpos") > pl.col("_pos")) & (pl.col("_lt") < pl.col("_t")))
        .group_by("_pos", "period.number", "_t")
        .agg(_exact=(pl.col("text") == pl.col("_ltext")).any())
    )
    stale = twins.filter(pl.col("_exact").sum().over("period.number", "_t") >= 2)["_pos"].to_list()
    copy = ["text", "_t", *state[1:]]
    echo = (
        rows.filter(~pl.col("_pos").is_in(stale))
        .filter(pl.all_horizontal([pl.col(c) == pl.col(c).shift(-1) for c in copy]).fill_null(False))["_pos"]
        .to_list()
    )
    df = df.filter(~pl.col("_pos").is_in(stale + echo)).drop("_pos", "_stub")
    return _drop_stranded_copies(df, [*key, "text", "start.adj_TimeSecsRem"], marker)


#: A snap's whole state, start and end, within its ESPN drive: two overtime snaps that agree on all of it are one play.
_OT_REFILING_KEY = [
    "drive.id",
    "start.team.id",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "end.down",
    "end.yardsToEndzone",
]


def _ot_glued_sources(filings: dict, by_words: dict) -> dict:
    """A concatenated ESPN row can repeat a snap from another drive (401282717105000004).

    Only accept a full repeated prefix at the same team, down, start and end spots.
    The original must belong to a drive with a single filing, so it cannot itself be removed.
    """
    drives: dict[str, set[int]] = {}
    for drive, label in filings:
        drives.setdefault(drive, set()).add(label)
    sources: dict[int, dict[tuple, list[int]]] = {}
    for (drive, label), positions in filings.items():
        if len(drives[drive]) == 1:
            for pos in positions:
                key = by_words[pos]
                if key is not None:
                    sources.setdefault(label, {}).setdefault((*key[1:3], *key[4:7]), []).append(pos)
    return sources


def _ot_witnesses(own: list[int], later: list[int], key: dict, needed: int, sources: dict | None) -> list[int] | None:
    """Pair each earlier snap with a distinct retained play. A partial filing never suffices."""
    matched = []
    unmatched = []
    for pos in own:
        value = key[pos]
        twin = next((j for j in later if j not in matched and value is not None and key[j] == value), None)
        if twin is None:
            unmatched.append(value)
        else:
            matched.append(twin)
    # A pasted description alone cannot establish a copied filing. Require two exact pairs first.
    if sources and len(matched) >= 2 and len(unmatched) == 1 and unmatched[0] is not None:
        twin = _glued_witness(unmatched[0], key, sources)
        if twin is not None:
            matched.append(twin)
    return matched if len(matched) >= needed else None


def _glued_witness(value: tuple, key: dict, sources: dict[tuple, list[int]]) -> int | None:
    for j in sources.get((*value[1:3], *value[4:7]), []):
        words = key[j][-1]
        if value[-1].startswith(words + " ") and value[-1].count(words) >= 2:
            return j
    return None


def _stale_ot_witnesses(filings: dict, by_words: dict, by_score: dict) -> dict:
    """Work backwards so an intermediate copy can never witness a removal."""
    retained: dict[str, list[list[int]]] = {}
    stale: dict[tuple[str, int], list[int]] = {}
    sources = _ot_glued_sources(filings, by_words)

    def witnesses(f: tuple, key: dict, needed: int) -> list[int] | None:
        for later in retained.get(f[0], []):
            extra = sources.get(f[1]) if key is by_words and len(filings[f]) > 1 else None
            matched = _ot_witnesses(filings[f], later, key, needed, extra)
            if matched:
                return matched
        return None

    for label in sorted({label for _, label in filings}, reverse=True):
        current = {f: own for f, own in filings.items() if f[1] == label}
        stale.update({f: w for f, own in current.items() if (w := witnesses(f, by_words, len(own))) is not None})
        copied_labels = {period for _, period in stale}
        stale |= {
            f: w
            for f, own in current.items()
            if f not in stale and f[1] in copied_labels and len(own) == 1 and (w := witnesses(f, by_score, 1))
        }
        for f, own in current.items():
            if f not in stale:
                retained.setdefault(f[0], []).append(own)
    return stale


def _overtime_refilings(df: pl.DataFrame) -> list[tuple[list[int], list[int]]]:
    """Each stale overtime filing in ``df``: ``(rows it drops, later snaps that witness it)``, as row positions.

    The rule of :func:`_drop_overtime_refilings`, which drops the first list; the play invariants
    (``sportsdataverse.validation.pbp_invariants``) excuse those rows only while the second list is in the
    frame. A filing is the rows of one ESPN drive under one overtime label. Its snaps (not a first down at the
    25, where every overtime possession opens, nor a try, timeout or end-of-period row) pair off one to one
    with retained snaps of the same drive under a later label. Every snap needs matching state and words,
    including a retained source for any concatenated text. One ESPN drive can hold a team's real
    possessions of two overtimes (400869820), and they can repeat a state (2nd and 10 and 3rd and 10
    incompletions at the 25) but not its words, so state alone is no evidence. Once a game's label holds a
    copy, another drive's one-snap filing under that label is one too when that snap pairs off on the state and
    the scoreboard (401282717's one-snap copy is untyped, its words another passer's); a filing of two or more
    snaps needs the words.
    """
    if not {*_OT_REFILING_KEY, "period.number", "type.text", "text"} <= set(df.columns):
        return []
    period = pl.col("period.number").cast(pl.Int32, strict=False)
    down = pl.col("start.down").cast(pl.Int32, strict=False).fill_null(0)
    # ESPN files some openings 1st and 0 (400869264)
    opening = (down == 1) & (pl.col("start.yardsToEndzone") == 25)
    not_snap = (
        pl.col("type.text").str.contains(_ADMIN_ROW_RE).fill_null(False)
        | pl.col("type.text").is_in(_TRY_TYPES).fill_null(False)
        | pl.col("text").cast(pl.Utf8).fill_null("").str.contains(r"(?i)^end of|two.?point|conversion")
        | (down == 0)
    )
    words = pl.col("text").cast(pl.Utf8).str.to_lowercase().str.replace_all(r"\s+", " ").str.strip_chars()
    scores = [c for c in ("awayScore", "homeScore") if c in df.columns]
    snaps = (
        df.with_row_index("_ot_pos")
        .filter((period >= 5).fill_null(False) & ~not_snap & ~opening.fill_null(False))
        .drop_nulls("drive.id")
        .select(
            "_ot_pos",
            period.alias("_ot_period"),
            pl.concat_list(pl.col(_OT_REFILING_KEY).cast(pl.Utf8)).alias("_ot_state"),
            pl.when(words != "").then(words).alias("_ot_words"),
            (pl.concat_list(pl.col(scores).cast(pl.Utf8)) if len(scores) == 2 else pl.lit(None)).alias("_ot_score"),
        )
        .rows()
    )
    by_words = {pos: (*state, w) if w is not None else None for pos, _, state, w, _ in snaps}
    by_score = {pos: (*state, *s) if s is not None and None not in s else None for pos, _, state, _, s in snaps}
    filings: dict[tuple, list[int]] = {}
    for pos, label, state, _, _ in snaps:
        # An incomplete snap cannot pair, but still prevents deleting its whole filing.
        if None in state:
            by_words[pos] = by_score[pos] = None
        filings.setdefault((state[0], label), []).append(pos)

    stale = _stale_ot_witnesses(filings, by_words, by_score)
    if not stale:
        return []
    rows = df.select(
        pl.col("drive.id").cast(pl.Utf8),
        period,
        ((pl.col("scoringPlay") == True).fill_null(False) if "scoringPlay" in df.columns else pl.lit(False)),
    ).rows()
    return [
        ([i for i, (drive, label, scoring) in enumerate(rows) if (drive, label) == filing and not scoring], seen)
        for filing, seen in stale.items()
    ]


def _drop_overtime_refilings(df: pl.DataFrame) -> pl.DataFrame:
    """Drop an overtime drive's stale filing: its plays filed again under an earlier period's label.

    Every overtime row reads 0:00, so the clock rules of :func:`_drop_espn_play_copies` never see these.
    401282717 (Illinois @ Penn State, 2021) files both second-overtime drives under period 5 as well as 6:
    the copies, one of them untyped and one a text glued from four plays, became the first overtime rows,
    ahead of the first overtime, with a false start, a completion and a run that never happened. When
    :func:`_overtime_refilings` finds a drive's rows under an earlier label to be a copy of its rows under a
    later one, all of them go, timeouts and the "End of OT" row included; a scoring row is never dropped. Run
    before :func:`_drop_refiled_plays`, which drops the filing's exact copies and would leave nothing to match.
    """
    gone = sorted({i for dropped, _ in _overtime_refilings(df) for i in dropped})
    if not gone:
        return df
    return df.with_row_index("_ot_pos").filter(~pl.col("_ot_pos").is_in(gone)).drop("_ot_pos")


def _drop_stranded_copies(df: pl.DataFrame, same: list[str], marker: pl.Expr) -> pl.DataFrame:
    """Drop the copy outside its drive (see :func:`_drop_espn_play_copies`).

    A row goes when neither neighbor is in its drive and a row inside the drive matches it on
    ``same``. A clock that half its period's rows share tells no plays apart (401327913 reads 0:00
    on 95% of its rows, and its touchback kickoffs all sit in drive 1), so such a row is never
    called a copy.
    """
    drive = pl.col("drive.id")
    out_of_drive = (drive.shift(1) != drive).fill_null(True) & (drive.shift(-1) != drive).fill_null(True)
    period_len = pl.len().over("period.number")
    blank_clock = pl.len().over("period.number", "start.adj_TimeSecsRem") * 2 >= period_len
    df = df.with_row_index("_pos").with_columns(_out=out_of_drive, _blank=blank_clock)
    home = df.filter(pl.col("_out") == False).select(same).drop_nulls()
    stranded = df.filter(
        (pl.col("_out") == True) & (pl.col("_blank") == False) & ~marker & (pl.col("start.yardsToEndzone") != 0)
    )
    copy_of_home = stranded.drop_nulls(same).join(home.unique(), on=same, how="semi")["_pos"]
    return df.filter(~pl.col("_pos").is_in(copy_of_home.implode())).drop("_pos", "_out", "_blank")


_DD_SPOT_RE = re.compile(r"at (.+)$")


def _dd_key(text: str | None) -> tuple | None:
    """Down and spot of an ESPN down-and-distance text: "4th & 0 at KENT 14" -> ("4th", "KENT 14")."""
    if not isinstance(text, str) or not text:
        return None
    m = _DD_SPOT_RE.search(text)
    return (text.split(" ", 1)[0], m.group(1)) if m else None


def _reunite_drive_rows(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Move a row the id sort filed inside a LATER drive back to the end of its own drive.

    ESPN's ids and sequence numbers are not always chronological across drives, and its clock
    stamps repeat, so ``_reorder_late_inserts`` cannot see these: a field goal that ended one
    drive carries an id past the next drive's plays (400548134: Army's "4th & 0 at KENT 14"
    field goal after Kent State's next drive; 400787459; 400763571 -- sportsdataverse-py#637).
    ESPN's drive list still has it in the right drive, but the drive list alone is not an
    order either: a catch-all first "drive" collects kickoffs from across the game and some
    feeds misfile plays between drives, so sorting by it is worse than id order overall.

    A row moves only on evidence: it sits after a row of a later drive (ESPN's ``drive.id``
    rises in drive-list order -- 1,346 of 1,346 sampled games), its start down-and-distance text has the same
    down and spot as the end text of the last earlier row of its own drive, and not the end
    text of the row it follows. It moves -- with any try rows right after it -- to just after
    that row. Admin rows and overtime (which ``_sort_plays_ot_aware`` orders separately) never
    move. On a 5,562-game sample of 2004-2026 finals: 705 rows moved, +672 plays whose start
    matches the previous snap's end, and no game with fewer such matches.
    """
    need = {"drive.id", "start.downDistanceText", "end.downDistanceText", "type.text"}
    if not need <= set(plays_df.columns) or plays_df.height < 3:
        return plays_df
    drv = plays_df["drive.id"].cast(pl.Int64, strict=False).to_list()
    sdd = plays_df["start.downDistanceText"].cast(pl.Utf8).to_list()
    edd = plays_df["end.downDistanceText"].cast(pl.Utf8).to_list()
    typ = plays_df["type.text"].cast(pl.Utf8).fill_null("").to_list()
    ids = plays_df["id"].to_list() if "id" in plays_df.columns else [None] * plays_df.height
    per = (
        plays_df["period.number"].cast(pl.Int32, strict=False).fill_null(0).to_list()
        if "period.number" in plays_df.columns
        else [0] * plays_df.height
    )
    admin = re.compile(_ADMIN_ROW_RE)
    order = list(range(plays_df.height))
    i = 1
    while i < len(order):
        r, prev = order[i], order[i - 1]
        k = _dd_key(sdd[r])
        if (
            drv[r] is not None
            and drv[prev] is not None
            and drv[r] < drv[prev]
            and per[r] < 5
            and k is not None
            and not admin.search(typ[r])
        ):
            j = next(
                (x for x in range(i - 2, -1, -1) if drv[order[x]] == drv[r] and not admin.search(typ[order[x]])),
                None,
            )
            if j is not None and _dd_key(edd[order[j]]) == k and _dd_key(edd[prev]) != k:
                # carry its own try rows (not a later drive's -- 323080276 alternates two
                # drives, and a PAT of the drive in front would land before its touchdown)
                # and a same-id drives.current copy, so the later dedupe sees them adjacent
                end = i + 1
                while end < len(order) and (
                    (typ[order[end]] in _TRY_TYPES and drv[order[end]] != drv[prev])
                    or (ids[r] is not None and ids[order[end]] == ids[r])
                ):
                    end += 1
                block = order[i:end]
                del order[i:end]
                order[j + 1 : j + 1] = block
                i += len(block)
                continue
        i += 1
    return plays_df if order == list(range(plays_df.height)) else plays_df[order]


def _place_out_of_scheme_plays(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Put a play whose id is outside the feed's numbering where its period and clock say (C-M18).

    401425418 files a third-quarter kickoff (Q3 5:14; between the 5:20 and 5:14 plays in the
    feed) under the id ``4014254180`` among 18-digit ids, so the id sort made it the game's first
    row. A row moves only when its id's width differs from both neighbors' AND its period breaks
    the order there: a feed whose ids change width as they count (the 2025+ vendor feed) already
    runs in period order and is left alone, and a wrong period LABEL under a well-formed id
    (401628439) is not a sort problem; :func:`_warn_period_steps_back` names it.
    """
    if "_feed" not in plays_df.columns:
        raise ValueError("_place_out_of_scheme_plays needs the pre-sort row order in a `_feed` column")
    if plays_df.height < 3 or not {"id", "period.number", "start.adj_TimeSecsRem"}.issubset(plays_df.columns):
        return plays_df
    period = pl.col("period.number").cast(pl.Int64, strict=False)
    width = pl.col("id").cast(pl.String).str.len_chars()
    stray = plays_df.select(
        ((period.shift(1) > period) | (period.shift(-1) < period)).fill_null(False)
        & (width != width.shift(1)).fill_null(True)
        & (width != width.shift(-1)).fill_null(True)
        & period.is_not_null()
        & pl.col("start.adj_TimeSecsRem").is_not_null()
    ).to_series()
    if not stray.any():
        return plays_df
    rest = plays_df.filter(~stray)
    for row in plays_df.filter(stray).iter_slices(1):
        p, t, f = row["period.number"].item(), row["start.adj_TimeSecsRem"].item(), row["_feed"].item()
        rest_p, rest_t = rest["period.number"].cast(pl.Int64, strict=False), rest["start.adj_TimeSecsRem"]
        # just after the LAST play that comes before it (an earlier period, more time left, or the same
        # clock and earlier in the incoming row order), not after a count of them: the id-sorted rest is not always
        # in clock order (401420836 files this rush's 11:58 twin among its 14:43 plays), and on a clock
        # tie the feed decides (400548110's personal foul follows the 9:41 touchdown it is filed after)
        before = (rest_p < p) | ((rest_p == p) & ((rest_t > t) | ((rest_t == t) & (rest["_feed"] < f))))
        hits = before.fill_null(False).arg_true()
        at = int(hits[-1]) + 1 if hits.len() else 0
        rest = pl.concat([rest.slice(0, at), row, rest.slice(at)])
    return rest


def _merge_ot_sequence(by_id: pl.DataFrame) -> pl.DataFrame:
    """Overtime rows of the 2025+ vendor feed in ``sequenceNumber`` order, its foreign numbers placed by ``id``.

    The vendor's sequence is a running count, right for the snaps and for a timeout (which shares the
    number of the play before it), but some admin rows carry a number from elsewhere ("Timeout New
    Mexico" at 76 and "End of OT." at 77 among snaps at 151-167, 401760426). ``id`` misplaces late
    re-keyed rows instead: 401760426's 2nd-down sack ...802 (seq 165) and San Diego State's timeout
    ...794 (166) both sort after its 4th-down incompletion ...792 (167), so ...792 read a timeout left.
    A number inside the snaps' range is trusted; any other row keeps its ``id`` slot, after the largest
    trusted number before it. On a shared number the earlier period goes first, then the snap.

    A timeout with a wall clock goes after the last snap the wall clock puts before it, whatever its number:
    it can keep the number of an earlier snap (401757286: Western Kentucky's ...878 at 187, called after the
    188 snap), share the number of the snap it was called before (401858496: Indiana's ...688 at 151, a minute
    before the 151 snap), or carry a foreign one (401752749: Texas's ...943 at 214, before the first snap at
    215; 401862694: ...833 and ...834 at 112, between the two two-point tries).
    """
    seq = pl.col("sequenceNumber").cast(pl.Int64, strict=False)
    admin = pl.col("type.text").str.contains(_ADMIN_ROW_RE).fill_null(False)
    lo, hi = by_id.filter(~admin).select(seq.min().alias("lo"), seq.max().alias("hi")).row(0)
    if lo is None:
        return by_id
    trusted = seq.is_between(lo, hi).fill_null(False)
    anchor = pl.when(trusted).then(seq).cum_max().forward_fill().fill_null(lo - 1)
    key = pl.when(trusted).then(seq * 2).otherwise(anchor * 2 + 1)
    if "wallclock" in by_id.columns:
        w = pl.col("wallclock").cast(pl.Utf8)
        clocked = (pl.col("type.text") == "Timeout") & w.is_not_null()
        snaps = by_id.filter(trusted & ~admin & w.is_not_null()).select(_sw=w, _sa=seq)
        unstamped = by_id.filter(trusted & ~admin & w.is_null()).select(seq.alias("_s"))["_s"]
        if snaps.height:
            by_id = by_id.with_row_index("_i")
            late = (
                by_id.filter(clocked)
                .select("_i", _tw=w, _ts=seq)
                .join(snaps, how="cross")
                # a snap stamped in the same second counts only if its number is not past the timeout's own
                .filter(
                    (pl.col("_sw") < pl.col("_tw"))
                    | ((pl.col("_sw") == pl.col("_tw")) & (pl.col("_sa") <= pl.col("_ts")))
                )
                .group_by("_i")
                .agg(pl.col("_sa").max())
            )
            by_id = by_id.join(late, on="_i", how="left", maintain_order="left").drop("_i")
            # a timeout stamped before every snap goes first; a trusted number moves it at most one slot earlier,
            # none past a snap of that number with no wall clock (a late or missing stamp holds it back)
            floor = pl.when(trusted).then(pl.when(seq.is_in(unstamped)).then(seq * 2 + 1).otherwise(seq * 2 - 1))
            key = (
                pl.when(clocked).then(pl.max_horizontal(pl.col("_sa").fill_null(lo - 1) * 2 + 1, floor)).otherwise(key)
            )
    # an "End of OT." row shares the number of the next period's first snap (401866418: ...795 and ...801 at 163)
    period = pl.col("period.number").cast(pl.Int32, strict=False)
    return by_id.sort(key, period, admin, pl.col("id"), maintain_order=True).drop("_sa", strict=False)


def _restore_crossed_scoring_drives(df: pl.DataFrame) -> pl.DataFrame:
    """Repair crossed scoring drives only when clock, drive and board agree.

    Army's late-entered field goal in 401862844 follows Navy's tying kick
    in ID order. Keep each drive's internal order, including its penalties.
    """
    if not {"scoringPlay", "homeScore", "awayScore", "drive.id", "start.adj_TimeSecsRem"} <= set(df.columns):
        return df
    drive = df["drive.id"].cast(pl.Int64, strict=False).to_list()
    period = df["period.number"].to_list()
    time = df["start.adj_TimeSecsRem"].to_list()
    scores = [i for i, scored in enumerate(df["scoringPlay"]) if scored]
    order = list(range(df.height))
    for a, b in pairwise(scores):
        if not (period[a] == period[b] and period[a] in (1, 2, 3, 4)):
            continue
        if None in (drive[a], drive[b], time[a], time[b]) or drive[a] <= drive[b] or time[a] >= time[b]:
            continue
        boards = [df.select("homeScore", "awayScore").row(i) for i in (b, a)]
        if None in boards[0] or None in boards[1]:
            continue
        gain = tuple(y - x for x, y in zip(*boards, strict=True))
        if min(gain) != 0 or max(gain) not in (3, 6, 7, 8):
            continue
        candidate = _ordered_scoring_span(order, drive, period, time, a, b)
        if candidate is not None:
            order = candidate
    return df if order == list(range(df.height)) else df[order]


def _ordered_scoring_span(order: list[int], drive: list, period: list, time: list, a: int, b: int) -> list[int] | None:
    """Move only complete drives with non-overlapping live clocks."""
    span = [i for i in order if period[i] == period[a] and drive[i] is not None and drive[b] <= drive[i] <= drive[a]]
    left, right = order.index(span[0]), order.index(span[-1]) + 1
    window = order[left:right]
    if any(period[i] != period[a] or drive[i] is None or time[i] is None for i in window):
        return None
    candidate = sorted(window, key=drive.__getitem__)
    if any(drive[i] != drive[j] and time[i] < time[j] for i, j in pairwise(candidate)):
        return None
    return order[:left] + candidate + order[right:]


def _restore_late_quarter_rows(df: pl.DataFrame) -> pl.DataFrame:
    """Reinsert late regulation IDs only where the clock and drive agree.

    Never infer a quarter from the ID. Keep zero clocks, same-drive ties, conflicting
    drive boundaries and overtime in feed order for the existing order warning.
    """
    required = {"season", "drive.id", "drive.start.period.number", "drive.end.period.number", "start.adj_TimeSecsRem"}
    if not required.issubset(df.columns) or df.is_empty():
        return df
    period = df["period.number"].cast(pl.Int32, strict=False)
    if not (period.diff() < 0).any() or (df["season"][0] or 0) < 2025:
        return df
    drive = df["drive.id"].cast(pl.Int64, strict=False).to_list()
    clock = df["start.adj_TimeSecsRem"].to_list()
    start = df["drive.start.period.number"].to_list()
    end = df["drive.end.period.number"].to_list()
    # Look ahead as well as back. Moving only the first row of a tied
    # touchdown/try pair strands its partner among the later quarter's rows.
    tied = df.select("drive.id", "period.number", "start.adj_TimeSecsRem").is_duplicated().to_list()
    order: list[int] = []
    latest = 0
    for i, q in enumerate(period):
        if (
            q is not None
            and 1 <= q < latest <= 4
            and not tied[i]
            and start[i] == q == end[i]
            and drive[i] is not None
            and clock[i] is not None
            and clock[i] > (4 - q) * 900
        ):
            # Find the insertion gap inside the original quarter. A later drive
            # alone cannot disambiguate a bad period label or a blank clock.
            quarter = [j for j in order if period[j] == q]
            if quarter and all(clock[j] is not None and drive[j] is not None for j in quarter):
                before = [j for j in quarter if clock[j] > clock[i] or (clock[j] == clock[i] and drive[j] < drive[i])]
                after = quarter[len(before) :]
                if (
                    all(clock[j] >= clock[i] and drive[j] <= drive[i] for j in before)
                    and all(clock[j] <= clock[i] and drive[j] >= drive[i] for j in after)
                    and (before or drive[quarter[0]] == drive[i])
                    and (after or drive[quarter[-1]] == drive[i])
                ):
                    index = order.index(after[0]) if after else order.index(before[-1]) + 1
                    order.insert(index, i)
                    continue
        latest = max(latest, q or 0)
        order.append(i)
    return df[order]


def _restore_detached_ot_scores(df: pl.DataFrame, summary: list | None) -> pl.DataFrame:
    """Rejoin detached overtime scores only with a complete, legal scoring ledger.

    Kansas at West Virginia (401404065) has two singleton scoring drives, one
    under drive zero, and all the kicks collected under the first drive. The
    untimed regulation snaps sort before their opening kick. The OT scores
    sort inside the first possession, ahead of both teams' remaining snaps.
    """
    required = {
        "drive.id",
        "scoringPlay",
        "start.team.id",
        "start.down",
        "start.yardsToEndzone",
        "homeTeamId",
        "awayTeamId",
        "homeFinalScore",
        "awayFinalScore",
    }
    if not summary or not required <= set(df.columns):
        return df
    period = df["period.number"].to_list()
    ot = [i for i, q in enumerate(period) if q is not None and q >= 5]
    scoring = df["scoringPlay"].to_list()
    scores = [i for i in ot if scoring[i]]
    if len(scores) != 2 or scores[-1] == ot[-1] or any(q is None or q > 5 for q in period):
        return df
    drive = df["drive.id"].cast(pl.Int64, strict=False).to_list()
    team = df["start.team.id"].to_list()
    snaps = [i for i in ot if not scoring[i]]
    if None in drive or len({drive[i] for i in snaps}) != 2 or any(drive.count(drive[i]) != 1 for i in scores):
        return df
    # Require two uninterrupted possessions from the 25, one for each
    # offense, and exactly one detached score snapped by each offense.
    offenses = [team[i] for i in scores]
    if None in offenses or offenses[0] == offenses[1]:
        return df
    rounds = [[i for i in snaps if team[i] == side] for side in offenses]
    if rounds[0] + rounds[1] != snaps:
        return df
    if not all(_full_ot_possession(df, drive, group) for group in rounds):
        return df

    regulation = _anchor_regulation_kicks(df, ot[0], period, drive, team, scoring)
    if regulation is None:
        return df
    order = [*regulation, *rounds[0], scores[0], *rounds[1], scores[1]]
    if [period[i] for i in order] != sorted(period):
        return df
    if not _verified_ot_ledger(df, summary, order, scoring, offenses):
        return df
    # Reordering alone leaves four six-point rises on ordinary plays in
    # 401404065. The verified ledger matches every scoring ID in this order.
    return _apply_ot_ledger(df[order], summary)


def _apply_ot_ledger(ordered: pl.DataFrame, summary: list) -> pl.DataFrame:
    """Carry each validated score from its event until the next one."""
    events = iter(summary)
    board = {"homeScore": 0, "awayScore": 0}
    boards = []
    for scored in ordered["scoringPlay"]:
        if scored:
            board = next(events)
        boards.append(board)
    return ordered.with_columns(
        pl.Series(key, [row[key] for row in boards], dtype=ordered.schema[key]) for key in ("homeScore", "awayScore")
    )


def _full_ot_possession(df: pl.DataFrame, drive: list, group: list[int]) -> bool:
    if not group or len({drive[i] for i in group}) != 1:
        return False
    first = group[0]
    return bool(df["start.down"][first] == 1 and df["start.yardsToEndzone"][first] == 25)


def _anchor_regulation_kicks(
    df: pl.DataFrame, stop: int, period: list, drive: list, team: list, scoring: list
) -> list[int] | None:
    # Keep within-drive order. In this clock-encoded feed a kickoff
    # follows a unique score within ten seconds or opens a half.
    clock = df["start.adj_TimeSecsRem"].to_list()
    kicks = [i for i in range(stop) if df["type.text"][i] in kickoff_vec]
    regulation = sorted((i for i in range(stop) if i not in kicks), key=lambda i: (period[i], drive[i], df["id"][i]))
    for i in kicks:
        if clock[i] is None or scoring[i]:
            return None
        if period[i] in (1, 3) and clock[i] == (5 - period[i]) * 900:
            slot = next((k for k, j in enumerate(regulation) if period[j] == period[i]), None)
        else:
            anchors = [
                k + 1
                for k, j in enumerate(regulation)
                if scoring[j]
                and period[j] == period[i]
                and team[j] == team[i]
                and clock[j] is not None
                and 0 <= clock[j] - clock[i] <= 10
            ]
            slot = anchors[0] if len(anchors) == 1 else None
        if slot is None:
            return None
        regulation.insert(slot, i)
    return regulation


def _verified_ot_ledger(
    df: pl.DataFrame, summary: list, order: list[int], scoring: list, offenses: list, *, ot_scores: int = 2
) -> bool:
    ids = df["id"].to_list()
    events = [i for i in order if scoring[i]]
    if len(set(ids)) != len(ids) or [str(ids[i]) for i in events] != [str(s.get("id")) for s in summary]:
        return False
    teams = [str(df[key][0]) for key in ("homeTeamId", "awayTeamId")]
    if set(map(str, offenses)) != set(teams):
        return False
    board = (0, 0)
    for index, event in enumerate(summary):
        if index == len(summary) - ot_scores and board[0] != board[1]:
            return False
        scorer = str((event.get("team") or {}).get("id"))
        kind = (event.get("scoringType") or {}).get("abbreviation")
        if scorer not in teams or kind not in ("TD", "FG"):
            return False
        if _scores._summary_gain(event, board, teams.index(scorer), 3, kind == "TD") is None:
            return False
        board = (event["homeScore"], event["awayScore"])
    return board == (df["homeFinalScore"][0], df["awayFinalScore"][0])


_SNAP_CLOCK_RE = re.compile(r"^\((\d{1,2}:\d{2})\)")


def _clock_seconds(clock: str | None) -> int | None:
    minutes, colon, seconds = (clock or "").partition(":")
    return int(minutes) * 60 + int(seconds) if colon and minutes.isdigit() and seconds.isdigit() else None


def _timeout_count_order(plays: pl.DataFrame) -> list[int]:
    """Row positions with each timeout before the snap it was called ahead of (the 2025+ vendor feed).

    That feed gives a timeout a higher ``id`` than the snap that follows it, so in ``id`` order it comes one play late:
    3,233 of 3,570 timeouts in 332 games of 2026, 618 of 1,242 in 2025. The snap still read the timeout as unused.
    ``sequenceNumber`` has the order right (401856673735, Georgia at 5:15, is number 163, the snap at 5:15 is 164).
    A foreign number can't carry a timeout past a snap that its own text starts at an earlier clock. Where the two share
    a number, the snap's stated clock and its ``wallclock`` must both be later (401754585750). This order only
    counts timeouts: EPA reads a play's neighbours, so the rows themselves stay where they are. Overtime has its own
    order (:func:`_merge_ot_sequence`).
    """
    as_is = list(range(plays.height))
    need = {"season", "sequenceNumber", "period.number", "clock.displayValue", "type.text", "text"}
    if not need <= set(plays.columns) or not plays.height:
        return as_is
    if (plays["season"].cast(pl.Int32, strict=False).max() or 0) < VENDOR_FEED_FROM:
        return as_is
    seq = plays["sequenceNumber"].cast(pl.Int64, strict=False).to_list()
    if max((n for n in seq if n is not None), default=0) >= 100_000_000:
        return as_is
    period = plays["period.number"].cast(pl.Int64, strict=False).to_list()
    kinds, texts = plays["type.text"].to_list(), plays["text"].to_list()
    clocks = [_clock_seconds(c) for c in plays["clock.displayValue"].to_list()]
    walls = plays["wallclock"].cast(pl.Utf8).to_list() if "wallclock" in plays.columns else [None] * plays.height
    order: list[int] = []
    for i, kind in enumerate(kinds):
        at, number, called, quarter = len(order), seq[i], clocks[i], period[i]
        if kind == "Timeout" and number is not None and called is not None and quarter is not None and quarter <= 4:
            while at:
                j = order[at - 1]
                later, stated = seq[j], _SNAP_CLOCK_RE.match(texts[j] or "")
                snapped = _clock_seconds(stated[1]) if stated else clocks[j]
                if period[j] != quarter or later is None or later < number or snapped is None or snapped > called:
                    break
                if later == number and not (stated and snapped < called and (walls[i] or "~") < (walls[j] or "")):
                    break
                at -= 1
        order.insert(at, i)
    return order


def _order_game_plays(plays: pl.DataFrame, summary: list | None = None) -> pl.DataFrame:
    """Repair the feed before assigning a stable number to each surviving play."""
    # An untyped marker can anchor a play in the wrong place (401752914's extra point).
    untyped_admin = pl.col("type.text").is_null() & pl.col("text").fill_null("").str.contains(_UNTYPED_ADMIN_RE)
    ordered = _sort_plays_ot_aware(plays.filter(~untyped_admin), summary)
    deduped = _drop_overtime_refilings(_drop_espn_play_copies(ordered))
    unique = _drop_refiled_plays(deduped)
    return _repair_stat_yardage(_number_unique_plays(_restore_failed_shootout_attempts(unique)))


def _sort_plays_ot_aware(plays_df: pl.DataFrame, summary: list | None = None) -> pl.DataFrame:
    """Chronological play sort with an overtime correction.

    Regulation plays sort by ``(id, start.adj_TimeSecsRem)``. ESPN slots overtime
    plays into one ``period.number`` (all of OT is period 5 from 2023) and the
    clock-derived ``adj_TimeSecsRem`` collapses in OT, so OT plays (``period.number
    >= 5``) are ordered separately -- by ``sequenceNumber`` or ``id``, whichever
    keeps the score from stepping backwards (see below) -- and appended after
    regulation. Ported from 0.36-live ``__helper_cfb_sort_plays__`` (commit
    ``a3dff20``); no-op for games without OT.
    """
    # maintain_order: a play repeated under drives.current sits after its
    # drives.previous copy, so the same-id dedupe keeps the fresher one
    # the incoming row order breaks a clock tie (R837-1): ESPN's feed on the first call
    # (__helper_cfb_pbp_features), the first pass's output on the second (__add_downs_data)
    plays_df = plays_df.with_row_index("_feed")
    plays_df = _place_out_of_scheme_plays(plays_df.sort(["id", "start.adj_TimeSecsRem"], maintain_order=True))
    plays_df = plays_df.drop("_feed")
    if "period.number" not in plays_df.columns or "sequenceNumber" not in plays_df.columns:
        return _reunite_drive_rows(plays_df)
    plays_df = _place_tries_filed_after_the_kickoff(_reunite_drive_rows(_reorder_late_inserts(plays_df)))
    plays_df = _restore_crossed_scoring_drives(plays_df)
    plays_df = _restore_late_quarter_rows(plays_df)
    period = pl.col("period.number").cast(pl.Int32, strict=False)
    ot = plays_df.filter(period >= 5)
    if ot.height == 0:
        return plays_df
    non_ot = plays_df.filter((period < 5).or_(period.is_null()))
    # Neither key is chronological in every era. ``sequenceNumber`` restarts per drive through
    # 2013 and is a garbled running count in the 2025+ vendor feed (an "End of Game" row at 82
    # among plays at 161-186), while ``id`` is a re-keyed insert in the 2014-2024 scheme (a
    # touchdown at ...021 that belongs before the "End of OT" row at ...020). Take the order
    # under which the score steps backwards least; on a tie, ``sequenceNumber`` when it is
    # ESPN's period-encoded 105xxxxxx scheme, else ``id``. Over 99 overtime games 2004-2026
    # this leaves 31 backward steps against 60 for sequenceNumber alone and 41 for id alone.
    seq = pl.col("sequenceNumber").cast(pl.Int64, strict=False)
    by_seq = ot.sort(seq, pl.col("id"))
    by_id = ot.sort(pl.col("id"))
    if "homeScore" in ot.columns and "awayScore" in ot.columns:

        def backsteps(frame: pl.DataFrame) -> int:
            h = frame["homeScore"].cast(pl.Int64, strict=False).diff()
            a = frame["awayScore"].cast(pl.Int64, strict=False).diff()
            return int(((h < 0) | (a < 0)).sum())

        seq_scheme = (ot.select(seq.min()).item() or 0) >= 100_000_000
        s_seq, s_id = backsteps(by_seq), backsteps(by_id)
        ot = by_seq if s_seq < s_id or (s_seq == s_id and seq_scheme) else by_id
        # the 2025+ vendor feed, whichever order won: id order with its sequence numbers merged in
        # (:func:`_merge_ot_sequence`); 401866418's sequence order left a timeout before the snap it followed
        season = ot["season"].cast(pl.Int32, strict=False).max() if "season" in ot.columns else None
        if (season or 0) >= 2025 and (ot is by_id or not seq_scheme):
            # scored on the snaps: an admin row's score is stamped when it is entered (401752764's timeout
            # ...879 already reads the touchdown it was called before; "End of OT." rows read 34-17)
            snaps = ~pl.col("type.text").str.contains(_ADMIN_ROW_RE).fill_null(False)
            merged = _merge_ot_sequence(by_id)
            ot = merged if backsteps(merged.filter(snaps)) <= backsteps(ot.filter(snaps)) else ot
    else:
        ot = by_seq
    return _restore_detached_ot_scores(pl.concat([non_ot, ot]), summary)


# The ESPN team-box helpers are shared with the NFL processor; the private
# names stay importable here for existing callers.
from sportsdataverse.football.attribution import (  # noqa: E402
    _RUNNING_MARGIN_MOVE,
    _SCORED_OR_TWO_POINT_RUSH,
    _abbr_compat,
    _parse_recovery_abbrev,  # noqa: F401  (re-exported for tests)
    _parse_recovery_abbrevs,
    _strip_overturned_text,  # noqa: F401  (re-exported for tests)
    add_attribution_cols as _add_attribution_cols,
    add_penalty_enforcement_cols as _add_penalty_enforcement_cols,
    refine_play_types_post_attribution as _refine_play_types_post_attribution,
)
from sportsdataverse.football.espn_drives import flatten_drives as _flatten_drives  # noqa: E402
from sportsdataverse.cfb._play_prep import (  # noqa: E402
    _CLOCK_PREFIX,
    _drop_feed_snapshot_copies as _drop_feed_snapshot_copies,
    _repair_period_zero as _repair_period_zero,
    HOME_TEAM_SPREAD as _HOME_TEAM_SPREAD,
    add_game_context as _add_game_context,
    add_game_clock as _add_game_clock,
    number_unique_plays as _number_unique_plays,
    clean_feed as _clean_feed,
    missing_play_columns as _missing_play_columns,
)
from sportsdataverse.football._qbr import add_qbr_features as _add_qbr_features  # noqa: E402
from sportsdataverse.football.box import build_situation_box as _build_situation_box  # noqa: E402
from sportsdataverse.football.box import air_yards_box as _air_yards_box  # noqa: E402
from sportsdataverse.football.box import _home_first, _ordered_rows, _receiver_box  # noqa: E402
from sportsdataverse.cfb import _box as _cfb_box
from sportsdataverse.cfb import _epa
from sportsdataverse.cfb._epa import (
    _CLOCK_STOPPAGES,
    _TRY_ATTEMPT_TEXT,
    _TRY_TYPES,
    _penalty_before_try,
    _penalty_typed_try as _penalty_typed_try,
)
from sportsdataverse.football.box import _one_name_per_player  # noqa: E402
from sportsdataverse.football.box import build_defensive_players_box as _build_defensive_players_box  # noqa: E402
from sportsdataverse.football.box import build_specialists_box as _build_specialists_box  # noqa: E402
from sportsdataverse.football.box import fill_missing as _fill_missing  # noqa: E402
from sportsdataverse.football.box import group_totals as _group_totals  # noqa: E402
from sportsdataverse.football.attribution import _Side, _TextRow
from sportsdataverse.football.espn_box import summary_header as _summary_header
from sportsdataverse.football.espn_box import parse_espn_player_box as _parse_espn_player_box  # noqa: E402
from sportsdataverse.football.espn_box import parse_espn_team_box as _parse_espn_team_box  # noqa: E402
from sportsdataverse.football import espn_text as _espn_text  # noqa: E402
from sportsdataverse.football._late_points import _settle_late_try_points
from sportsdataverse.football.play_flags import add_play_flags as _add_play_flags
from sportsdataverse.football.possession_flags import add_possession_flags as _add_possession_flags
from sportsdataverse.cfb.cfb_actor_details import ACTOR_ROLES as _ACTOR_ROLES
from sportsdataverse.cfb.cfb_actor_details import add_actor_jersey_position as _add_actor_jersey_position
from sportsdataverse.cfb.cfb_actor_details import game_athletes as _game_athletes
from sportsdataverse.football.play_participants import coalesce_participants as _coalesce_participants  # noqa: E402
from sportsdataverse.cfb.cfb_ncaa_tackles import _supplement_tackles
from sportsdataverse.cfb.cfb_player_ids import _drop_contradicted_ids, _fill_sole_passer, _name_parts
from sportsdataverse.cfb.cfb_player_slots import (
    _RECOVERED_BY_JERSEY_RE,
    _add_cfb_fumbler,
    _add_cfb_player_slots,
    _trusted_fumble_parts,
)

#: The recoverer named after "recovered by [TEAM] [#NN]" with no jersey to anchor on: two to three capitalized
#: tokens. Tried AFTER ``cfb_player_slots._RECOVERED_BY_JERSEY_RE``.
_RECOVERED_BY_NAME_RE = (
    r"(?i)recovered by\s+(?:(?-i:[A-Z]{2,6})\s+)?(?:#\d+\s+)?((?-i:[A-Z][\w'.\-]*(?:\s[A-Z][\w'.\-]*){1,2}))"
)
from sportsdataverse.football.try_scorer import touchdown_by_start_team as _td_by_start_team  # noqa: E402
from sportsdataverse.football.usage_box import SECTIONS as _USAGE_SECTIONS  # noqa: E402
from sportsdataverse.football.usage_box import create_usage_box as _create_usage_box  # noqa: E402
from sportsdataverse.football.series import add_series_data as _add_series_data  # noqa: E402
from sportsdataverse.football.stat_yardage import repair_drive_payload as _repair_drive_payload  # noqa: E402
from sportsdataverse.football.stat_yardage import repair_stat_yardage as _repair_stat_yardage  # noqa: E402
from sportsdataverse.football import _play_categories as _categories
from sportsdataverse.football.fixed_drives import add_fixed_drives_series as _add_fixed_drives_series


#: A kick row whose field position is NOT one clean kick plus at most one return by
#: the receiving team: flags, turnovers, blocks, muffs, laterals, safeties, scores,
#: onside kicks, and "for a 1ST down" (a flag or a fake the text does not name).
#: Matched against both ``text`` and ``type.text``.
_ST_DERIVE_EXCLUDE_RE = (
    r"(?i)penalty|fumble|muff|lateral|block|safety|touchdown|for a TD|no play|nullified"
    r"|on-?side|on side|1st down"
)
#: Any word describing how a punt ended. A punt whose text has none of them
#: ("Alex Weir punt for 44 yds") says nothing about a return either way.
_PUNT_OUTCOME_RE = r"(?i)return|fair catch|fair caught|downed|out-of-bounds|out of bounds|touchback|recover"
#: A punt text that names how a no-return punt ended short of the end zone.
_PUNT_FIELD_OUTCOME_RE = r"(?i)fair catch|fair caught|downed|out-of-bounds|out of bounds|returned|returns for"


def _restore_change_of_possession_spots(df: pl.DataFrame) -> pl.DataFrame:
    """Orient confirmed turnovers and returns toward the new offense's end zone.

    ESPN can keep the old team's distance after the change (UNC takes over at
    its own two in 401858266242). Require the exact same physical yard line,
    new offense and first down, including after any enforcement. Copy distance
    too, since the mirror may have implied goal-to-go. Kickoffs are already
    represented from the receiver's perspective by this stage.
    """
    c = pl.col
    nxt = _next_real_play
    kind = c("type.text")
    eligible = (
        kind.is_in(["Punt", "Punt Return", "Pass Interception Return", "Interception Return"])
        | ((c("start.down") == 4) & c("text").str.contains(r"(?i)turnover on downs"))
    ) & (c("start.pos_team.id") != c("end.pos_team.id"))
    mirror = (
        (eligible | kind.is_in(kickoff_vec))
        & c("scoringPlay").eq(False)
        & (c("period.number") <= 4)
        & (nxt("period.number") == c("period.number"))
        & (nxt("start.pos_team.id") == c("end.pos_team.id"))
        & ((c("end.down") == 1) | (kind.is_in(["Punt", "Punt Return"]) & (c("end.down") == 4) & (c("start.down") == 4)))
        & (nxt("start.down") == 1)
        & nxt("start.distance").is_between(1, 10)
        & ~nxt("type.text").str.contains(_NOT_A_SNAP_RE)
        & (c("end.yardLine") == nxt("start.yardLine"))
        & nxt("start.yardsToEndzone").is_between(1, 99)
        & (c("end.yardsToEndzone") != 50)
        & (c("end.yardsToEndzone") + nxt("start.yardsToEndzone") == 100)
    )
    return (
        df.with_columns(_mirror_possession=mirror)
        .with_columns(
            pl.when(c("_mirror_possession")).then(nxt("start." + key)).otherwise(c("end." + key)).alias("end." + key)
            for key in ("yardsToEndzone", "distance", "down")
        )
        .drop("_mirror_possession")
    )


def _restore_confirmed_first_downs(df: pl.DataFrame) -> pl.DataFrame:
    """Check the enforced spot in final play order, before encoding the end down.

    The raw down can describe the play before enforcement (401871045721).
    Require an independent first down at the same physical spot and agreement
    with the field orientation. Never infer a spot from a goal-line placeholder.
    """
    c = pl.col
    nxt = _next_real_play
    yard = c("end.yardLine")
    team = c("end.pos_team.id")
    oriented = pl.when(team == c("homeTeamId")).then(100 - yard).when(team == c("awayTeamId")).then(yard)
    # Enforcement can replay first down beyond ten yards. Confirm the
    # original line to gain as well as the new spot (401860893657).
    replayed = (
        (c("start.down") == 1)
        & c("text").str.contains(r"(?i)\bpenalty\b")
        & (nxt("start.distance") > 10)
        & (nxt("start.distance") <= oriented)
        & (c("start.yardsToEndzone") - c("start.distance") == oriented - nxt("start.distance"))
    )
    mirror = (
        ~c("scoringPlay")
        & (c("period.number") <= 4)
        & (nxt("period.number") == c("period.number"))
        & ~c("type.text").str.contains(_ADMIN_ROW_RE)
        & ~nxt("type.text").str.contains(_NOT_A_SNAP_RE)
        & ~nxt("type.text").str.contains(_ADMIN_ROW_RE)
        & (team == nxt("start.pos_team.id"))
        & (nxt("start.down") == 1)
        & (nxt("start.distance").is_between(1, 10) | replayed)
        & yard.is_between(1, 99)
        & (yard == nxt("start.yardLine"))
        & (oriented == nxt("start.yardsToEndzone"))
        & (oriented != 50)
        & (c("end.yardsToEndzone") + oriented == 100)
    )
    return (
        df.with_columns(_confirmed_mirror=mirror)
        .with_columns(
            pl.when(c("_confirmed_mirror")).then(nxt("start." + key)).otherwise(c("end." + key)).alias("end." + key)
            for key in ("yardsToEndzone", "distance", "down")
        )
        .drop("_confirmed_mirror")
    )


def _restore_takeover_states(df: pl.DataFrame) -> pl.DataFrame:
    """End a change of possession, or a kickoff, where the new offense snaps.

    A team that takes the ball over has 1st down. The 2025 vendor feed keeps the old
    offense's next down on lost fumbles, returns and punts ("recovered by UTEP ... at
    TSU13" from 3rd & 12 ends at 4th & 10, 401864505437): 1,342 released rows from 2004
    to 2026, 1,020 of them in 2025 and 2026. Their EP was a fourth down's. A few also keep
    the spot from before a foul (401856873196 ends at the 97; the 10 yards are marked from
    the return's start, and ASU snaps at the 77).

    The same feed can file a kickoff's end in the kicking team's half: a kick out of
    bounds at the 35 (401752922610), a kick fielded and fumbled (401752746485), or a
    return whose foul has its own row next (401864505203, UTEP at its own 14 read as 14
    yards from scoring). A kickoff ending inside the kicking team's 45 is moved only when
    the receiver's next row is more than 25 yards away.

    Both need the next row to be that team's own 1st down in the same half.
    """
    c = pl.col
    nxt = _next_real_play
    new_offense = (
        ~c("scoringPlay")
        & (c("period.number") <= 4)
        & ~c("type.text").str.contains(_ADMIN_ROW_RE)
        & ~nxt("type.text").str.contains(_NOT_A_SNAP_RE)
        & ~nxt("type.text").str.contains(_ADMIN_ROW_RE)
        & _in_same_half(nxt)
        & (nxt("start.pos_team.id") == c("end.pos_team.id"))
        & (nxt("start.down") == 1)
        & (nxt("start.distance") >= 1)
        & nxt("start.yardsToEndzone").is_between(1, 99)
    )
    kickoff = c("type.text").is_in(kickoff_vec)
    # Only plays that hand the ball over: a run or a pass whose end names the other team, on an early down and with
    # no fumble or interception, is a feed out of order (401415259), and its next snap says nothing about it. The text
    # is read too, because a lost fumble gets its type later ("Fumble Recovery (Opponent)").
    hands_over = (
        c("type.text").is_in(end_change_vec)
        | c("text").str.contains(r"(?i)intercept|fumbl")
        | ((c("start.down") == 4) & (c("type.text") != "Penalty"))
    )
    took_over = ~kickoff & hands_over & (c("start.pos_team.id") != c("end.pos_team.id")) & (c("end.down") != 1)
    kick_misfiled = (
        kickoff & (c("end.yardsToEndzone") < 45) & ((c("end.yardsToEndzone") - nxt("start.yardsToEndzone")).abs() > 25)
    )
    restore = (new_offense & (took_over | kick_misfiled)).fill_null(False)
    return (
        df.with_columns(_takeover=restore)
        .with_columns(
            pl.when(c("_takeover")).then(nxt("start." + key)).otherwise(c("end." + key)).alias("end." + key)
            for key in ("yardsToEndzone", "distance", "down")
        )
        .drop("_takeover")
    )


def _next_real_play(col: str) -> pl.Expr:
    """``col`` on the next row that is not an administrative row (up to two skipped)."""
    return (
        pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
        .then(
            pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
            .then(pl.col(col).shift(-3))
            .otherwise(pl.col(col).shift(-2))
        )
        .otherwise(pl.col(col).shift(-1))
    )


def _prev_real_play(col: str) -> pl.Expr:
    """``col`` on the previous row that is not an administrative row (up to two skipped)."""
    return (
        pl.when(pl.col("type.text").shift(1).str.contains(_ADMIN_ROW_RE))
        .then(
            pl.when(pl.col("type.text").shift(2).str.contains(_ADMIN_ROW_RE))
            .then(pl.col(col).shift(3))
            .otherwise(pl.col(col).shift(2))
        )
        .otherwise(pl.col(col).shift(1))
    )


#: A fumble the recoverer returned at least a yard ("recovered by AU #11 D.Smith at State35 #11 D.Smith
#: return 34 yards to the State01").
_FUMBLE_RETURN_RE = r"(?i)\bfumbl.*recovered by.*\breturn(?:s|ed)?\s+(?:for\s+)?[1-9]\d*\s+(?:yds|yards?)\b"
#: The yard-line number of every "to the <TEAM> NN" spot in a play's text.
#: A multi-word or hyphenated school ("to the Ole Miss 30", "to the UL-M 30") is one spot too.
_TO_SPOT_RE = r"(?i)\bto the\s+(?:[A-Za-z&.\-]+\s)*[A-Za-z&.\-]*\d{1,2}\b"


def _mirrored_fumble_recovery() -> pl.Expr:
    """ESPN switched the team on a lost fumble but left the spot relative to the old offense.

    In 40185850339 Illinois recovered on its own one. The absolute yard line stayed 99,
    but ESPN kept Maryland's 2nd & goal at the 1. Use the recoverer's
    next first down only if its absolute yard line (oriented as start.yard) independently
    confirms the exact mirror. The end yardLine itself can be stale (401856801488).
    Trust the change of team over the Own/Opponent label (401864519293).
    """
    nxt = _next_real_play("start.yardsToEndzone")
    return (
        pl.col("type.text").is_in(["Fumble Recovery (Opponent)", "Fumble Recovery (Own)"])
        # An OT takeaway ends the series. The next offense starts at its own
        # prescribed spot even within the same period (401404082105230233).
        & (pl.col("period.number") <= 4)
        & pl.col("scoringPlay").eq(False)
        & ~pl.col("text").str.contains(r"(?i)kickoff|punt|free kick|onside|touchback|no play")
        & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
        & (_next_real_play("start.pos_team.id") == pl.col("end.pos_team.id"))
        & (_next_real_play("start.down") == 1)
        & ~_next_real_play("type.text").str.contains(_NOT_A_SNAP_RE)
        & _in_same_half(_next_real_play)
        & (_next_real_play("start.yard") == nxt)
        & nxt.is_between(1, 99)
        & (nxt != 50)
        & (pl.col("end.yardsToEndzone") == 100 - nxt)
    ).fill_null(False)


def _fumble_return_ends_at_next_snap() -> pl.Expr:
    """Use the next snap after a mirrored recovery or a return left at the fumble spot.

    ESPN can leave a returned fumble's end at the spot of the fumble: 401856886's sack-fumble "recovered
    by AU #11 D.Smith at State35 ... return 34 yards to the State01" kept 4th & 10 at the 35 (EPA -1.47)
    though Auburn's next snap is 1st & 1 at the 1 (about -7.3). The text alone is not trusted (on fumble
    returns the stored field beats it more often than not), so the row is repaired only when the
    recoverer's next snap, in the same half, starts at the number of the text's last spot on either side
    of the field and the stored end is elsewhere. Kick returns are part (e)'s and touchdowns keep the
    scoring convention. 2025: 7 rows of the 138 such returns the recoverer snaps after.

    Needs ``text``, ``scoringPlay``, ``type.text``, ``start.*``, ``end.pos_team.id``, ``end.yardsToEndzone``,
    ``period.number`` and ``half``.
    """
    spot = (
        pl.col("text")
        .str.extract_all(_TO_SPOT_RE)
        .list.last()
        .str.extract(r"(\d{1,2})$", 1)
        .cast(pl.Int64, strict=False)
    )
    nxt = _next_real_play("start.yardsToEndzone").cast(pl.Int64)
    return _mirrored_fumble_recovery() | (
        pl.col("text").str.contains(_FUMBLE_RETURN_RE)
        & (pl.col("text").str.contains(r"(?i)touchdown|nullif|kickoff|punt|free kick|onside") == False)
        & (pl.col("scoringPlay") == False)
        & (_next_real_play("start.pos_team.id") == pl.col("end.pos_team.id"))
        & _next_real_play("start.down").is_between(1, 4)
        & (_next_real_play("type.text").str.contains(_NOT_A_SNAP_RE) == False)
        & _in_same_half(_next_real_play)
        & (nxt != pl.col("end.yardsToEndzone"))
        & ((nxt == spot) | (nxt == 100 - spot))
    ).fill_null(False)


def _own_fumble_touchdown_misfiled() -> pl.Expr:
    """The offense's own fumble recovered for a touchdown, which ESPN filed as the defense's return.

    ESPN types the row "Fumble Return Touchdown" with the defense as start team, but its scorer (end
    team, as scoringPlays[] credits it) is the team that had the ball on the previous snap, which kept
    it and scored nothing, and this snap continues that series: same down (1-3) and yards to go to the
    end zone. ESPN often stores distance 0 on the touchdown row, so the distance is not compared.
    400869820 (Louisiana @ New Mexico State, 2016): Darius Hoggins's own recovery tied the game in the
    first overtime, read as New Mexico State's lost fumble and defensive score (EPA -12.06). Evaluate it
    before ``start.team.id`` is corrected.
    """
    scorer = pl.col("end.team.id").cast(pl.Int64)
    return (
        (pl.col("scoringPlay") == True)
        & pl.col("type.text").is_in(["Fumble Return Touchdown", "Fumble Recovery (Opponent) Touchdown"])
        & (pl.col("start.team.id").cast(pl.Int64) != scorer)
        & (_prev_real_play("start.team.id").cast(pl.Int64) == scorer)
        & (_prev_real_play("end.team.id").cast(pl.Int64) == scorer)
        & (_prev_real_play("scoringPlay") == False)
        & pl.col("start.down").is_between(1, 3)
        & (pl.col("start.down") == _prev_real_play("end.down"))
        & (pl.col("start.yardsToEndzone") == _prev_real_play("end.yardsToEndzone"))
        & _in_same_half(_prev_real_play)
    ).fill_null(False)


def _repair_degenerate_ends(plays: pl.DataFrame) -> pl.DataFrame:
    """Repair a scrimmage end first, then handle fumble returns using the recoverer's next snap."""
    return (
        plays.with_columns(
            # EX-3.4-c: the degenerate end block {down 0, yardLine 0, yardsToEndzone 0} on
            # a scrimmage play that is not a fumble (supp-002's rule below owns those): a
            # rush, a pass, a sack or a penalty, accepted or declined. ESPN kept the distance
            # (or dropped the team), so B13 above does not see it; the down stayed 0 and the
            # <= 0 clamp stored the own 99 (401754585 "pass incomplete" on 2nd & 5 at the
            # 70: EPA -1.85, where the next snap, 3rd & 5 at the 70, gives -0.5). When the
            # same team snaps next in the same period (or regulation half), that snap's
            # start IS this play's end: an incompletion or a declined flag leaves the spot,
            # a gain or an enforced flag moves it there. Not a score, a kick, a try or a
            # fumble (supp-002's rule below); the next row must be a snap, not a kickoff or a
            # try. An interception the same team snaps after was wiped out by a flag
            # (401761639's "pass intercepted ... PENALTY", then 2nd & 1 at the 3): the rule
            # applies (R905-3: 14 such rows in the 2,591-game sweep, 8 with EPA moved).
            _ex34c=pl.col("_end_degenerate")
            .and_(pl.col("scoringPlay") == False)
            .and_(pl.col("type.text").str.contains(_DEGENERATE_END_TYPES_RE))
            .and_(pl.col("text").str.contains(r"(?i)fumbl") == False)
            # R905-1: not a 4th-down play short of the line to gain. downs_turnover reads it
            # as a turnover from the start state and statYardage alone and flips the end
            # margin, so an end taken from the same team's next snap would be scored from
            # two sides (401760417's ghost "Br. Barnes run for 0 yds": -1.07 -> +0.82).
            .and_(
                ((pl.col("type.text") != "Penalty") & (pl.col("start.down") == 4))
                .and_(pl.col("statYardage") < pl.col("start.distance"))
                .fill_null(False)
                == False
            )
            .and_(_next_real_play("start.pos_team.id") == pl.col("start.pos_team.id"))
            .and_(_next_real_play("start.down").is_between(1, 4))
            .and_(_next_real_play("type.text").str.contains(_NOT_A_SNAP_RE) == False)
            .and_(_in_same_half(_next_real_play))
            .fill_null(False),
        )
        .with_columns(
            *[
                pl.when(pl.col("_ex34c"))
                .then(_next_real_play(f"start.{c}"))
                .otherwise(pl.col(f"end.{c}"))
                .alias(f"end.{c}")
                for c in ("down", "distance", "yardsToEndzone", "yardLine", "yard")
            ],
        )
        .drop(["_ex34c", "_end_degenerate"])
        .with_columns(_fumble_return_ends_at_next_snap().alias("_fum_ret"))
        .with_columns(
            *[
                pl.when(pl.col("_fum_ret") == True)  # noqa: E712
                .then(_next_real_play(f"start.{c}"))
                .otherwise(pl.col(f"end.{c}"))
                .alias(f"end.{c}")
                for c in ("down", "distance", "yardsToEndzone", "yardLine", "yard")
            ],
        )
        .drop("_fum_ret")
    )


def _mirror_next(col: str) -> pl.Expr:
    """``col`` on the row B3 part (c)'s mirror test compares a play's end with (EX-3.4-a).

    The next row, as before, unless administrative rows sit in between: then the next real play, when it is
    in the same period or regulation half AND its start is where the play's own ``statYardage`` puts the
    ball. A snap after a Timeout or a quarter break can carry a mirrored start of its own (252532199's
    "rush for 47 yards to the LaLaf 28" is followed, across two timeouts, by a snap filed at 72), so the
    play's stated yardage decides which of the two is the mirror.

    Otherwise a Timeout row still answers with the team ESPN filed it under (its caller): R834-13 made a
    defensive timeout the offense's, but its start is the caller's stale spot, which no end is a mirror of.
    """
    admin_next = pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE).fill_null(False)
    agrees = (
        _next_real_play("start.yardsToEndzone") == pl.col("start.yardsToEndzone") - pl.col("statYardage")
    ).fill_null(False)
    nxt = pl.col(col).shift(-1)
    if col == "start.pos_team.id":
        nxt = pl.when(pl.col("type.text").shift(-1) == "Timeout").then(pl.col("start.team.id").shift(-1)).otherwise(nxt)
    return pl.when(admin_next & _in_same_half(_next_real_play) & agrees).then(_next_real_play(col)).otherwise(nxt)


#: ESPN's 2005-2022 kick lengths that run backward: "punt for a loss of 4 yards", "kickoff for a loss of 34 yards",
#: "kickoff for -33 yards".
_KICK_LOSS_RE = r"(?i)\b(?:punt|kickoff) for (?:a loss of |-)(\d+) y"
#: A kick's return clause that states a loss, and the spot it ends at. No other number comes first, except a
#: player ESPN names by jersey ("returned by - 34 for a loss of 15 yards", "tackled by - 55 for a loss of 21").
_RETURN_LOSS_RE = (
    r"(?i)\breturn(?:s|ed)?\b(?:[^\d-]|- \d+|-)*?(?: for a loss of | for -| -)(\d+) yards?(?: to the [^\d,]*(\d+))?"
)


def _next_start_if_receivers() -> pl.Expr:
    """Where the receiving team snaps next, as its yards to the end zone; null when the next play is not its snap."""
    return pl.when(
        (_next_real_play("start.pos_team.id") == pl.col("end.pos_team.id"))
        & (_next_real_play("type.text").str.contains(_NOT_A_SNAP_RE) == False)  # noqa: E712
    ).then(_next_real_play("start.yardsToEndzone").cast(pl.Int64))


def _unmirror_kick_landings(play_df: pl.DataFrame, next_start: pl.Expr | None = None) -> pl.DataFrame:
    """Re-read the kicks whose stated lengths put the landing on the wrong side of the field.

    ESPN states a spot as a team and a yard line. Where its feed filed the landing on the wrong side, the
    lengths were computed from the mirrored spot and run backward: "Jason Robbins kickoff for a loss of 34 yards
    returned by Brian Allbroooks for a loss of 79 yards to the Temp 20" (252600218) is a kick from the 35 to the
    Temple 1. The landing is ``100 - (start + kick loss)`` on the receiver's side, and it is taken only when the
    row's lengths add up that way:

    * the stated return loss, run from the filed landing, ends on ``end.yardsToEndzone`` or the stated spot;
    * the kick is a touchback and the stated loss runs all the way back to the kicker's goal line ("punt for a
      loss of 48 yards for a touchback" from the 52, 400869127);
    * a kickoff's gain, run from the true landing, ends on ``end.yardsToEndzone``;
    * the kickoff states no length and the catch would be behind the kicking spot ("Jamari Gilbert return for a
      loss of 87 yards to the InWrd 13", 400945248: caught on the goal line).

    The lengths do not say which side the return ended on: both sides add up. The receiver's next snap does.
    Temple's is at its own 20, so that return is 19 yards; Clemson's after "a loss of 20 yards to the Clem 25"
    (252530120) is at its own 25, so that one is 20. With no such snap (a score, a lost fumble, a penalty between)
    the return is null.

    A kickoff that starts past midfield is filed on the wrong side too, and its stated loss is the length (one
    over 75 yards is null). A punt's start is not knowable from the row -- 272862050's is the punter's own 39,
    312530238's the opponent's 45 -- so that length is null. A kickoff never loses yards, so a loss no reading
    supports is no length either (262660248: "a loss of 102 yards returned ... for a loss of 134 yards" lands off
    the field). Every other stated loss stands: a shanked punt is real ("punt for a loss of 1 yard punt
    out-of-bounds at the KentS 17", 263012309: Ohio's touchdown run from there was 17 yards).

    Args:
        play_df: one game's plays after the yardage step, carrying ``text``, the kick flags, the kick and return
            yardages with their ``_source`` columns, and the start and end ``yardsToEndzone``.
        next_start: the receiver's next start, when the rows are not a whole game (tests, the cfbfastR oracle).

    Returns:
        pl.DataFrame: the same rows; a re-read kick length or punt return is marked ``"derived"``.
    """
    start = pl.col("start.yardsToEndzone").cast(pl.Int64)
    own_end = 100 - pl.col("end.yardsToEndzone").cast(pl.Int64)  # the receiver's own yard line
    kick_loss = pl.col("text").str.extract(_KICK_LOSS_RE, 1).cast(pl.Int64)
    return_loss = pl.col("text").str.extract(_RETURN_LOSS_RE, 1).cast(pl.Int64)
    spot = pl.col("text").str.extract(_RETURN_LOSS_RE, 2).cast(pl.Int64)
    kickoff = (pl.col("kickoff_play") == True).fill_null(False)  # noqa: E712
    punt = ((pl.col("punt") == True) & (pl.col("punt_blocked") == False)).fill_null(False)  # noqa: E712

    # no length stated, and the loss would start behind the kicking spot whichever side the end is on: the loss
    # to the kicker's goal line (a 2004 kickoff's start is the catch itself)
    behind = (
        kickoff
        & (pl.col("season") >= CFB_KICKOFF_START_IS_KICK_SPOT_FROM)
        & (start >= 50)
        & pl.col("yds_kickoff").is_null()
        & (pl.min_horizontal(own_end, 100 - own_end) + return_loss > start)
    )
    kick_loss = pl.when(behind).then(own_end + return_loss - start).otherwise(kick_loss)
    landing = 100 - start - kick_loss
    filed_end = start + kick_loss - return_loss
    two_sided = pl.any_horizontal((line == filed_end).fill_null(False) for line in (own_end, spot, 100 - spot))
    touchback = pl.when(kickoff).then(pl.col("kickoff_tb")).otherwise(pl.col("punt_tb")) == True  # noqa: E712
    gain_fits = kickoff & (own_end - pl.col("yds_kickoff_return") == landing)
    proven = (pl.when(two_sided).then(landing >= -10).otherwise((touchback & (landing == 0)) | gain_fits)).fill_null(
        False
    )
    length = pl.when(proven & (start >= 50)).then(start - landing).when(proven & kickoff).then(kick_loss)
    length = pl.when(length.is_between(0, pl.when(kickoff).then(75).otherwise(80))).then(length)

    next_line = 100 - (_next_start_if_receivers() if next_start is None else next_start)
    back = pl.when(proven & ((next_line == filed_end) | (next_line == 100 - filed_end))).then(next_line - landing)
    # a punt is re-read only when proven; a kickoff's stated loss is never a length
    new_kickoff = kickoff & kick_loss.is_not_null()
    new_punt = punt & kick_loss.is_not_null() & proven

    def _set(col: str, changed: pl.Expr, value: pl.Expr) -> list[pl.Expr]:
        out = [pl.when(changed).then(value).otherwise(pl.col(col)).cast(pl.Int32).alias(col)]
        source = f"{col}_source"
        if source in play_df.columns:
            mark = pl.when(value.is_not_null()).then(pl.lit("derived"))
            out.append(pl.when(changed).then(mark).otherwise(pl.col(source)).alias(source))
        return out

    return play_df.with_columns(
        *_set("yds_kickoff", new_kickoff, length),
        *_set("yds_kickoff_return", kickoff & two_sided, back),
        *_set("yds_punted", new_punt, length),
        *_set("yds_punt_return", new_punt & two_sided, back),
    )


def _punt_distance_from_field_position(
    text: pl.Expr, start: pl.Expr, end: pl.Expr, punt_ok: pl.Expr, punt_return: pl.Expr
) -> pl.Expr:
    """Recover the kick length only when a touchback or landing can be identified."""
    punt_landing = 100 - end - punt_return
    ambiguous_touchback = (
        (punt_return == 0) & (end == 80) & ~text.str.contains(_PUNT_FIELD_OUTCOME_RE).fill_null(False)
    ).fill_null(False)
    punt_yds = pl.when(pl.col("punt_tb") == True).then(start).otherwise(start - punt_landing)
    return (
        pl.when(
            punt_ok
            & pl.col("yds_punted").is_null()
            & ((pl.col("punt_tb") == True) | ((punt_landing >= -10) & ~ambiguous_touchback))
            & punt_yds.is_between(0, 80)
        )
        .then(punt_yds)
        .otherwise(None)
    )


def _kickoff_distance_from_field_position(text: pl.Expr, start: pl.Expr, end: pl.Expr, clean: pl.Expr) -> pl.Expr:
    """Infer kickoff distance under the feed's season-specific spot convention."""
    touchback_text = text.str.contains(r"(?i)touchback").fill_null(False) & ~text.str.contains(
        r"(?i)fair catch|fair caught"
    ).fill_null(False)

    # 2004 cannot read the spot, so a kick the previous two rows may have moved (a flag
    # enforced on the kickoff, a free kick after a safety) is not assumed to be from the
    # 35. Measured on 2005, where ESPN does store the spot: the 35 assumption is exact on
    # 97.9% of non-touchback kickoffs without such a row and 64.6% with one.
    prior_flag_or_safety = pl.any_horizontal(
        pl.col(c).shift(n).cast(pl.Utf8, strict=False).str.contains(r"(?i)penalty|safety").fill_null(False)
        for c in ("text", "type.text")
        for n in (1, 2)
    )
    kick_spot = pl.when(pl.col("season") <= 2004).then(pl.lit(65, pl.Int64)).otherwise(start)
    kick_landing = 100 - end - pl.col("yds_kickoff_return").cast(pl.Int64)
    kick_yds = (
        pl.when(touchback_text)
        .then(kick_spot)
        .when(
            (pl.col("kickoff_tb") == False)
            & (kick_landing >= -10)
            & ((pl.col("season") > 2004) | (kick_landing == start))
        )
        .then(kick_spot - kick_landing)
        .otherwise(None)
    )
    return (
        pl.when(
            (pl.col("kickoff_play") == True)
            & clean
            & (pl.col("kickoff_oob") == False)
            & pl.col("yds_kickoff").is_null()
            & ((pl.col("season") > 2004) | ~prior_flag_or_safety)
            & kick_spot.is_between(50, 85)
            & kick_yds.is_between(0, 75)
        )
        .then(kick_yds)
        .otherwise(None)
    )


def _punt_return_from_field_position(
    text: pl.Expr, start: pl.Expr, end: pl.Expr, punt_ok: pl.Expr, punt_return: pl.Expr
) -> pl.Expr:
    """Require independent confirmation of the receiver's spot on the next live play."""
    return_yds = 100 - end - (start - pl.col("yds_punted").cast(pl.Int64))
    return (
        pl.when(
            punt_ok
            & (pl.col("punt_tb") == False)
            & punt_return.is_null()
            & pl.col("yds_punted").is_not_null()
            # no outcome stated at all, or the one outcome that states no yardage: the
            # returner stepped out of bounds ("returned by X, out of bounds")
            & (
                ~text.str.contains(_PUNT_OUTCOME_RE).fill_null(True)
                | text.str.contains(_RETURNER_STEPPED_OUT_RE).fill_null(False)
            )
            & end.is_between(1, 99)
            & (start - pl.col("yds_punted") >= -10)
            # the ball reached the end zone and the receiver starts at the 20: an
            # unmarked touchback, not a 20-yard return
            & ~((end == 80) & (start - pl.col("yds_punted") <= 0))
            & (return_yds > 0)
            # exactly 5 or 15 is what an unrecorded flag enforced at the end of the play
            # looks like: 64 of 201 false returns on simulated bare punts (2005-2025),
            # against 7.1% of parsed positive returns
            & ~return_yds.is_in([5, 15])
            & (_next_real_play("start.yardsToEndzone") == end).fill_null(False)
            & (_next_real_play("start.pos_team.id") == pl.col("end.pos_team.id")).fill_null(False)
        )
        .then(return_yds)
        .otherwise(None)
    )


def _kick_yardage_source(col: str, derived: pl.Expr) -> pl.Expr:
    return (
        pl.when(pl.col(col).is_not_null())
        .then(pl.lit("text"))
        .when(derived.is_not_null())
        .then(pl.lit("derived"))
        .otherwise(pl.lit(None, pl.Utf8))
        .alias(f"{col}_source")
    )


def _derive_special_teams_from_field_position(play_df: pl.DataFrame) -> pl.DataFrame:
    """Fill kick distances and bare-punt returns the play text does not state, and say which.

    Runs on one game's frame at the end of the yardage step, before the EPA step
    rewrites any field position. Only null values are filled; a parsed value is never
    changed. Three provenance columns record where each value came from --
    ``yds_punted_source``, ``yds_kickoff_source``, ``yds_punt_return_source``: ``"text"``
    (present before this step: parsed, or a flag convention such as a blocked punt's 0),
    ``"derived"`` (filled here), or null (no value).

    * ``yds_punted`` -- touchback: ``start.yardsToEndzone`` (the text convention: it
      matches 98.9-100% of stated touchback punts in each season sampled, 2005-2025). Otherwise ``start - landing`` with
      ``landing = (100 - end.yardsToEndzone) - yds_punt_return``, the receiver's own
      yardline where the ball came down; needs a known return (0 on fair catches,
      downs, no-return texts). Skipped when a no-return punt ends exactly at the 20
      and the text names no fair catch / downing / out of bounds, since a 2004
      "no return" touchback reads the same.
    * ``yds_kickoff`` -- the kick spot is ``start.yardsToEndzone`` from 2005 on (ESPN
      stores the spot: 65 while kicking from the 35, 70 in 2007-2011 from the 30);
      2004 stores the catch spot there instead, so 2004 assumes the 35 (65), requires
      the computed landing to equal that catch spot, and skips a kick whose previous
      two rows carry a flag or a safety. Touchback: the spot. Otherwise
      ``spot - landing`` from the end spot and a known return; skipped on kickoff
      touchbacks the text does not call touchbacks (2018+ fair catches).
    * ``yds_punt_return`` on a punt whose text describes no outcome at all, or whose only
      outcome is the returner stepping out of bounds with no yardage stated ("returned by
      Tim Crawley, out of bounds" -- a return whose length the text never gives):
      ``(100 - end.yardsToEndzone) - (start.yardsToEndzone - yds_punted)`` when that is
      positive and the next real play starts at that end spot with the receiving team
      in possession; otherwise left null. Not derived when the ball reached the end
      zone and the receiver starts at the 20 (an unmarked touchback) or when the
      result is exactly 5 or 15 (an unrecorded flag's enforcement looks the same).
      Returner names are not recoverable.

    Never derived: penalties, fumbles, muffs, blocks, laterals, safeties, touchdowns,
    onside kicks, out-of-bounds KICKOFFS, rows where possession did not change on a punt,
    and anything outside 0-80 (punt) / 0-75 (kickoff) or landing more than 10 yards deep.

    A punt out of bounds **is** derived, unlike a kickoff out of bounds. A kickoff that
    goes out of bounds is spotted by rule (the receiving team's own 35, and the processor
    stores the matching 40-yard "return"), so ESPN's end spot is a placement rather than
    a landing; a punt out of bounds is dead where it crossed the sideline, which is the
    landing spot. On the 22 ``punt_oob`` rows in a 2005-2025 sample the field position
    reproduces the stated distance exactly 22 times, so excluding them would drop the
    most reliable case rather than a doubtful one.

    Args:
        play_df: one game's plays in order, carrying ``text``, ``type.text``, ``season``,
            ``start.yardsToEndzone``, ``end.yardsToEndzone``, ``start.pos_team.id``,
            ``end.pos_team.id``, the ``punt`` / ``kickoff_play`` flag families and the
            five special-teams yardage columns.

    Returns:
        polars.DataFrame: ``play_df`` with the three yardage columns filled where derivable
        and the three ``*_source`` columns added.
    """
    text = pl.col("text").cast(pl.Utf8, strict=False)
    start = pl.col("start.yardsToEndzone").cast(pl.Int64, strict=False)
    end = pl.col("end.yardsToEndzone").cast(pl.Int64, strict=False)
    clean = ~(
        text.str.contains(_ST_DERIVE_EXCLUDE_RE).fill_null(True)
        | pl.col("type.text").cast(pl.Utf8, strict=False).str.contains(_ST_DERIVE_EXCLUDE_RE).fill_null(True)
    )
    punt_ok = (
        (pl.col("punt") == True)
        & (pl.col("punt_blocked") == False)
        & clean
        & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id")).fill_null(False)
    )
    punt_return = pl.col("yds_punt_return").cast(pl.Int64)
    punt_yds = _punt_distance_from_field_position(text, start, end, punt_ok, punt_return)
    kick_yds = _kickoff_distance_from_field_position(text, start, end, clean)
    return_yds = _punt_return_from_field_position(text, start, end, punt_ok, punt_return)

    return play_df.with_columns(
        _kick_yardage_source("yds_punted", punt_yds),
        _kick_yardage_source("yds_kickoff", kick_yds),
        _kick_yardage_source("yds_punt_return", return_yds),
        pl.coalesce(pl.col("yds_punted"), punt_yds).cast(pl.Int32).alias("yds_punted"),
        pl.coalesce(pl.col("yds_kickoff"), kick_yds).cast(pl.Int32).alias("yds_kickoff"),
        pl.coalesce(pl.col("yds_punt_return"), return_yds).cast(pl.Int32).alias("yds_punt_return"),
    )


def _overtime_period(columns: list[str]) -> pl.Expr:
    """The overtime period a play belongs to, for feeds that number every overtime 5 (401112081, 3OT; #505).

    Two possessions per period, each starting at the 25, so the overtime drives are paired; a split
    possession that restarts elsewhere does not advance the pairing. Each drive counts once, at its
    first row: the feed's row order can interleave two drives (401754372 files Cal's OT1 touchdown
    between two Virginia Tech rows), and counting every drive-id change paired a third "possession"
    into OT1. A drive with no overtime snap is not an overtime possession: ESPN files some timeout and
    end-of-period rows under a regulation drive that started at the 25 (401760426's "Timeout New
    Mexico" in OT2, under a second-quarter drive), which opened a phantom OT3. A feed that numbers its
    periods (or its drives' periods) keeps the larger value. Regulation rows get their own period back.
    """
    period = pl.col("period.number")
    if not {"drive.id", "drive.start.yardLine"} <= set(columns):
        return period
    ot_snap = (period >= 5) & ~pl.col("type.text").str.contains(_ADMIN_ROW_RE).fill_null(False)
    ot_start = (
        (period >= 5)
        & pl.col("drive.id").is_not_null()
        & pl.col("drive.start.yardLine").is_in([25, 75])
        & ot_snap.any().over("drive.id")
    ).fill_null(False)
    new_ot_drive = ot_start & pl.when(ot_start).then(pl.col("drive.id")).is_first_distinct()
    paired = 5 + (new_ot_drive.cast(pl.Int64).cum_sum() - 1).clip(lower_bound=0) // 2
    drive_period = [pl.col("drive.start.period.number")] if "drive.start.period.number" in columns else []
    return pl.max_horizontal(period, *drive_period, paired)


#: Rows that carry no game state of their own (a timeout files a neighbor's).
_OT_NO_STATE = ("Timeout", "End Period", "End of Half", "End of Game", "End of Regulation", "Coin Toss")
#: Rows that neither open nor end an overtime possession: those, and a flag.
_OT_NOT_A_SNAP = (*_OT_NO_STATE, "Penalty")
#: A play type that ends an overtime possession (besides a score, a try and a fourth down).
_OT_POSSESSION_END_RE = re.compile(
    r"(?i)touchdown|field goal|interception|fumble recovery \(opponent\)|fumble return|safety|punt|turnover"
)
#: A touchdown's text that already names its try, so a try row after it is not that touchdown's.
_TD_NAMES_ITS_TRY_RE = re.compile(
    r"(?i)\bkick\b|\bpat\b|extra point|conversion|two.?point|\b2pt\b|\bxp\b"
    r"|\b(?:pass|rush) attempt (?:failed|successful)\b"
)
#: Try rows that are an attempt (a defensive return is part of the attempt it returns).
_OT_ATTEMPT_TYPES = (*_TWO_POINT_TRY_TYPES, "Extra Point Good", "Extra Point Missed", "Blocked PAT")
#: Columns :func:`_ot_possession_periods` reads.
_OT_PERIOD_COLUMNS = {
    "period.number",
    "start.pos_team.id",
    "type.text",
    "text",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "end.down",
    "end.yardsToEndzone",
    "scoringPlay",
    "season",
    "homeTeamId",
    "awayTeamId",
}


class _OvertimeRows:
    """A frame's rows as lists, with the tests the overtime possession count reads (see
    :func:`_ot_possession_periods`)."""

    def __init__(self, df: pl.DataFrame) -> None:
        self.labels = df["period.number"].to_list()
        self.ids = df["id"].cast(pl.Int64, strict=False).to_list() if "id" in df.columns else [None] * df.height
        self.ot = [i for i, label in enumerate(self.labels) if label is not None and label >= 5]
        self.teams = df["start.pos_team.id"].to_list()
        self.types = df["type.text"].to_list()
        self.texts = df["text"].to_list()
        self.downs = df["start.down"].to_list()
        self.distance = df["start.distance"].to_list()
        self.to_go = df["start.yardsToEndzone"].to_list()
        self.end_downs = df["end.down"].to_list()
        self.end_to_go = df["end.yardsToEndzone"].to_list()
        self.scoring = [s is True for s in df["scoringPlay"].to_list()]
        # the row before each overtime row that carries a game state, a flag included
        state_rows = [i for i in self.ot if self.types[i] is not None and self.types[i] not in _OT_NO_STATE]
        self.before = {later: earlier for earlier, later in itertools.pairwise(state_rows)}

    def snap(self, i: int) -> bool:
        return self.teams[i] is not None and self.types[i] is not None and self.types[i] not in _OT_NOT_A_SNAP

    def at_25(self, i: int) -> bool:
        return bool(self.downs[i] == 1 and self.to_go[i] == 25)

    def fresh(self, i: int) -> bool:
        """An overtime possession's first snap: 1st and 10 from the 25."""
        return self.at_25(i) and (self.distance[i] is None or self.distance[i] <= 10)

    def may_open(self, i: int) -> bool:
        """At the 25, or a first down whose spot ESPN left out (0)."""
        return self.at_25(i) or (self.downs[i] == 1 and self.to_go[i] in (0, None))

    def opens(self, i: int) -> bool:
        """A possession's first row: :meth:`may_open`, or a first-down snap after a flag at the 25."""
        j = self.before.get(i)
        return self.may_open(i) or (
            self.downs[i] == 1 and j is not None and self.types[j] == "Penalty" and self.at_25(j)
        )

    def out_of_order(self, i: int) -> bool:
        """ESPN numbered the row before the play it follows (a score, often filed late, is not compared)."""
        j = self.before.get(i)
        while j is not None and self.scoring[j]:
            j = self.before.get(j)
        if j is None:
            return False
        current, previous = self.ids[i], self.ids[j]
        return current is not None and previous is not None and current < previous

    def ends(self, i: int) -> bool:
        """The snap ends its possession: a score, a try, a fourth down, a turnover or a field goal try."""
        return (
            self.scoring[i]
            or self.types[i] in _OT_ATTEMPT_TYPES
            or self.downs[i] == 4
            or bool(_OT_POSSESSION_END_RE.search(self.types[i]))
        )

    def continues(self, i: int) -> bool:
        """The row starts where the row before it ended (an unknown end says yes), or repeats it: ESPN's 2006-13
        feeds file some possessions' first snap twice, "1st and 0 at the 25" and then "1st and 10 at the 25"
        (263630135's Minnesota snap), and a stale copy of a first snap can follow its possession (323152633)."""
        j = self.before.get(i)
        if j is None or self.end_downs[j] not in (1, 2, 3, 4) or self.end_to_go[j] is None:
            return True
        if self.at_25(j) and self.teams[j] == self.teams[i] and not self.scoring[j]:
            return True
        return (self.end_downs[j], self.end_to_go[j]) == (self.downs[i], self.to_go[i])

    def own_try(self, i: int, prev: int) -> bool:
        """A touchdown's try, not a shootout attempt: right after its touchdown, which names no try."""
        touchdown = "touchdown" in self.types[prev].lower() or (
            self.scoring[prev] and bool(re.search(r"(?i)touchdown|\btd\b", self.texts[prev] or ""))
        )
        return (
            touchdown
            and self.teams[prev] == self.teams[i]
            and not _TD_NAMES_ITS_TRY_RE.search(self.texts[prev] or "")
            and self.labels[i] <= self.labels[prev]
        )

    def shootout_attempt(self, i: int, prev: int, shootout_from: int | None) -> bool:
        """A two-point shootout attempt: a try in a season with a shootout that is not a touchdown's own."""
        return self.types[i] in _OT_ATTEMPT_TYPES and shootout_from is not None and not self.own_try(i, prev)

    def retained_fourth_down(self, prev: int, i: int) -> bool:
        """A known end state can confirm a fourth-down conversion even back at the 25."""
        return (
            self.downs[prev] == 4
            and not self.scoring[prev]
            and not _OT_POSSESSION_END_RE.search(self.types[prev])
            and self.teams[prev] == self.teams[i]
            and self.end_downs[prev] == self.downs[i] == 1
            and self.end_to_go[prev] not in (None, 0)
            and self.end_to_go[prev] == self.to_go[i]
        )

    def advance(
        self, i: int, prev: int, possession: int, team: object, shootout_from: int | None, nxt: int | None
    ) -> tuple[int, object, bool]:
        """``(possession, team, opens a possession filed as period 5 at the 25)`` after snap ``i``."""
        if self.types[i] in _OT_ATTEMPT_TYPES:
            if shootout_from is not None and self.shootout_attempt(i, prev, shootout_from):
                return max(possession + 1, shootout_from), self.teams[i], False
            # outside the shootout a try is its touchdown's, wherever ESPN files it: 262430066 files Toledo's
            # third-overtime PAT after the other team's first snap
            return possession, team, False
        if self.teams[i] != team:
            # a row of the other team that opens nothing, and is not followed by another, is misfiled
            if self.opens(i) or (nxt is not None and self.teams[nxt] == self.teams[i]):
                return possession + 1, self.teams[i], self.labels[i] == 5 and self.fresh(i)
            return possession, team, False
        if self.retained_fourth_down(prev, i):
            return possession, team, False
        # a lone row filed out of id order, that ends nothing and that the other team follows, is a stale copy
        # (323152633 files Tennessee's first-overtime opening snap in the second overtime)
        lone = nxt is not None and self.teams[nxt] != team and not self.ends(i) and self.out_of_order(i)
        if not lone and ((self.opens(i) and self.ends(prev)) or (self.fresh(i) and not self.continues(i))):
            return possession + 1, team, self.labels[i] == 5 and self.fresh(i)
        return possession, team, False


def _shootout_slot_periods(
    rows: _OvertimeRows, derived: dict, attempts: list[int], firsts: tuple, last: int | None, first: int
) -> None:
    """Put the shootout attempts in their periods around the ones ESPN numbers, in place in ``derived``.

    Each shootout period has one attempt per team. Only labels at or after the season's first shootout
    period reserve a slot. Earlier attempts take their team's next free slot in row order. 401628439 (Georgia
    Tech @ Georgia, 2024, eight overtimes) files the fifth overtime's two made attempts after the seventh, so
    counted one by one the sixth to eighth overtimes' misses read a period early. A timeout or flag ESPN files
    in the shootout goes with its team's next attempt, and so does a flag on a two-point try ahead of the first
    (401677087's two San José State tries the flags undid, filed among the second overtime's rows).
    The header bounds the initial estimate. When it undercounts, distinct attempts by one team
    still require distinct periods.
    """
    taken = {(rows.labels[i], rows.teams[i]) for i in attempts if rows.labels[i] >= first}
    floor = max(min(derived[i] for i in attempts), first)
    period = floor
    period = period if last is None else max(min(period, last), first)
    for i in attempts:
        if rows.labels[i] >= first or rows.teams[i] not in firsts:
            continue
        # A later slot taken by one team says nothing about the opponent's earlier slots.
        slot = period
        while (slot, rows.teams[i]) in taken:
            slot += 1
        taken.add((slot, rows.teams[i]))
        derived[i] = slot
    start = min(derived[i] for i in attempts)
    attempt_rows = set(attempts)
    for i in rows.ot:
        if i in attempt_rows or rows.labels[i] >= first or rows.snap(i):
            continue
        flagged_try = rows.types[i] == "Penalty" and bool(re.search(r"(?i)two.?point", rows.texts[i] or ""))
        if derived[i] < start and not flagged_try:
            continue
        nxt = next((j for j in attempts if j > i and rows.teams[j] == rows.teams[i]), None)
        if nxt is not None:
            derived[i] = derived[nxt]


def _anchored_possession(possession: int, label: int, team: object, first_team: object, other: dict) -> int:
    """The count after a row whose label is right: forward by up to one period (a possession missing from the
    feed), never back (a score filed late). The first team alternates each overtime."""
    k = label - 5
    period_first = first_team if k % 2 == 0 else other.get(first_team)
    anchored = 2 * k + (0 if team == period_first else 1)
    return max(possession, min(anchored, possession + 2))


def _shootout_first_possession(season: int | None) -> int | None:
    """The overtime possession index (0 the first) of the season's first two-point shootout attempt, if any."""
    first = None
    for first_season, first_period in OT_SHOOTOUT_FROM_PERIOD:
        if season is not None and season >= first_season:
            first = 2 * (first_period - 5)
    return first


def _linescore_overtimes(header: dict | None) -> int | None:
    """The overtimes ESPN's header lists one by one in its linescores (2 or more), else the count its status
    names ("Final/3OT"), else None. Headers fold overtimes into one linescore entry and "Final/OT" in every era
    (272870068's four overtimes, and 401404122's four in 2022, each read as one), so a single overtime says
    nothing about the count."""
    competitions = (header or {}).get("competitions") or [{}]
    listed = max((len(c.get("linescores") or []) for c in competitions[0].get("competitors") or []), default=0) - 4
    if listed >= 2:
        return listed
    status = ((competitions[0].get("status") or {}).get("type") or {}).get("detail") or ""
    named = re.search(r"/(\d+)OT\b", str(status))
    return int(named.group(1)) if named and int(named.group(1)) >= 2 else None


def _first_ot_snap(rows: _OvertimeRows, snaps: list[int]) -> int | None:
    """Find the first possession even when ESPN misfiles its opening spot or an earlier snap."""
    # a snap filed ahead of the first possession's opening (401282146's 1st and 10 at the 12) is not it
    opening = next((i for i in snaps if rows.opens(i)), snaps[0] if snaps else None)
    # ... unless the other team ran a possession before it (2+ snaps, one ending it): 252600228's, 272860096's and
    # 300062653's first possession reads the 25 from the wrong end (75) or opens with a flag at the 30
    if opening is not None:
        early = [
            i
            for i in snaps
            if i < opening and rows.teams[i] != rows.teams[opening] and rows.types[i] not in _OT_ATTEMPT_TYPES
        ]
        if len(early) >= 2 and any(rows.ends(i) for i in early):
            opening = snaps[0]
    return opening


def _place_opening_flags(rows: _OvertimeRows, snaps: list[int], derived: dict[int, int]) -> None:
    """Assign an opening penalty to the same overtime as the first snap after enforcement."""
    for i in snaps:
        # the flag that opens a possession (1st and 20 from the 35 after it) is in that possession's overtime
        j = rows.before.get(i)
        if (
            j is not None
            and rows.labels[j] == 5
            and rows.types[j] == "Penalty"
            and rows.opens(i)
            and not rows.may_open(i)
        ):
            derived[j] = max(derived[j], derived[i])


def _ot_reply_offenses(df: pl.DataFrame, groups: list[list[int]], events: list[int], summary: list) -> list | None:
    """Require alternating opening offenses and a tie before the second overtime."""
    teams = df["start.pos_team.id"].to_list()
    types = df["type.text"].to_list()
    first, second = (teams[i] for i in events[:2])
    if first == second or None in (first, second):
        return None
    for index, (group, team) in enumerate(zip(groups, (first, second, second, first), strict=True)):
        snaps = [i for i in group if types[i] is not None and types[i] not in _OT_NOT_A_SNAP]
        if not snaps or any(teams[i] != team for i in snaps):
            return None
        if index >= 2 and (df["start.down"][snaps[0]], df["start.yardsToEndzone"][snaps[0]]) != (1, 25):
            return None
    if [str((event.get("team") or {}).get("id")) for event in summary[-3:]] != [str(first), str(second), str(second)]:
        return None
    if summary[-2].get("homeScore") != summary[-2].get("awayScore"):
        return None
    return [first, second]


def _restore_ot_penalty(
    df: pl.DataFrame, summary: list, ot: list[int], drive: list, scoring: list
) -> tuple[pl.DataFrame, pl.Series | None]:
    """Return a penalty to the winning drive when both drive boundaries and the tied score agree.

    In 401525905 the foul at the BYU 11 has the first overtime ID, yet its
    drive starts and ends in OT2 and the tied board already includes both OT1 scores.
    """
    if not {"drive.start.period.number", "drive.end.period.number", "start.pos_team.id"} <= set(df.columns):
        return df, None
    foul, first, tying, winner = ot
    if ot != list(range(df.height - 4, df.height)) or df["type.text"][foul] != "Penalty":
        return df, None
    d = drive[first]
    if d is None or [drive[i] for i in ot] != [d + 2, d, d + 1, d + 2]:
        return df, None
    if any(df[f"drive.{edge}.period.number"][foul] != 6 for edge in ("start", "end")):
        return df, None
    team = df["start.pos_team.id"].to_list()
    if team[foul] != team[tying] or team[winner] != team[tying]:
        return df, None
    tie = df["homeScore"][tying]
    if tie is None or any(df[key][i] != tie for i in (foul, tying) for key in ("homeScore", "awayScore")):
        return df, None
    order = [*range(foul), first, tying, foul, winner]
    if not _verified_ot_ledger(df, summary, order, scoring, [team[first], team[tying]], ot_scores=3):
        return df, None
    labels = df["period.number"]
    return df[order], pl.Series("period", [*labels.head(foul), 5, 5, 6, 6], dtype=labels.dtype)


def _lone_ot_touchdown(df: pl.DataFrame, header: dict | None) -> pl.Series | None:
    """Recover OT2 for a lone touchdown after a scoreless OT1 (401752740).

    ESPN files both the play and scoring summary as OT1. Require both drive
    endpoints and both teams' linescores to locate it. Never add a missing snap.
    """
    if not header or not {"drive.start.period.number", "drive.end.period.number"} <= set(df.columns):
        return None
    labels = df["period.number"]
    if df.is_empty() or labels[-1] != 5 or (labels >= 5).sum() != 1:
        return None
    if not df["scoringPlay"][-1] or df["type.text"][-1] not in ("Rushing Touchdown", "Passing Touchdown"):
        return None
    if any(df[f"drive.{edge}.period.number"][-1] != 6 for edge in ("start", "end")):
        return None
    offense = str(df["start.pos_team.id"][-1])
    competitors = (header.get("competitions") or [{}])[0].get("competitors") or []
    points = {}
    for team in competitors:
        scores = team.get("linescores") or []
        if len(scores) != 6 or (scores[4] or {}).get("displayValue") != "0":
            return None
        points[str((team.get("team") or {}).get("id"))] = (scores[5] or {}).get("displayValue")
    teams = {str(df[key][-1]) for key in ("homeTeamId", "awayTeamId")}
    if set(points) != teams or points.get(offense) != "6" or "0" not in points.values():
        return None
    return pl.Series("period", [*labels.head(df.height - 1), 6], dtype=labels.dtype)


def _restore_ot_reply(df: pl.DataFrame, summary: list | None) -> tuple[pl.DataFrame, pl.Series | None]:
    """Recover a second overtime when the only OT2 label is the opening team's late-filed score.

    In 401525529 two tying field goals are followed by Miami and Clemson each starting at
    the 25. Miami's touchdown is filed after Clemson's reply. Require the independent ledger,
    four consecutive drives in alternating round order and both actual starts. A drive result
    alone (401532574) is not evidence of a snap.
    """
    if not summary or "drive.id" not in df.columns:
        return df, None
    labels = df["period.number"].to_list()
    ot = [i for i, p in enumerate(labels) if p is not None and p >= 5]
    scoring = df["scoringPlay"].to_list()
    events = [i for i in ot if scoring[i]]
    if len(events) != 3 or [labels[i] for i in events] != [5, 5, 6] or events[-1] != ot[-1]:
        return df, None
    if sum(labels[i] > 5 for i in ot) != 1:
        return df, None
    drive = df["drive.id"].cast(pl.Int64, strict=False).to_list()
    if len(ot) == 4 and ot[1:] == events:
        return _restore_ot_penalty(df, summary, ot, drive, scoring)
    ids = list(dict.fromkeys(drive[i] for i in ot))
    if len(ids) != 4 or None in ids or ids != list(range(ids[0], ids[0] + 4)):
        return df, None
    groups = [[i for i in ot if drive[i] == d] for d in ids]
    # Only move the trailing score. Interleaved drives require independent evidence.
    if [group[-1] for group in groups[:3]] != events or groups[0] + groups[1] + groups[2][:-1] + groups[3] != ot[:-1]:
        return df, None
    offenses = _ot_reply_offenses(df, groups, events, summary)
    if offenses is None:
        return df, None
    order = list(range(ot[0])) + [i for group in groups for i in group]
    if len(order) != df.height or not _verified_ot_ledger(df, summary, order, scoring, offenses, ot_scores=3):
        return df, None
    # Carry the validated final board onto the reply without touching any regulation score.
    ordered = df[order].with_columns(
        pl.when(pl.col("drive.id").cast(pl.Int64, strict=False) == ids[3])
        .then(pl.lit(summary[-1][key], dtype=df.schema[key]))
        .otherwise(pl.col(key))
        .alias(key)
        for key in ("homeScore", "awayScore")
    )
    # Only the score moved, so the timeout charges and their order are intact.
    # It spends no timeout. Its start and end balances are those just before
    # the reply, including when the reply opens with a timeout (401525529).
    moved = pl.col("id") == df["id"][events[-1]]
    home = pl.col("start.homeTeamTimeouts").shift(-1)
    away = pl.col("start.awayTeamTimeouts").shift(-1)
    counts = {}
    for edge in ("start", "end"):
        has_ball = pl.col(f"{edge}.pos_team.id") == pl.col("homeTeamId")
        counts[f"{edge}.homeTeamTimeouts"] = home
        counts[f"{edge}.awayTeamTimeouts"] = away
        counts[f"{edge}.posTeamTimeouts"] = pl.when(has_ball).then(home).otherwise(away)
        counts[f"{edge}.defPosTeamTimeouts"] = pl.when(has_ball).then(away).otherwise(home)
    ordered = ordered.with_columns(
        pl.when(moved).then(value).otherwise(pl.col(key)).alias(key) for key, value in counts.items()
    )
    periods = [6 if drive[i] in ids[2:] and i >= ot[0] else labels[i] for i in order]
    return ordered, pl.Series("period", periods, dtype=df.schema["period.number"])


def _ot_possession_periods(df: pl.DataFrame, overtimes: int | None = None) -> pl.Series | None:
    """Each row's overtime period from the possession sequence, when ESPN files later overtimes under period 5.

    ESPN often labels the non-scoring rows of later overtimes as period 5: 401641021 (Kennesaw State @ UTEP,
    2024) files both second-overtime drives as period 5 except their touchdown, 401112081 (Baylor @ TCU, 2019)
    every overtime row, scoring rows included. Read by label, a second-overtime snap took the first team,
    margin rule and forced-try flag of the first overtime: Kennesaw State's last 4th and 9 read 0.48 and its
    incompletion -0.48 WPA (0.07 and -0.07 by the rules).

    Possessions are counted in row order instead, two per period. A possession opens at its first row
    (:meth:`_OvertimeRows.opens`: a first down at the 25, or after a flag there, as 400787460's 1st and 20
    from the 35); at a change of offense whose first row opens one (a row of the other team that does not,
    and is not followed by another, is a misfiled row: 400869820 files Louisiana's own fumble recovery for a
    touchdown under New Mexico State); at the same offense's opening after its touchdown, field goal try,
    turnover or try, or a 1st and 10 from the 25 that does not continue the row before it (the team that went
    second in a period goes first in the next, and ESPN can file the touchdown between them late: 400869264);
    and in a two-point shootout at each attempt that is not a touchdown's own try. Outside the shootout a try
    opens nothing wherever ESPN files it (262430066), a first snap ESPN files twice is one (263630135), and a
    lone copy of an earlier snap is not a possession (323152633). The first possession is the first row that
    opens one (401282146 files a stray snap at the 12 ahead of it), unless the other team has a possession of
    two or more snaps before that row: then the first possession's opening is a flag or a misread spot
    (272860096, 252600228) and the first snap opens it. A row ESPN labels past the first overtime is
    in that overtime, and so is a scoring row once ESPN numbers any overtime past the first; the flag that
    opens a possession is in its overtime. Shootout attempts are an exception: labels before the season's
    first shootout period are reassigned by :func:`_shootout_slot_periods`. So ``period`` can step back
    along the rows at a numbered row or a late score.

    Returns None, leaving ESPN's labels, unless period 5 holds three possessions that open at the 25: a feed
    that numbers its overtimes, or one without spots (2004), is left as it is. ``overtimes``
    (:func:`_linescore_overtimes`) caps the count where ESPN files plays twice and out of order (293250087,
    two overtimes, would count more).
    """
    if df.height == 0 or not _OT_PERIOD_COLUMNS.issubset(df.columns):
        return None
    rows = _OvertimeRows(df)
    if not rows.ot:
        return None
    shootout_from = _shootout_first_possession(df["season"].max())
    home, away = df["homeTeamId"].max(), df["awayTeamId"].max()
    other = {home: away, away: home}
    snaps = [i for i in rows.ot if rows.snap(i)]
    following = dict(itertools.pairwise(snaps))
    opening = _first_ot_snap(rows, snaps)
    numbered = any(rows.labels[i] > 5 for i in rows.ot)
    possession, prev, team, first_team, fifth_starts = 0, None, None, None, 0
    derived, attempts = {}, []
    for i in rows.ot:
        reliable = rows.labels[i] > 5 or (numbered and rows.scoring[i])
        if rows.snap(i) and (prev is not None or i == opening):
            if prev is not None and rows.shootout_attempt(i, prev, shootout_from):
                attempts.append(i)
            if prev is None:
                team = first_team = rows.teams[i]
                fifth_starts += int(rows.labels[i] == 5 and rows.fresh(i))
            else:
                possession, team, opened = rows.advance(i, prev, possession, team, shootout_from, following.get(i))
                fifth_starts += int(opened)
            if reliable and rows.teams[i] == team and team in other:
                possession = _anchored_possession(possession, rows.labels[i], team, first_team, other)
            prev = i
        counted = 5 + possession // 2 if overtimes is None else min(5 + possession // 2, 4 + overtimes)
        derived[i] = rows.labels[i] if reliable else max(rows.labels[i], counted)
    if fifth_starts < 3:
        return None
    _place_opening_flags(rows, snaps, derived)
    if attempts and first_team in other and shootout_from is not None:
        last = None if overtimes is None else 4 + overtimes
        _shootout_slot_periods(rows, derived, attempts, (first_team, other[first_team]), last, 5 + shootout_from // 2)
    out = [derived.get(i, label) for i, label in enumerate(rows.labels)]
    return pl.Series("period", out, dtype=df.schema["period.number"])


#: A field goal the text says was blocked, whatever ESPN typed it ("... field goal BLOCKED.", "47 yd FG BLOCKED").
_FG_BLOCKED_TEXT = r"(?i)\bfield goal\b[^.]*\bblocked\b|\bfg blocked\b"


#: A pre-snap foul (the snap did not count): "PENALTY Hawaii Offside 5 yards", "False Start", "Delay of Game".
_PRE_SNAP_FOUL_RE = r"(?i)PENALTY \S+ (?:Offside|Encroachment|Neutral Zone|False Start|Delay of Game)"
#: A run the vendor text credits to the spot of a foul ("rush left for 59 yards gain (10)"), whatever ESPN typed it.
_PENALTY_TYPED_RUN_RE = r"\brush (?:(?:left|right|middle) )?for -?\d+ yards?(?: gain| loss)? \(-?\d+\)"
#: The 2025+ vendor text's credited rushing yards: "rush right for 14 yards gain (7)", "rush left for 0 yards (-1)".
_CREDITED_RUSH_RE = r"for -?\d+ yards?(?: gain| loss)? \((-?\d+)\)"


#: Columns the yard-line credit to the spot of a foul reads (:func:`_credit_rush_to_spot_of_foul`).
_YARDLINE_SPOT_COLS = {
    "season",
    "start.yardsToEndzone",
    "end.yardsToEndzone",
    "yds_penalty",
    "penalty_declined",
    "penalty_offset",
    "penalty_no_play",
    "start.pos_team.id",
    "end.pos_team.id",
}
#: A run whose yard lines do not give the spot: a fumble or lateral moves the ball, a score ends the play elsewhere.
_SPOT_NOT_REBUILT_RE = r"(?i)fumble|lateral|touchdown|safety|(?-i:\bTD\b)"


def _credit_rush_to_spot_of_foul(play_df: pl.DataFrame) -> pl.DataFrame:
    """``yds_rushed`` credited to the spot of a foul, as ESPN's box (and the NFL processor) credits it.

    The 2025+ vendor text writes the credited yards in parentheses on a penalty play: "#4 M.Washington rush right
    for 14 yards gain (7) ... PENALTY ARK Holding ... 10 yards from ARK32 to ARK22" (ESPN's box: 7). The number is
    taken only where ESPN's ``statYardage`` agrees: on a play typed as a rush ESPN's box follows ``statYardage``
    (a carry the feed types as a penalty, ``rush`` False, is not reached here), and the parenthetical alone
    can be wrong ("for 1 yard gain (-19)" on a fumble the defense returned, 401762869; "for 5 yards gain (10)" on a
    defensive foul, 401862693). On 21 rusher-games the box matched 2 before and 17 after (the rest are QBs, whose
    college box nets sack yards). Called by :func:`_credit_to_spot_of_foul`. A touchdown a penalty nullified keeps the run to the spot
    ("rush left for 14 yards gain (3) to the UMD00 TOUCHDOWN nullified by penalty", ESPN's box: 3); a NO PLAY's
    ``statYardage`` disagrees with the parenthetical, so it is left alone.

    Text without the parenthetical (2021-24) is credited from ESPN's yard lines instead: ``(start - end) - penalty``
    when that is short of the gain, the offense keeps the ball and ``yds_penalty`` is negative (see the comment in the
    body). The rush metrics (line yards, highlight and opportunity runs) follow the credited run; the counterfactual
    reads the full gain from ``_yds_rushed_play``.
    """
    if not {"text", "rush", "yds_rushed", "statYardage"} <= set(play_df.columns):
        return play_df
    credited = pl.col("text").str.extract(_CREDITED_RUSH_RE, 1).cast(pl.Int32, strict=False)
    gain = pl.col("text").str.extract(r"for (-?\d+) yards?(?: gain| loss)? \(", 1).cast(pl.Int32, strict=False) * (
        pl.when(pl.col("text").str.contains(r"for -?\d+ yards? loss \(")).then(-1).otherwise(1)
    )
    agrees = credited == pl.col("statYardage").cast(pl.Int32, strict=False)
    # a run ESPN typed "Penalty": its statYardage carries the penalty, and ESPN's box credits the parenthetical
    # (401762442 "for 59 yards gain (10)": 10) unless it is no yardage at all ("for 0 yards (-94)", 401871066)
    penalty_typed = (pl.col("type.text") == "Penalty") & (credited <= gain) & (credited >= -30)
    take = ((pl.col("rush") == True) & credited.is_not_null() & (agrees | penalty_typed)).fill_null(False)
    yds_rushed = pl.when(take).then(credited).otherwise(pl.col("yds_rushed"))
    if _YARDLINE_SPOT_COLS <= set(play_df.columns):
        # Before the parenthetical the text names no spot, but ESPN's yard lines do: a foul enforced from the spot
        # ends the play `penalty` yards behind it, so the run reached (start - end) - penalty. "Trelon Smith run for
        # 16 yds ... Penalty, Offensive Holding ... to the Misso 21" (401282145, 16 to go -> 21): 5, ESPN's box.
        # ``yds_penalty`` is still the text's own value here (attribution signs it by the fouling side later).
        # Read only where ``yds_penalty`` is negative (a signed "(-10 Yards)" or statYardage short of the gain), the
        # offense keeps the ball (the end yard line is in its frame) and the play stood. From 2021 only: ESPN's box
        # credited the full gain before (2014-20 sample: 0 won, 1 lost); 2021-24 rusher-games 20 won, 0 lost over two
        # disjoint samples, and 9 of 10 on a third. A defensive foul is enforced at the run's end. 2025+ text carries
        # the parenthetical. A spot more than 10 yards behind the line is not a run's (a score or a turnover the text
        # did not name: 401404045's 72-yard touchdown read -12), so the gain stands.
        spot = (pl.col("start.yardsToEndzone") - pl.col("end.yardsToEndzone") - pl.col("yds_penalty")).cast(
            pl.Int32, strict=False
        )
        by_yardline = (
            (pl.col("rush") == True)
            & credited.is_null()
            & pl.col("season").cast(pl.Int32, strict=False).is_between(2021, 2024)
            & (pl.col("yds_penalty") < 0)
            & (pl.col("penalty_declined") == False).fill_null(True)
            & (pl.col("penalty_offset") == False).fill_null(True)
            & (pl.col("penalty_no_play") == False).fill_null(True)
            & (pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
            & (pl.col("text").str.contains(_SPOT_NOT_REBUILT_RE) == False)
            & (spot < pl.col("yds_rushed"))
            & (spot >= -10)
        ).fill_null(False)
        yds_rushed = pl.when(by_yardline).then(spot).otherwise(yds_rushed)
    return play_df.with_columns(yds_rushed.cast(play_df.schema["yds_rushed"]).alias("yds_rushed"))


#: A catch's end ("for 44 yards to the OSU00") and the foul's enforcement spot ("10 yards from OSU42 to OSU32").
_CATCH_END_RE = r"for -?\d+ yards? to the (\w+?\d+)"
_ENFORCED_FROM_RE = r"yards? from (\w+?\d+) to "


#: ESPN's whole-snap ruling ("... PENALTY BAY Holding ... 10 yards from BAY39 to BAY29. NO PLAY"); a play it marks
#: "nullified by penalty" instead stands to the spot of the foul (:func:`_credit_rush_to_spot_of_foul`).
_NO_PLAY_TEXT = r"(?i)\bno play\b"


def _fumble_recovery_pick() -> pl.Expr:
    """A pass ESPN typed a fumble recovery whose text says it was intercepted (the returner fumbled).

    It is an interception and an attempt, never a completion: "C.Del Rio-Wilson pass intercepted by
    #30 D.Lunan ... fumbled by #30 D.Lunan" (401761640491). Returns a Boolean expression that is never
    null (``completion`` negates it).
    """
    return (
        pl.col("type.text").is_in(
            [
                "Fumble Recovery (Opponent)",
                "Fumble Recovery (Opponent) Touchdown",
                "Fumble Recovery (Own)",
                "Fumble Recovery (Own) Touchdown",
            ]
        )
        & (pl.col("pass") == True)
        & _ruling_text().str.contains("(?i)pass intercepted")
    ).fill_null(False)


def _erase_no_play_snap(play_df: pl.DataFrame) -> pl.DataFrame:
    """A snap ESPN ruled NO PLAY but typed as a play is no rush, completion or attempt, and gains nothing.

    ESPN types almost every such snap ``Penalty`` (788 of 795 in the fixtures), and those carry none of these flags.
    The rest keep their play type ("Pass Reception ... for 4 yards ... NO PLAY", 401756930; "Rush ... offsetting.
    NO PLAY", 401756930; an incompletion, 401831583; a fumbled catch, 401752753; a sack, 401754372), so the box
    counted a carry, a catch, a target or a sack that was erased. They take the ``Penalty``-typed convention: no
    rush, pass, completion, attempt, target, sack, fumble, kneel-down or scrimmage play, and no yards. A kneel the
    flag wiped out ("TEAM run quarterback kneel for loss of 3 yards ... Defensive Offside ... NO PLAY",
    400869478) was still a TEAM carry in the box, which counts every ``kneel_down`` row. The ruling is
    :func:`_ruling_head`: a review's account of a reversed call ("CALL OVERTURNED. (Original Play: ... NO PLAY",
    401754372) and the try ESPN appends to a touchdown carry NO PLAY markers that are not this snap's. The play's
    own gains stay in ``_yds_*_play`` for the penalty counterfactual.
    """
    if not {"text", "type.text"} <= set(play_df.columns):
        return play_df
    ruling = _ruling_head("scoringPlay" in play_df.columns)
    erased = ((pl.col("type.text") != "Penalty") & ruling.str.contains(_NO_PLAY_TEXT)).fill_null(False)
    flags = (
        "rush",
        "pass",
        "completion",
        "pass_attempt",
        "target",
        "sack",
        "sack_vec",
        "fumble_vec",
        "kneel_down",
        "scrimmage_play",
    )
    yards = ("yds_rushed", "yds_receiving", "yds_sacked")
    return play_df.with_columns(
        *(pl.when(erased).then(False).otherwise(pl.col(c)).alias(c) for c in flags if c in play_df.columns),
        *(
            pl.when(erased).then(None).otherwise(pl.col(c)).cast(play_df.schema[c]).alias(c)
            for c in yards
            if c in play_df.columns
        ),
    )


def _net_yards_of_penalty_typed_snap(play_df: pl.DataFrame) -> pl.DataFrame:
    """Give a run or pass ESPN typed "Penalty" the yards the ball moved, as ``statYardage`` has on a "Rush" row.

    ESPN adds the foul to the gain whichever way it went: a 2-yard run and a 10-yard hold is 12 (401762875), which read
    as a first down on 1st & 10. The yard lines have the -8. A play that ends with the other team's ball, or with no
    spot, takes its own credited yards.
    """
    need = {"statYardage", "yds_rushed", "yds_receiving", "start.pos_team.id", "end.pos_team.id", *_YARDLINE_SPOT_COLS}
    if not need <= set(play_df.columns):
        return play_df
    net = pl.when(pl.col("start.pos_team.id") == pl.col("end.pos_team.id")).then(
        pl.col("start.yardsToEndzone") - pl.col("end.yardsToEndzone")
    )
    own = pl.when(pl.col("rush") == True).then(pl.col("yds_rushed")).otherwise(pl.col("yds_receiving"))
    dtype = play_df.schema["statYardage"]
    return play_df.with_columns(
        statYardage=pl.when(_yardage.penalty_typed_carry_or_pass())
        .then(pl.coalesce(net.cast(dtype, strict=False), own.cast(dtype, strict=False), pl.col("statYardage")))
        .otherwise(pl.col("statYardage"))
    )


def _credit_to_spot_of_foul(play_df: pl.DataFrame) -> pl.DataFrame:
    """Official-scoring credit to the spot of a foul, as ESPN's box (and the NFL processor) credits it.

    Runs right after the yardage columns, so the rush metrics describe the credited run. The play's own gains are
    kept in ``_yds_rushed_play`` / ``_yds_receiving_play`` for the penalty counterfactual (``__process_epa``), which
    prices a flag as the play it took away; it drops them (the cleaning run drops them at its end).

    * A run: :func:`_credit_rush_to_spot_of_foul`.
    * A catch whose foul is enforced from a spot that is not the catch's end ("pass complete ... for 44 yards to the
      OSU00 TOUCHDOWN nullified by penalty ... 10 yards from OSU42 to OSU32", 401752946) takes ESPN's
      ``statYardage``, the gain to that spot. On 18 receiver-games with such a catch ESPN's box matched 3 before,
      15 after. Not a NO PLAY, and never more than the catch's gain.
    """
    have = set(play_df.columns)
    play_df = play_df.with_columns(
        _yds_rushed_play=pl.col("yds_rushed") if "yds_rushed" in have else pl.lit(None, dtype=pl.Int32),
        _yds_receiving_play=pl.col("yds_receiving") if "yds_receiving" in have else pl.lit(None, dtype=pl.Int32),
    )
    play_df = _erase_no_play_snap(play_df)
    play_df = _credit_rush_to_spot_of_foul(play_df)
    if not {"text", "completion", "yds_receiving", "statYardage"} <= have:
        return play_df
    text = pl.col("text").fill_null("")
    # midfield is one spot whichever team's code spells it ("UNH50" / "SYR50")
    end, frm = (text.str.extract(rx, 1).str.replace(r"^\D*50$", "50") for rx in (_CATCH_END_RE, _ENFORCED_FROM_RE))
    stat = pl.col("statYardage").cast(pl.Int32, strict=False)
    take = (
        (pl.col("completion") == True)
        # a fumbled catch: its statYardage carries the return (401864550, 20 -> -12)
        & ((pl.col("fumble_vec") == False) if "fumble_vec" in have else pl.lit(True))
        & text.str.contains("PENALTY")
        & (text.str.contains("NO PLAY") == False)
        & (end != frm)
        & (stat <= pl.col("yds_receiving"))
    ).fill_null(False)
    return play_df.with_columns(
        pl.when(take)
        .then(stat)
        .otherwise(pl.col("yds_receiving"))
        .cast(play_df.schema["yds_receiving"])
        .alias("yds_receiving")
    )


def _kick_went_out(kick: pl.Expr) -> pl.Expr:
    """The kick itself went out of bounds (``kickoff_oob`` / ``punt_oob``), not its returner and not a penalty's name.

    "out of bounds" after a return clause is the returner stepping out (161 of 1,529 kick rows in a 2004-24 sample
    say "return" first); "Blocking Out Of Bounds" / "Return From Out Of Bounds" are penalty names
    (``_KICK_OOB_PENALTY_NAMES_RE``). False, never null.
    """
    text = pl.col("text").fill_null("").str.replace_all(_KICK_OOB_PENALTY_NAMES_RE, "")
    return (
        text.str.contains("(?i)out-of-bounds|(?i)out of bounds")
        & kick
        & (text.str.contains(_RETURNER_STEPPED_OUT_RE) == False)
        & (_espn_text.has_jersey_return() == False)
    ).fill_null(False)


def _no_play_kick() -> pl.Expr:
    """A play ESPN ruled NO PLAY: the penalty says so, or the play's own text does when ESPN files the foul on the
    next row ("field goal attempt from 29 yards GOOD (...), NO PLAY" then "PENALTY WYO Offside ... NO PLAY",
    401760419)."""
    return (pl.col("penalty_no_play") == True).fill_null(False) | pl.col("text").str.contains(
        _PENALTY_NEGATED_TEXT
    ).fill_null(False)


def _fg_made() -> pl.Expr:
    """``fg_made``: ESPN typed the kick "Field Goal Good" and the ruling does not say it was blocked. ESPN types some
    blocks "Field Goal Good": "Will Oliver 29 yard field goal BLOCKED, Max Bergen for 75 yards, to the ..." (312810024).
    """
    return (pl.col("type.text") == "Field Goal Good") & (
        _ruling_text().str.contains(_FG_BLOCKED_TEXT).fill_null(False) == False
    )


def _with_fumbler_team(play_df: pl.DataFrame) -> pl.DataFrame:
    """Add ``__fumbler_team``, the side whose roster names the fumbler (``__attach_player_ids`` drops it)."""
    # a fumble after a kick or interception return is the returner's: "#8 B.White return 2 yards ... fumbled by
    # #8 B.White" is the receiving team's, and pos_team (ESPN files a kick's fumble under the kicking team) can
    # hold another B. White (40185684643) or none (401862790182, "#4 F.Mukuba")
    if {"pos_team", "def_pos_team", "text"} <= set(play_df.columns):
        returned = pl.col("text").str.extract(r"(?i)^(.*?)fumble", 1).str.contains(r"(?i)\breturn").fill_null(False)
        sides = [pl.col(c) for c in ("punt_return_team", "return_team") if c in play_df.columns]
        return play_df.with_columns(
            pl.when(returned)
            .then(pl.coalesce([*sides, pl.col("def_pos_team")]))
            .otherwise(pl.col("pos_team"))
            .alias("__fumbler_team")
        )
    if "pos_team" in play_df.columns:
        return play_df.with_columns(pl.col("pos_team").alias("__fumbler_team"))
    return play_df


def _try_evidence(plays: pl.DataFrame, summary: list[dict]) -> pl.Expr:
    """Evidence beyond the PAT label, which ESPN sometimes fills with Not Available."""
    evidence = pl.lit(False)
    for col in ("extra_point_result", "two_point_conv_result"):
        if col in plays.columns:
            evidence |= pl.col(col).is_not_null()
    if summary and "id" in plays.columns:
        # The drive text of 401524046103964401 mentions a fumble. Only the
        # matching scoring summary records the failed two-point attempt.
        attempts = [
            str(row["id"])
            for row in summary
            if row.get("id") is not None and re.search(_TRY_ATTEMPT_TEXT, row.get("text") or "")
        ]
        if attempts:
            evidence |= pl.col("id").cast(pl.String).is_in(attempts)
    if "text" in plays.columns:
        text = pl.col("text").cast(pl.String)
        evidence |= text.str.contains(_TRY_ATTEMPT_TEXT) | text.str.contains(_TRY_PAREN_RE)
    if {"homeScore", "awayScore", "start.homeScore", "start.awayScore"}.issubset(plays.columns):
        # A bundled seventh or eighth point also proves there was a try.
        home = pl.col("homeScore").cast(pl.Int64) - pl.col("start.homeScore").cast(pl.Int64)
        away = pl.col("awayScore").cast(pl.Int64) - pl.col("start.awayScore").cast(pl.Int64)
        evidence |= _td_by_start_team(plays).is_not_null() & (home + away).is_in([7, 8])
    return evidence.fill_null(False)


def _try_scorer(pat: pl.DataFrame) -> pl.Expr:
    """True for a start-team TD, false for its opponent, null for a standalone try."""
    side = _td_by_start_team(pat)
    if "type.text" in pat.columns:
        kind = pl.col("type.text").cast(pl.String)
        # Trust the final label only as a fallback. Both a mislabeled own recovery
        # (Troy 401761608) and a kicking-team recovery (UTSA 401862836) occur.
        defense = [t for t in defense_score_vec if t.endswith("Touchdown")]
        offense = [t for t in offense_score_vec if t.endswith("Touchdown")]
        label = pl.when(kind.is_in(defense)).then(False).when(kind.is_in(offense)).then(True)
        separate = kind.is_in([*_TRY_TYPES, "Safety"]).fill_null(False)
        # An explicit rush/pass TD identifies its scorer. Out-of-order feeds
        # sometimes attach the opponent's *next* score here (ECU 401301042).
        scrimmage_td = kind.is_in(["Passing Touchdown", "Pass Reception Touchdown", "Rushing Touchdown"])
        return pl.when(scrimmage_td).then(True).when(~separate).then(pl.coalesce(side, label))
    label = pl.lit(None, dtype=pl.Boolean)
    if {"pass_td", "rush_td", "offense_score_play"}.issubset(pat.columns):
        label = pl.when(
            (pl.col("pass_td").cast(pl.Boolean) | pl.col("rush_td").cast(pl.Boolean))
            & pl.col("offense_score_play").cast(pl.Boolean)
        ).then(True)
    if "defense_score_play" in pat.columns:
        label = pl.when(pl.col("defense_score_play").cast(pl.Boolean)).then(False).otherwise(label)
    return pl.coalesce(side, label)


def _scoring_team_frame(pat: pl.DataFrame, mask: pl.Expr) -> list[pl.Expr]:
    """Expressions moving the ``mask`` rows of a try frame to the scoring team's view.

    Used for tries after a defensive touchdown: the row's ``start.*`` state is the
    possessing (conceding) team's, so the margin is negated and gains the touchdown's
    6 points, the spread is negated, the timeouts swap, ``start.is_home`` flips, and
    the 2H-kickoff flag flips in the first half -- the same hand-off
    ``cfb_fourth_down._flip_team_state`` makes, without its down / distance / clock
    changes. Columns that are absent are left out.
    """
    cols = set(pat.columns)
    out: list[pl.Expr] = []

    if "pos_score_diff_start" in cols:
        out.append(
            pl.when(mask)
            .then(6 - pl.col("pos_score_diff_start"))
            .otherwise(pl.col("pos_score_diff_start"))
            .alias("pos_score_diff_start")
        )
    if "start.pos_team_spread" in cols:
        out.append(
            pl.when(mask)
            .then(-pl.col("start.pos_team_spread"))
            .otherwise(pl.col("start.pos_team_spread"))
            .alias("start.pos_team_spread")
        )
    if {"start.posTeamTimeouts", "start.defPosTeamTimeouts"}.issubset(cols):
        out.append(
            pl.when(mask)
            .then(pl.col("start.defPosTeamTimeouts"))
            .otherwise(pl.col("start.posTeamTimeouts"))
            .alias("start.posTeamTimeouts")
        )
        out.append(
            pl.when(mask)
            .then(pl.col("start.posTeamTimeouts"))
            .otherwise(pl.col("start.defPosTeamTimeouts"))
            .alias("start.defPosTeamTimeouts")
        )

    def toggled(c: str) -> pl.Expr:
        # booleans flip with ~, numeric 0/1 indicators with 1 - x; the dtype is kept
        return ~pl.col(c) if pat.schema[c] == pl.Boolean else (1 - pl.col(c)).cast(pat.schema[c])

    if "start.is_home" in cols:
        out.append(
            pl.when(mask).then(toggled("start.is_home")).otherwise(pl.col("start.is_home")).alias("start.is_home")
        )
    if "start.pos_team_receives_2H_kickoff" in cols:
        first_half = pl.col("period").cast(pl.Float64) <= 2 if "period" in cols else pl.lit(True)
        c = "start.pos_team_receives_2H_kickoff"
        out.append(pl.when(mask & first_half).then(toggled(c)).otherwise(pl.col(c)).alias(c))
    if "ot_second_possession" in cols:
        # The full game's OT order was computed before filtering the tries.
        # For a mislabeled own TD the scoring team is the other side of that order.
        c = "ot_second_possession"
        out.append(pl.when(mask).then(toggled(c)).otherwise(pl.col(c)).alias(c))
    return out


def _timeout_flags(init: _Mapping[str, object]) -> tuple[pl.Expr, pl.Expr]:
    """Resolve the team charged for each timeout, preserving ties and unknown teams."""
    home_match = _timeout_team_match_len(
        [init["homeTeamAbbrev"], init["homeTeamName"], init["homeTeamMascot"], init["homeTeamNameAlt"]]
    )
    away_match = _timeout_team_match_len(
        [init["awayTeamAbbrev"], init["awayTeamName"], init["awayTeamMascot"], init["awayTeamNameAlt"]]
    )
    _timeout_struct = pl.struct(
        _timeout_team_token().alias("_timeout_token"),
        *[f"{side}{part}" for side in ("homeTeam", "awayTeam") for part in ("Abbrev", "Name", "NameAlt", "Mascot")],
    )
    short_side = pl.when((pl.col("type.text") == "Timeout") & (home_match == 0) & (away_match == 0)).then(
        _timeout_struct.map_elements(_timeout_team_side, return_dtype=pl.Utf8)
    )
    # The initialism outranks a PARTIAL name match only ("SOUTHERN CAL" holds Cal's "cal" but
    # is USC's). A name part that covers the whole token is that team's timeout: "Timeout
    # OREGON ST" is Oregon State's own "Oregon St", although its initials are also Ohio
    # State's OSU (2018 401012682). Over 5,180 games 2004-2026 the initialism disagreed with
    # the literal match on 22 rows: 21 partial matches it corrects, 1 full match it broke.
    initials_side = pl.when(
        (pl.col("type.text") == "Timeout")
        & (pl.max_horizontal(home_match, away_match) < _timeout_team_token().str.len_chars())
    ).then(_timeout_struct.map_elements(_timeout_initials_side, return_dtype=pl.Utf8))
    return (
        # Charged to the team whose name part is the LONGER match, so "Timeout Indiana" is
        # Indiana's and not Notre Dame's ("nd"), "Timeout Iowa State" is not Iowa's. A tie
        # (two teams sharing a mascot) still charges both. A token no part matches goes to
        # the shortened-name resolver, which charges a strict winner or nobody. A token
        # whose initialism is exactly one team's abbreviation outranks both, unless a
        # name part covers the whole token.
        (
            (pl.col("type.text") == "Timeout")
            & pl.coalesce(
                initials_side == "home",
                ((home_match > 0) & (home_match >= away_match)) | (short_side == "home"),
            )
        )
        .fill_null(False)
        .alias("homeTimeoutCalled"),
        (
            (pl.col("type.text") == "Timeout")
            & pl.coalesce(
                initials_side == "away",
                ((away_match > 0) & (away_match >= home_match)) | (short_side == "away"),
            )
        )
        .fill_null(False)
        .alias("awayTimeoutCalled"),
    )


#: The player a rush, pass or sack sentence opens with, after the clock some feeds put first.
_SNAP_PLAYER_RE = re.compile(r"(?i)^(?:\(\d+:\d+\)\s*)?(\S.*?) (?:pass|run|rush|sacked|scrambles)\b")


def _box_sides(boxscore: object) -> tuple[dict[str, int], dict[str, int]]:
    """``({player's name: team id}, {team's name: team id})`` from the summary's player box.

    A name on both rosters says nothing about the side, and neither does a single word ("TEAM").
    """
    teams: dict[str, int] = {}
    sides: dict[str, set[int]] = {}
    for block in (boxscore.get("players") if isinstance(boxscore, dict) else None) or []:
        team = block.get("team") or {}
        if not str(team.get("id") or "").isdigit():
            continue
        teams[str(team.get("displayName"))] = int(team["id"])
        for category in block.get("statistics") or []:
            for row in category.get("athletes") or []:
                name = str((row.get("athlete") or {}).get("displayName") or "").casefold().strip()
                sides.setdefault(name, set()).add(int(team["id"]))
    return {name: min(ids) for name, ids in sides.items() if len(ids) == 1 and " " in name}, teams


def _misfiled_snaps(plays: pl.DataFrame, boxscore: object) -> dict[int, int]:
    """``{row: offense}`` for the snaps ESPN starts with the team that did not have the ball (NM-1041).

    Its box score says whose passer or rusher the sentence opens with. That alone is not enough: in
    252530099 the sentences name the wrong players. So the drive's team, or the snap on either side,
    has to say the same. Overtime rows are left out, because ESPN runs several plays into one of them.
    """
    sides, teams = _box_sides(boxscore)
    if not sides or "drive.team.displayName" not in plays.columns:
        return {}
    start = plays["start.team.id"].cast(pl.Int64, strict=False).to_list()
    found: dict[int, int] = {}
    rows = zip(plays["text"], plays["period.number"], plays["drive.team.displayName"])
    for i, (text, period, drive) in enumerate(rows):
        player = _SNAP_PLAYER_RE.match(text or "")
        side = sides.get(player[1].casefold()) if player and (period or 5) < 5 else None
        if side is None or start[i] is None or start[i] == side:
            continue
        around = {start[i - 1] if i else None, start[i + 1] if i + 1 < len(start) else None}
        if teams.get(str(drive)) == side or around == {side}:
            found[i] = side
    return found


def _is_snap(row: dict) -> bool:
    """A play from scrimmage: ESPN gives a timeout a down as well."""
    return row["start.down"] in (1, 2, 3, 4) and not re.search(r"(?i)\btime-?out\b", row["text"] or "")


def _refiled_snap(rows: list[dict], i: int, side: int, found: dict[int, int]) -> dict[str, int | None]:
    """The start and end of a snap that *side* took, from a row ESPN read from the other goal line.

    ``yardsToEndzone`` counts from the wrong goal, so it is turned round. Not so where ESPN had the
    wrong half of the field as well: just after the teams change ends, where turning it round makes
    the play a loss of over 20 yards ("Logan Thomas rush for a loss of 28 yards to the VTech 45"
    gained two), or where a play for no gain is over 20 yards from the ball. There the snap started
    where the one before left it. A distance of 0 is "goal to go" at the wrong goal. The first snap of a
    possession can keep the other team's down as well: it is 1st & 10 where the offense's next is a 1st or 2nd.
    """
    row = rows[i]
    period, down, distance = (row[c] for c in ("period.number", "start.down", "start.distance"))
    half = (period + 1) // 2
    before: dict = next(
        (r for r in reversed(rows[:i]) if _is_snap(r) and ((r["period.number"] or 0) + 1) // 2 == half),
        {},
    )
    # the next snap by the offense that took it, which may be misfiled as well
    j, after = next(((j, r) for j, r in enumerate(rows[i + 1 :], i + 1) if _is_snap(r)), (i, {}))
    taker = found.get(j, after["start.team.id"]) if after else None
    text = row["text"] or ""
    failed = down == 4 and not re.search(r"(?i)1st down|touchdown| td\b", text)
    lost = re.search(r"(?i)intercept", text) or (taker != side and (failed or re.search(r"(?i)fumbl", text)))
    spot, end = row["start.yardsToEndzone"], row["end.yardsToEndzone"]
    spot = None if spot is None else 100 - spot
    end = end if end is None or end < 0 else 100 - end  # -1 is a spot ESPN does not have
    out = {"end.team.id": row["end.team.id"], "end.yardsToEndzone": row["end.yardsToEndzone"]}
    if row["end.team.id"] == row["start.team.id"] and not lost:
        out = {"end.team.id": side, "end.yardsToEndzone": end}
    left = before.get("end.yardsToEndzone") if before.get("end.team.id") == side else None
    if spot is not None and left is not None and 0 < left < 100:
        stop = out["end.yardsToEndzone"] if out["end.team.id"] == side else None
        opening = period in (2, 4) and before["period.number"] < period
        strayed = stop is not None and (stop - spot > 20 or (stop == spot and abs(spot - left) > 20))
        if opening or strayed:
            if stop == spot:
                out["end.yardsToEndzone"] = left  # an incompletion ends where it started
            spot = left
    took_over = bool(before) and before["start.team.id"] != side
    if took_over and taker == side and after["start.down"] < 3 and down != 1:
        down, distance = 1, 0
    if distance == 0 and down is not None and spot is not None:
        needed, start = before.get("start.distance"), before.get("start.yardsToEndzone")
        rest = 10
        same = before.get("start.team.id") == side and before["start.down"] == down - 1
        if same and needed is not None and start is not None and left is not None:
            rest = needed - (start - left)
        distance = min(rest if rest > 0 else 10, spot)
    return out | {"start.team.id": side, "start.yardsToEndzone": spot, "start.down": down, "start.distance": distance}


def _restore_snap_side(plays: pl.DataFrame, boxscore: object) -> pl.DataFrame:
    """Give a misfiled snap back to its offense, with its spots read from that team's side."""
    found = _misfiled_snaps(plays, boxscore)
    if not found:
        return plays
    fields = ["start.team.id", "start.yardsToEndzone", "start.down", "start.distance"]
    fields += ["end.team.id", "end.yardsToEndzone"]
    rows = plays.select("text", "period.number", *(pl.col(c).cast(pl.Int64, strict=False) for c in fields)).to_dicts()
    for i, side in found.items():  # in order: a run of misfiled snaps reads the ones already put right
        rows[i] |= _refiled_snap(rows, i, side, found)
    fixed = pl.from_dicts([{c: r[c] for c in fields} for r in rows], schema=dict.fromkeys(fields, pl.Int64))
    hit = pl.int_range(pl.len()).is_in(list(found))
    return plays.with_columns(
        pl.when(hit).then(fixed[c].cast(plays.schema[c])).otherwise(pl.col(c)).alias(c) for c in fields
    )


def _repair_play_teams(plays: pl.DataFrame, try_team: pl.Expr) -> pl.DataFrame:
    """Record absent end states before filling team IDs and correcting the scoring snap."""
    return (
        plays
        # read before the fill below can copy a neighbor's team onto an overtime try filed with none
        .with_columns(try_team.alias("_ot_try_team"))
        .with_columns(
            pl.col("start.team.id").fill_null(strategy="forward").fill_null(strategy="backward").cast(pl.Int32),
        )
        # B3 (0.36-live 1bb28fe): capture the end-state-missing flag BEFORE filling,
        # then fill end.team.id from the NEXT play's start team (the team that took
        # over) before falling back to the current play's start team. ESPN drops the
        # end-state on some short-yardage / penalty plays; the bare current-play
        # fallback mis-attributes possession after a turnover/score, whereas the next
        # play's start team is the correct post-play possessor.
        .with_columns(
            # B13: a second shape of missing end state. Besides the null team and
            # the -1 sentinel, the 2025 vendor template ships an ALL-ZERO end --
            # yardLine 0, yardsToEndzone 0, down 0, distance 0, team present -- on
            # ordinary scrimmage plays: "R.Sharpe rush left for 41 yards gain to
            # the MSU20, 1ST DOWN". Nothing flagged it, the <= 0 clamp read the 0
            # as the goal line and stored 99, and a 41-yard run scored -2.52 EPA.
            # Published rows ending at 99 with down 0 that are not a score, a
            # turnover or an end of half: 88 in 2022, 6 in 2024, 103 in 2025,
            # averaging -1.6 to -3.9 EPA. Down 0 AND distance 0 never describe a
            # real snap's end; a score, a turnover and a kick each leave a real
            # state behind, and are excluded besides. Flagging it here lets part
            # (b) backfill from the next play like any other missing end.
            end_state_missing=pl.col("end.team.id").is_null()
            | (
                (pl.col("end.down") == 0)
                .and_(pl.col("end.distance") == 0)
                .and_(pl.col("end.yardLine") == 0)
                .and_(pl.col("end.yardsToEndzone") == 0)
                .and_(pl.col("scoringPlay") == False)
                # end.team.id is still a string here; start.team.id is not
                .and_(pl.col("end.team.id").cast(pl.Utf8) == pl.col("start.team.id").cast(pl.Utf8))
                .and_(
                    pl.col("type.text").str.contains(r"(?i)kickoff|punt|field goal|timeout|end period|end of") == False
                )
            ),
            # EX-3.4-c: ESPN's degenerate end block, read before the repairs below rewrite
            # end.yardsToEndzone (a declined penalty's start spot, part (b)'s backfill).
            # An end yard line off the field is degenerate too: a snap with an enforced
            # flag can carry end.yardLine 101 ("4th & 24 at AUB -1"), which the -1 fallback
            # below turns into 99 to go (401856886's 0-yard rush plus a 13-yard personal
            # foul to the AU 11: EPA -7.02, where the next snap, 1st & 10 at the 11, gives
            # +1.7). 13 rows in 2025, 3 of them a snap the same team follows.
            _end_degenerate=(
                (pl.col("end.down") == 0)
                .and_(pl.col("end.yardLine") == 0)
                .and_(pl.col("end.yardsToEndzone") == 0)
                .or_((pl.col("end.yardLine") < 0).or_(pl.col("end.yardLine") > 100))
            ).fill_null(False),
        )
        .with_columns(
            pl.col("end.team.id")
            .fill_null(value=pl.col("start.team.id").shift(-1))
            .fill_null(value=pl.col("start.team.id"))
            .cast(pl.Int32),
        )
        .with_columns(
            [
                # ESPN's end.team on a scoring play is the scorer (it agrees with scoringPlays[]
                # on every touchdown 2004-26). A row whose text is the offense's own touchdown
                # -- a rush or a pass, no turnover, return or kick in it -- but whose start.team
                # is the other side names the wrong team at the snap (243110264 "Shelton Sampson
                # (UW) rushed left side for a 5 yard touchdown." started as Notre Dame's;
                # 322590228 Tajh Boyd's pass started as Florida State's). Left alone, the
                # touchdown's seven points and the drive's EPA land on the team that gave them
                # up. The snap is the scorer's.
                pl.when(
                    (pl.col("scoringPlay") == True)  # noqa: E712
                    & (pl.col("start.team.id").cast(pl.Int64) != pl.col("end.team.id").cast(pl.Int64))
                    & pl.col("text").str.contains(r"(?i)touchdown|\btd\b")
                    & pl.col("text").str.contains(r"(?i)\brush|\bran\b|\brun\b|pass complete|\bpass\b.*\bto\b")
                    & ~pl.col("text").str.contains(
                        r"(?i)intercept|fumbl|\breturn|\bpunt|kick|block|safety|conversion|lateral|no play|nullified"
                    )
                    & ~pl.col("type.text").str.contains(r"(?i)kickoff|punt|field goal|interception|fumble|return")
                )
                .then(pl.col("end.team.id").cast(pl.Int64))
                .when(_own_fumble_touchdown_misfiled())
                .then(pl.col("end.team.id").cast(pl.Int64))
                .otherwise(pl.col("start.team.id").cast(pl.Int64))
                .alias("start.team.id"),
                # retyped by __add_new_play_types, which drops the column
                _own_fumble_touchdown_misfiled().alias("_own_fumble_td"),
            ]
        )
    )


def _timeout_start_state(play_df: pl.DataFrame) -> pl.DataFrame:
    # ACC-0348 (R905-4): a Timeout row is the state between two snaps, but ESPN files the caller's stale
    # start on it (401864518 "Timeout UNLV": 1st & 10 at the 66 after NDSU's 2nd & 7 at the 31). Once
    # R834-13 made such a row the offense's, the stale down read as a skip inside the drive (down_skips
    # 2026: 353 rows in a 120-game sample, 16 after). When the next real snap (in the final order: tries
    # and late inserts are placed by now) is the same team's in the same half, the row takes its start,
    # which wp_before also reads.
    return play_df.with_columns(
        pl.when(
            (pl.col("type.text") == "Timeout")
            & (_next_real_play("start.pos_team.id") == pl.col("start.pos_team.id"))
            & _next_real_play("start.down").is_between(1, 4)
            & (_next_real_play("type.text").str.contains(_NOT_A_SNAP_RE) == False)  # noqa: E712
            & _in_same_half(_next_real_play)
        )
        .then(_next_real_play(c))
        .otherwise(pl.col(c))
        .alias(c)
        for c in _TIMEOUT_START_STATE
    )


def _stable_play_metadata(plays: pl.DataFrame) -> pl.DataFrame:
    """Keep optional ESPN metadata nullable instead of changing the schema from game to game."""
    if "mediaId" not in plays.columns:
        plays = plays.with_columns(pl.lit(None, dtype=pl.String).alias("mediaId"))
    participants = plays.schema.get("teamParticipants")
    if isinstance(participants, pl.List) and isinstance(participants.inner, pl.Struct):
        # Preserve any additional provider fields. Older seasons omit type,
        # and ESPN supplies timeout only on some games with a charged timeout.
        fields = {field.name: field.dtype for field in participants.inner.fields}
        fields.setdefault("type", pl.String)
        # A timeout can precede the first typed participant. Always put it last.
        fields["timeout"] = fields.pop("timeout", pl.Boolean)
        plays = plays.with_columns(pl.col("teamParticipants").cast(pl.List(pl.Struct(fields)), strict=False))
    return plays


def _opening_ot_offense() -> pl.Expr:
    """An opening overtime timeout belongs to the first offense, even if the defense called it.

    ESPN files 401677087's three leading timeouts under San José State. There is no prior
    snap to bracket them. Stop at the first snap even when its team is unknown, and never
    borrow the next period's offense if a possession is missing.
    """
    period = pl.col("period.number")
    snap = ((period >= 5) & ~pl.col("type.text").is_in(_OT_NOT_A_SNAP)).fill_null(False)
    first = pl.col("start.pos_team.id").filter(snap & (period == 5)).first()
    return pl.when((pl.col("type.text") == "Timeout") & (period == 5) & (snap.cast(pl.Int64).cum_sum() == 0)).then(
        first
    )


def _resolve_play_teams(plays: pl.DataFrame, init: dict, scoring_plays: list[dict] | None) -> pl.DataFrame:
    """Assign the offense and defense before counting timeouts in play order."""
    return (
        _repair_play_teams(plays, _ot_try_team(scoring_plays, init, plays.columns))
        .with_columns(
            pl.col("start.team.id").cast(pl.Int32),
            pl.col("end.team.id").cast(pl.Int32),
            pl.col("homeTeamId").cast(pl.Int32),
            pl.col("awayTeamId").cast(pl.Int32),
            pl.when(pl.col("type.text").is_in(kickoff_vec).and_(pl.col("start.team.id") == init["homeTeamId"]))
            .then(pl.col("awayTeamId"))
            .when(pl.col("type.text").is_in(kickoff_vec).and_(pl.col("start.team.id") == init["awayTeamId"]))
            .then(pl.col("homeTeamId"))
            .otherwise(pl.col("start.team.id"))
            .alias("start.pos_team.id"),
        )
        .with_columns(
            # R834-13 (owner ruling 2026-10-18; nflfastR's posteam on a timeout row): ESPN
            # files a Timeout row under the team that CALLED it, so a defensive timeout
            # read as the defense's possession while its EP (inherited from the play
            # before, EX-3.4-b) is the offense's, and wp_before added the caller's score
            # margin to the offense's EP (401864518 "Timeout UNLV" during NDSU's drive:
            # 0.76 for UNLV where the plays around it give UNLV 0.75 to 0.81, but from
            # NDSU's EP). When the real plays before and after it, in the same half,
            # belong to one team, the timeout row is that team's possession.
            pl.when(
                (pl.col("type.text") == "Timeout")
                & (_prev_real_play("start.pos_team.id") == _next_real_play("start.pos_team.id"))
                & _in_same_half(_prev_real_play)
                & _in_same_half(_next_real_play)
            )
            .then(_next_real_play("start.pos_team.id"))
            .otherwise(pl.col("start.pos_team.id"))
            .alias("start.pos_team.id"),
        )
        .with_columns(
            # ACC-0203: a shootout period is one attempt each, but ESPN can file both under one team
            # (401282146 3OT: Auburn's T.J. Finley under Alabama; 5 of 15 two-attempt periods 2019-26).
            # The score says who made an attempt and so who took the other (_shootout_attempt_team);
            # the shootout WP then reads each team's own margin instead of flipping.
            _shootout_attempt().alias("_so_attempt"),
        )
        .with_columns(
            pl.coalesce(
                [
                    pl.col("_ot_try_team"),
                    _shootout_attempt_team(pl.col("_so_attempt")),
                    pl.col("start.pos_team.id"),
                ]
            ).alias("start.pos_team.id"),
        )
        .drop("_so_attempt", "_ot_try_team")
        .with_columns(
            # Leave start.team.id and the caller in the text intact for timeout accounting.
            pl.coalesce(_opening_ot_offense(), pl.col("start.pos_team.id")).alias("start.pos_team.id"),
            pl.coalesce(_opening_ot_offense().cast(pl.Int32), pl.col("end.team.id")).alias("_ot_end"),
        )
        .with_columns(
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(init["awayTeamId"])
            .otherwise(init["homeTeamId"])
            .alias("start.def_pos_team.id"),
            pl.when(pl.col("_ot_end") == init["homeTeamId"])
            .then(init["awayTeamId"])
            .otherwise(init["homeTeamId"])
            .alias("end.def_pos_team.id"),
            pl.col("_ot_end").alias("end.pos_team.id"),
        )
        .drop("_ot_end")
        .with_columns(
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(pl.col("homeTeamName"))
            .otherwise(pl.col("awayTeamName"))
            .alias("start.pos_team.name"),
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(pl.col("awayTeamName"))
            .otherwise(pl.col("homeTeamName"))
            .alias("start.def_pos_team.name"),
            pl.when(pl.col("end.pos_team.id") == init["homeTeamId"])
            .then(pl.col("homeTeamName"))
            .otherwise(pl.col("awayTeamName"))
            .alias("end.pos_team.name"),
            pl.when(pl.col("end.pos_team.id") == init["homeTeamId"])
            .then(pl.col("awayTeamName"))
            .otherwise(pl.col("homeTeamName"))
            .alias("end.def_pos_team.name"),
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(True)
            .otherwise(False)
            .alias("start.is_home"),
            pl.when(pl.col("end.pos_team.id") == init["homeTeamId"]).then(True).otherwise(False).alias("end.is_home"),
            *_timeout_flags(init),
        )
    )


def _repair_ep_end(play_df: pl.DataFrame) -> pl.DataFrame:
    """Repair terminal and retained-fumble states before clamping field position."""
    half_ended = (pl.col("end_of_half") == True).and_(pl.col("period") < 5)
    return (
        play_df.with_columns(
            pl.when(pl.col("end.TimeSecsRem") <= 0)
            .then(0)
            .otherwise(pl.col("end.TimeSecsRem"))
            .alias("end.TimeSecsRem"),
        )
        .with_columns(
            # The half is over after the play: score its end as a dead possession at 0:00
            # (the WP end state; EP_end is 0, below). The end clock alone also caught a play
            # whose NEXT snap is at 0:00 -- an untimed down, or the half's last snap -- and
            # moved its end to the 1: 400547699's rush to the 5 with 0:30 left read EP_end
            # 0.24 where the 0:00 snap there reads 1.93.
            pl.when(half_ended).then(99).otherwise(pl.col("end.yardsToEndzone")).alias("end.yardsToEndzone"),
            *[
                pl.when(half_ended).then(down == 1).otherwise(pl.col(f"down_{down}_end")).alias(f"down_{down}_end")
                for down in (1, 2, 3, 4)
            ],
        )
        .with_columns(
            # B2 (0.36-live): errored-format punt end-state. When a punt changed
            # possession, ESPN's end.yardsToEndzone is frequently wrong; substitute
            # the NEXT play's start yardline (the receiving team's actual field
            # position, same possessing-team perspective). Guarded off OOB punts
            # (ESPN yardline already correct) and penalty plays; the punt_tb
            # override below still wins for touchbacks. ``text`` (raw) carries the
            # leading "(MM:SS)" clock that marks the modern feed format.
            pl.when(
                (pl.col("punt") == True)
                .and_(pl.col("text").str.contains(r"^\(\d{1,2}:\d{2}\) "))
                .and_(pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
                .and_(pl.col("punt_oob") == False)
                .and_(pl.col("penalty_in_text") == False),
            )
            .then(pl.col("start.yardsToEndzone").shift(-1))
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
        .with_columns(
            # supp-002: ESPN ships some non-scoring fumble plays with an end block at yardLine 0
            # and yardsToEndzone 0, which no play that kept the ball can end at; the <= 0 clamp
            # below read it as the own 1 (401856682's Q4 Fumble Recovery (Own): EPA -5.91,
            # where the next snap, 3rd & 1 at the 1, gives -0.41 and Yahoo/CBS -0.39). When the
            # ball was kept (change_of_pos_team, right at the source since EX-3.4-b; owner ruling
            # R834-7: possession, not the fumble attribution, which called 401856674165, the
            # retained-fumble companion row of 401856674175, lost until EX-3.4-d) and the same team snaps next,
            # that snap's start IS this play's end (yardLine and yard too). The same-team check is
            # a defense if change_of_pos_team is wrong at source; no corpus row decides it today
            # (registry: retired cfb-supp002-no-same-team-check). The next snap must be in the same
            # period or the same half of regulation, both rows in regulation (_in_same_half, R905-2,
            # WB-cfb-4: an overtime period hands the ball back to the team that just had it; it moves 0 rows
            # over the 573 cfb-raw OT games with a Q3/Q4 fumble, the only games it can reach). Fumble plays only: the same end block on other play types is
            # EX-3.4-c. Reach over all 20,719 cfb-raw games: 20 rows in 18 games. ESPN's fumble type
            # counts too: on 401856814559 ("Fumble", the review's reason; the fumble was reversed)
            # fumble_vec reads the ruling and is false, but the end block is still the fumble record's.
            _supp_002=(pl.col("end.yardLine") == 0)
            .and_(pl.col("end.yardsToEndzone") == 0)
            .and_((pl.col("fumble_vec") == True) | pl.col("type.text").str.contains("(?i)fumble"))
            .and_(_SCORED_OR_TWO_POINT_RUSH.not_())
            .and_(pl.col("change_of_pos_team") == False)
            .and_(_next_real_play("start.pos_team.id") == pl.col("start.pos_team.id"))
            .and_(_in_same_half(_next_real_play))
            .fill_null(False),
        )
        .with_columns(
            *[
                pl.when(pl.col("_supp_002"))
                .then(_next_real_play(f"start.{c}"))
                .otherwise(pl.col(f"end.{c}"))
                .alias(f"end.{c}")
                for c in ("down", "distance", "yardsToEndzone", "yardLine", "yard")
            ],
        )
        .with_columns(
            *[
                pl.when(pl.col("_supp_002"))
                .then(pl.col("end.down") == d)
                .otherwise(pl.col(f"down_{d}_end"))
                .alias(f"down_{d}_end")
                for d in (1, 2, 3, 4)
            ],
        )
        .drop("_supp_002")
    )


def _normalize_ep_end(play_df: pl.DataFrame) -> pl.DataFrame:
    """Apply model field limits, kickoff enforcement and punt touchbacks in that order."""
    return (
        play_df.with_columns(
            pl.when(pl.col("end.yardsToEndzone") >= 100)
            .then(99)
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
        .with_columns(
            pl.when(pl.col("end.yardsToEndzone") <= 0)
            .then(99)
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
        .with_columns(
            # B5: the flagged penalty's END state is also a touchback (the ensuing
            # kickoff), alongside the existing kickoff_tb handling.
            # A flag enforced after the touchback or fair catch moves the ball off the 25 to the text's
            # last spot, always the receiver's side (a foul moves it at most 15 yards from the 25):
            # 401767513676 "fair catch ... at YSU04 PENALTY NDSU Offside 5 yards from YSU25 to YSU30"
            # snaps at 70, not 75.
            pl.when(
                (pl.col("kickoff_tb") == True)
                .and_(pl.col("text").str.contains(_KICK_PENALTY_ENFORCED_RE))
                .and_(pl.col("text").str.contains(r"(?i)\bno play\b") == False)  # noqa: E712  (a re-kick)
                .and_(_last_spot_number().is_not_null()),
            )
            .then(100 - _last_spot_number())
            .when((pl.col("kickoff_tb") == True).or_(pl.col("penalty_assessed_on_kickoff") == True))
            .then(cfb_touchback_yardline_expr(pl.col("season")))
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
            pl.when((pl.col("kickoff_tb") == True).or_(pl.col("penalty_assessed_on_kickoff") == True))
            .then(1)
            .otherwise(pl.col("end.down"))
            .alias("end.down"),
            pl.when((pl.col("kickoff_tb") == True).or_(pl.col("penalty_assessed_on_kickoff") == True))
            .then(10)
            # a fair catch beyond the 25 is not a touchback but is still 1st & 10 at the spot;
            # ESPN files an onside one as 1st & 6 (401762499271) and a 2014 one as 1st & 0
            .when(pl.col("kickoff_fair_catch") == True)
            .then(pl.min_horizontal(pl.lit(10), pl.col("end.yardsToEndzone")))
            .otherwise(pl.col("end.distance"))
            .alias("end.distance"),
        )
        .with_columns(
            # B5: complete the END-state touchback for the flagged penalty by
            # resetting the EP model's *feature* columns (``down_*_end``,
            # ``pos_score_diff_end``) -- not just the display ``end.down`` above.
            # 0.36-live set only ``end.down``, which the EP model never reads, so a
            # penalty flagged on a 3rd-down play kept a 3rd-down end-state and
            # manufactured a phantom EPA; resetting the feature booleans makes
            # EP_end match EP_start (a true touchback -> EPA ~ 0). Flag-only: the
            # parity-validated kickoff_tb path is left untouched.
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(True)
            .otherwise(pl.col("down_1_end"))
            .alias("down_1_end"),
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(False)
            .otherwise(pl.col("down_2_end"))
            .alias("down_2_end"),
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(False)
            .otherwise(pl.col("down_3_end"))
            .alias("down_3_end"),
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(False)
            .otherwise(pl.col("down_4_end"))
            .alias("down_4_end"),
        )
        .with_columns(
            # B5: neutralize the spurious score-diff change ESPN attributes to the
            # penalty play. ``pos_score_diff_end`` is the EP end-state feature and
            # ``end.pos_score_diff`` the WP end-state feature (``wp_end_columns``);
            # set both to the start value so neither model sees a phantom scoring
            # swing on the penalty play.
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(pl.col("pos_score_diff_start"))
            .otherwise(pl.col("pos_score_diff_end"))
            .alias("pos_score_diff_end"),
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(pl.col("start.pos_score_diff"))
            .otherwise(pl.col("end.pos_score_diff"))
            .alias("end.pos_score_diff"),
        )
        .with_columns(
            pl.when(pl.col("punt_tb") == True).then(1).otherwise(pl.col("end.down")).alias("end.down"),
            pl.when(pl.col("punt_tb") == True).then(10).otherwise(pl.col("end.distance")).alias("end.distance"),
            pl.when(pl.col("punt_tb") == True)
            .then(80)
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
    )


def _attach_ep(
    play_df: pl.DataFrame, *, touchback: np.ndarray, start: np.ndarray, end: np.ndarray, penalty: np.ndarray
) -> pl.DataFrame:
    """Overlay OT drive values and discard temporary no-flag inputs after scoring."""
    # Overtime has no clock, so the EP model reads every overtime snap as the last of a half (about 1.6
    # at 1st and 10 from the 25, where the possession is worth 4.67). The overtime drive model values it
    # instead (cfb_wp_overtime.ot_drive_ep), at the start state and at the end state, which is the next
    # snap's for a play the offense keeps; the scoring and turnover rows below take their points or 0, and
    # the tries keep their 0.92, as in regulation. The penalty counterfactual is valued the same way, so
    # EPA_penalty_direct compares like with like. A two-point shootout period and a row with no yards to
    # goal (the drive model returns NaN) keep the EP model.
    EP_start, EP_end, EP_penalty_cf = (
        _ot_drive_ep_on(play_df, state, ep)
        for state, ep in (
            (("start.yardsToEndzone", "start.down", "start.distance"), start),
            (("end.yardsToEndzone", "end.down", "end.distance"), end),
            (("_cf_y2ez", "_cf_down", "_cf_distance"), penalty),
        )
    )

    return play_df.with_columns(
        EP_start_touchback=pl.lit(touchback),
        EP_start=pl.lit(EP_start),
        EP_end=pl.lit(EP_end),
        EP_penalty_cf=pl.when(pl.col("_cf_ok") == True).then(pl.lit(EP_penalty_cf)).otherwise(None),
        penalty_cf_yardsToEndzone=pl.when(pl.col("_cf_ok") == True)
        .then(pl.col("_cf_y2ez").cast(pl.Int32))
        .otherwise(None),
    ).drop(
        [
            "_cf_play_yards",
            "_cf_converted",
            "_cf_y2ez",
            "_cf_ok",
            "_cf_down",
            "_cf_distance",
            "_yds_rushed_play",
            "_yds_receiving_play",
        ],
        strict=False,
    )


def _two_minute_timeout(season: int) -> pl.Expr:
    """The row of each second and fourth quarter that is the automatic two-minute timeout, from 2024.

    ESPN logs it as "Timeout <team>", nearly always under the home team (2024 and 2025) or either one (2026).
    It stops the clock at the first dead ball at or under 2:00, so it is the quarter's first timeout from 2:00
    down to 1:50, unless an earlier play already ended inside that window. Include unnamed timeout rows:
    401756930's blank timeout at 2:00 must not erase Baylor's actual timeout at 1:51.
    """
    if season < TWO_MINUTE_TIMEOUT_FROM:
        return pl.lit(False)
    clock = pl.col("clock.displayValue").str.extract_groups(r"^(\d+):(\d+)")
    left = clock.struct[0].cast(pl.Int64) * 60 + clock.struct[1].cast(pl.Int64)
    named = pl.col("text").str.contains(r"(?i)^two[- ]minute timeout")  # ten rows of 2024, no team in them
    near = (pl.col("period.number").is_in([2, 4]) & left.is_between(110, 120)).fill_null(False)
    at = pl.when(near).then(left)
    first = ((pl.col("type.text") == "Timeout") | named) & (at == at.max().over("period.number"))
    # When the feed omits the break, a snap explicitly starting at or below two
    # minutes proves it already happened. The play's end clock alone cannot:
    # the same 1:55 may also be a play from 2:03 crossing the threshold.
    late_snap = pl.col("text").str.contains(r"^\(0?(?:1:[0-5]\d|2:00)\)").fill_null(False)
    # A later snap may be filed between the matching play and timeout (401856742).
    prior = pl.when(late_snap).then(at).cum_max().forward_fill().shift(1).over("period.number")
    past_break = ((left < 120) & (prior == at)).fill_null(False)
    return (first & ~past_break & (first.cast(pl.Int64).cum_sum().over("period.number") == 1)).fill_null(False)


def _media_timeout(plays: pl.DataFrame, season: int) -> pl.Expr:
    """The rows that are a television break ESPN logs as "Timeout <team>", from 2023.

    From 2023 ESPN files the breaks under a team, through 2024 nearly always the home one: 451 of 946 games of 2024
    give a team more than three in a half. A break falls between two drives, where a team hardly ever stops the clock.
    Against Fox's numbered timeouts ("Timeout #2 by OSU") in 3,003 games, 2% to 5% of the home team's rows between
    drives were real, and of the visitors' 76% in 2023, 45% in 2024, 11% in 2025 and 5% in 2026. So the visitors' rows
    are left out from ``VENDOR_FEED_FROM`` only. In the last two minutes of a half teams do stop the clock around a
    change of possession, so there a row between drives counts. A row without a down is a break wherever it stands:
    of 337 in 500 games 16 were real, 4 of them among the 20 in the last two minutes.
    """
    if season < MEDIA_TIMEOUT_FROM or "drive.id" not in plays.columns:
        return pl.lit(False)
    kind = pl.col("type.text")
    live = kind.is_not_null() & ~kind.is_in(["Timeout", "Penalty", ""])
    drive = pl.when(live).then(pl.col("drive.id").cast(pl.Utf8))
    clock = pl.col("clock.displayValue").str.extract_groups(r"^(\d+):(\d+)")
    left = clock.struct[0].cast(pl.Int64) * 60 + clock.struct[1].cast(pl.Int64)
    closing = pl.col("period.number").is_in([2, 4]) & (left <= 120)
    # the newest row of a live game has no next drive yet: it counts until one starts
    between = drive.forward_fill() != drive.backward_fill()
    no_down = pl.col("start.down") <= 0
    breaks_side = pl.lit(True) if season >= VENDOR_FEED_FROM else pl.col("homeTimeoutCalled")
    return (
        (kind == "Timeout")
        & breaks_side
        & (pl.col("period.number") <= 4)
        & (no_down | (between & ~closing)).fill_null(False)
    ).fill_null(False)


def _team_timeout_windows(
    plays: pl.DataFrame, season: int, init: dict, espn_feed: bool = True
) -> tuple[pl.DataFrame, dict]:
    """Charge timeouts by team in game order. Keep all rows and their order, including repeated descriptions.

    ``espn_feed``: ESPN's own summary, the one feed that names a team on a television break. CBS, Yahoo, Fox and the
    NCAA keep the breaks apart, so there every "Timeout <team>" row is a timeout and counts where it stands.
    """
    count_order = _timeout_count_order(plays) if espn_feed else list(range(plays.height))
    plays = plays[count_order]
    # Timeouts remaining. The text does not say which "Timeout <team>" rows were charged: media and
    # injury stoppages are logged the same way. ``_media_timeout`` leaves out the breaks between drives, and
    # the count stays bounded: an adjacent repeat of the same row is one timeout, each half
    # allots 3 and each overtime window 1, and the count never goes below 0. NCAA Rule 3-1-3-h:
    # one timeout per overtime period through 2024; from 2025 (rules change of 2025-04-16) one for
    # the first, one for the second, and one from the third overtime until the game ends.
    period = pl.col("period.number")
    ot_period = _overtime_period(plays.columns)
    shared_from_season, shared_from_period = OT_SHARED_TIMEOUT_FROM
    ot_window = pl.min_horizontal(ot_period, pl.lit(shared_from_period)) if season >= shared_from_season else ot_period
    window = pl.when(period <= 2).then(1).when(period <= 4).then(2).otherwise(ot_window)
    allotted = pl.when(period <= 4).then(3).otherwise(1)
    automatic = _two_minute_timeout(season)
    # the other feeds' break rows name no team, and a team can call time beside one (CBS 401752706: UTEP at 2:00)
    uncharged = automatic | _media_timeout(plays, season) if espn_feed else pl.lit(False)
    repeated = (pl.col("text") == pl.col("text").shift(1)).fill_null(False)
    if season >= TWO_MINUTE_TIMEOUT_FROM and "wallclock" in plays.columns:
        # ESPN can name the same team on the media break and its subsequent timeout.
        # Require at least two real minutes between records (Florida 401856759,
        # UAB 401862776). Short, missing and reversed timestamps remain duplicates.
        wall = pl.col("wallclock").cast(pl.Utf8).str.to_datetime("%Y-%m-%dT%H:%M:%S%.f%#z", strict=False)
        separate = (wall.diff().dt.total_seconds() >= 120) & (period == period.shift(1))
        repeated = repeated & ~(automatic.shift(1) & separate).fill_null(False)
    repeat = pl.col("_repeat_timeout")
    plays = plays.with_columns(
        repeated.alias("_repeat_timeout"),
        (pl.col("homeTimeoutCalled") & (uncharged == False)).alias("homeTimeoutCalled"),
        (pl.col("awayTimeoutCalled") & (uncharged == False)).alias("awayTimeoutCalled"),
    )
    home_used = ((pl.col("homeTimeoutCalled") == True) & (repeat == False)).cast(pl.Int64)
    away_used = ((pl.col("awayTimeoutCalled") == True) & (repeat == False)).cast(pl.Int64)
    # The payload's per-team lists hold exactly the rows that decremented a count: "1" / "2" the
    # halves, "OT<n>" an overtime period.
    window_key = pl.when(period <= 4).then(window.cast(pl.Utf8)).otherwise(pl.format("OT{}", ot_period - 4))
    charged = plays.select(
        "id",
        window_key.alias("window"),
        ((home_used == 1) & (home_used.cum_sum().over(window) <= allotted)).alias("home"),
        ((away_used == 1) & (away_used.cum_sum().over(window) <= allotted)).alias("away"),
    )
    timeouts = {}
    for side in ("home", "away"):
        by_window = charged.filter(pl.col(side)).group_by("window", maintain_order=True).agg(pl.col("id"))
        timeouts[init[f"{side}TeamId"]] = {"1": [], "2": [], **dict(by_window.iter_rows())}

    timed = plays.with_columns(
        (allotted - home_used.cum_sum().over(window)).clip(lower_bound=0).alias("end.homeTeamTimeouts"),
        (allotted - away_used.cum_sum().over(window)).clip(lower_bound=0).alias("end.awayTeamTimeouts"),
        (allotted - (home_used.cum_sum() - home_used).over(window)).clip(lower_bound=0).alias("start.homeTeamTimeouts"),
        (allotted - (away_used.cum_sum() - away_used).over(window)).clip(lower_bound=0).alias("start.awayTeamTimeouts"),
    )
    filed = timed.drop("_repeat_timeout")[pl.Series(count_order, dtype=pl.UInt32).arg_sort()]
    # Two timeouts filed behind the snap they came before: the first is counted without the second, but the snap above
    # it already shows both used. Row by row the count never goes back up, so the first row takes the lower number
    # (401856766), and a charged row still starts one above its end. Two of one team's read alike (401754598, both 2 to 1).
    for side in ("home", "away"):
        start, end = pl.col(f"start.{side}TeamTimeouts"), pl.col(f"end.{side}TeamTimeouts")
        lowest = end.cum_min().over(window)
        filed = filed.with_columns(
            lowest.alias(end.meta.output_name()), (lowest + start - end).alias(start.meta.output_name())
        )
    return filed, timeouts


def _play_clock_and_possession(plays: pl.DataFrame, init: dict) -> tuple[pl.DataFrame, int | None]:
    """Derive end clocks in seconds and team-relative timeouts from one game in play order."""
    # a half is over when the next play is in the next half; the game, when the feed says it
    # finished and no play follows (a live game's latest play has no next play YET)
    _period_over = (pl.col("half").shift(-1) != pl.col("half")).fill_null(False) | (
        pl.col("half").shift(-1).is_null() & (pl.col("status_type_completed") == True)  # noqa: E712
    ).fill_null(False)
    opening_kicker = _opening_kicker(plays, init["homeTeamId"], init["awayTeamId"])
    contextual = plays.with_columns(
        # A play ends when the next one starts: the clock at the NEXT row's start. It
        # was shift(1), the previous play's start, so every EP_end / WP-after was scored
        # at an earlier clock -- most visibly at the end of a half: a final kneel at 0:14
        # read 0:54 and booked EPA -0.97 for a possession the game took away (now -4.8).
        pl.col("start.TimeSecsRem").shift(n=-1).alias("end.TimeSecsRem"),
        pl.col("start.adj_TimeSecsRem").shift(n=-1).alias("end.adj_TimeSecsRem"),
    ).with_columns(
        # the last play of a half, or of a finished game, ends at 0:00 (game time
        # 1800 / 0); a live game's latest play has no next play yet and keeps its own
        # clock, its best estimate
        pl.when(_period_over)
        .then(pl.lit(0))
        .when(pl.col("half").shift(-1).is_null())
        .then(pl.col("start.TimeSecsRem"))
        .otherwise(pl.col("end.TimeSecsRem"))
        .alias("end.TimeSecsRem"),
        pl.when(_period_over)
        .then(pl.when(pl.col("half") == 1).then(pl.lit(1800)).otherwise(pl.lit(0)))
        .when(pl.col("half").shift(-1).is_null())
        .then(pl.col("start.adj_TimeSecsRem"))
        .otherwise(pl.col("end.adj_TimeSecsRem"))
        .alias("end.adj_TimeSecsRem"),
        pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("start.homeTeamTimeouts"))
        .otherwise(pl.col("start.awayTeamTimeouts"))
        .alias("start.posTeamTimeouts"),
        pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("start.awayTeamTimeouts"))
        .otherwise(pl.col("start.homeTeamTimeouts"))
        .alias("start.defPosTeamTimeouts"),
        pl.when(pl.col("end.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("end.homeTeamTimeouts"))
        .otherwise(pl.col("end.awayTeamTimeouts"))
        .alias("end.posTeamTimeouts"),
        pl.when(pl.col("end.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("end.awayTeamTimeouts"))
        .otherwise(pl.col("end.homeTeamTimeouts"))
        .alias("end.defPosTeamTimeouts"),
        # one game-wide constant: the opening kicker (it was a per-row expression that
        # named the receiver on row 1 and the away team on every later row)
        pl.lit(opening_kicker, dtype=pl.Int32).alias("firstHalfKickoffTeamId"),
        pl.col("period.number").alias("period"),
        pl.when(pl.col("start.team.id") == pl.col("homeTeamId"))
        .then(pl.lit(100) - pl.col("start.yardLine"))
        .otherwise(pl.col("start.yardLine"))
        .alias("start.yard"),
    )
    return contextual, opening_kicker


def _resolve_drive_spots(plays: pl.DataFrame) -> pl.DataFrame:
    """Repair start distances before borrowing the next real snap to fill missing end spots."""
    # A declined foul leaves the ball at the start, unless the row is a run or pass that counts: it has its end from
    # ``_resolve_vendor_snap_types`` ("Holding declined VAN Personal Foul ... 15 yards", 401856705253).
    declined = (
        (pl.col("type.text") == "Penalty")
        & pl.col("text").str.contains(r"(?i)declined")
        & ~(_penalty_typed_run() | _penalty_typed_pass())
    )
    return (
        plays.with_columns(
            pl.when(pl.col("start.yardLine").is_null() == False)
            .then(pl.col("start.yardLine"))
            .otherwise(pl.col("start.yard"))
            .alias("start.yardLine"),
        )
        .with_columns(
            pl.when(pl.col("start.yardLine").is_null() == False)
            .then(pl.col("start.yardsToEndzone"))
            .otherwise(pl.col("start.yardLine"))
            .alias("start.yardsToEndzone"),
        )
        .with_columns(
            pl.when(pl.col("start.yardsToEndzone") == 0)
            .then(pl.col("start.yard"))
            .otherwise(pl.col("start.yardsToEndzone"))
            .alias("start.yardsToEndzone"),
            pl.when(pl.col("end.team.id") == pl.col("homeTeamId"))
            .then(pl.lit(100) - pl.col("end.yardLine"))
            .otherwise(pl.col("end.yardLine"))
            .alias("end.yard"),
        )
        .with_columns(
            pl.when(declined).then(pl.col("start.yard")).otherwise(pl.col("end.yard")).alias("end.yard"),
        )
        .with_columns(
            # ESPN uses -1 as a MISSING marker for end.yardsToEndzone, not as a
            # yardline. Guarding only on `end.yardLine is not null` let that
            # sentinel straight through, because ESPN populates end.yardLine
            # perfectly well on exactly those plays -- the fallback below never
            # fired for the case it exists to handle.
            #
            # 2016 week 2 shipped that way: 72 of 75 games carry -1 on ~every
            # play (SMU @ Baylor: 238 of 238), while start.yardsToEndzone has 81
            # distinct values and no sentinel, and end.yardLine has 83 distinct
            # values and no nulls. Downstream that produced end.yardsToEndzone
            # ~99, so EP_end was scored as if the offense were on its own 1-yard
            # line after every snap and EPA ran about -2.6/play. It reached the
            # published percentiles as a 1st-percentile early-down EPA of -2.97,
            # roughly six times every neighboring season.
            #
            # A re-scrape does NOT fix this -- the committed raw is byte-identical
            # to what ESPN serves today. The recovery is local: `end.yard` is the
            # possession-adjusted yardline this branch already falls back to.
            pl.when((pl.col("end.yardLine").is_null() == False).and_(pl.col("end.yardsToEndzone") >= 0))
            .then(pl.col("end.yardsToEndzone"))
            .otherwise(pl.col("end.yard"))
            .alias("end.yardsToEndzone"),
            pl.when(
                (pl.col("start.distance") == 0).and_(pl.col("start.downDistanceText").str.contains(r"(?i)goal")),
            )
            .then(pl.col("start.yardsToEndzone"))
            .otherwise(pl.col("start.distance"))
            .alias("start.distance"),
        )
        # Before the end-state backfills below: they copy a play's end.distance
        # from the next play's start.distance, which must already be resolved.
        .pipe(_repair_amp0_distance)
        .with_columns(
            pl.when(declined)
            .then(pl.col("start.yardsToEndzone"))
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
        .pipe(_end_state.repair_missing_end, _next_real_play)
        .pipe(_repair_degenerate_ends)
        .pipe(_end_state.repair_mirrored_end, _mirror_next)
    )


def _kickoff_penalty_context(plays: pl.DataFrame) -> pl.DataFrame:
    """Locate the next live snap and re-kick, retaining administrative rows in their original order."""
    return plays.with_columns(
        # B3 part (d): a kickoff row that carries a penalty but describes no kick
        # outcome at all -- no yardage, no return, no touchback, no recovery --
        # established nobody's field position. ESPN writes the penalty's
        # ENFORCEMENT spot into end.yardsToEndzone on those rows: the spot the
        # kick will be taken from, in the KICKING team's own territory, while
        # pos_team is the receiving team. The EP model reads it as the receiving
        # team's distance to its target endzone. 83 such rows in 2022-24.
        #
        # "Tristan Mattson kickoff ARKANSAS ST Penalty, Unsportsmanlike Conduct
        # to the ArkSt 20" carried end.yardsToEndzone=20 with EP -2.21 -> +3.31,
        # publishing a 15-yard flag AGAINST the receiving team as +5.52 EPA FOR
        # it. Milder but commoner is "to the 50 yard line" holding 50, which
        # looks correct only because 50 is its own complement.
        #
        # The no-kick-described gate is load bearing. Five kickoff penalties end
        # inside the 25 legitimately, and all five carry a "return for N yds"
        # clause where the return really finished there -- a 90-yard return to
        # the Rice 5 earns its +5.91 and keeps it.
        #
        # Flag whether the ball is re-kicked. The lookahead skips one
        # administrative row, since a Timeout routinely sits between the flag and
        # the re-kick (401636889: flag p52, timeout p53, re-kick p54).
        _ko_pen_rekick_follows=(
            (pl.col("type.text").shift(-1).is_in(kickoff_vec)).or_(
                pl.col("type.text")
                .shift(-1)
                .str.contains(_ADMIN_ROW_RE)
                .and_(pl.col("type.text").shift(-2).is_in(kickoff_vec)),
            )
        ).fill_null(False),
        # (d.ii) needs the next REAL play, not the next row. (d.i) already
        # skipped administrative rows and (d.ii) did not, so a Timeout between
        # the flag and the ensuing snap made it read the Timeout's own start
        # yardline as the receiving team's field position.
        _pen_nxt_start=pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
        .then(
            pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
            .then(pl.col("start.yardsToEndzone").shift(-3))
            .otherwise(pl.col("start.yardsToEndzone").shift(-2)),
        )
        .otherwise(pl.col("start.yardsToEndzone").shift(-1)),
        _pen_nxt_pos=pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
        .then(
            pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
            .then(pl.col("start.pos_team.id").shift(-3))
            .otherwise(pl.col("start.pos_team.id").shift(-2)),
        )
        .otherwise(pl.col("start.pos_team.id").shift(-1)),
    )


def _resolve_kickoff_penalties(plays: pl.DataFrame) -> pl.DataFrame:
    """Resolve enforcement spots from the temporary columns added by _kickoff_penalty_context."""
    return plays.with_columns(
        # (d.i) A re-kick follows, so this row is a NO-PLAY: the ensuing kickoff
        # row scores that possession in full, and anything credited here is
        # counted twice. EP_start on a kickoff is already the touchback EP, so
        # setting the end state to the same touchback yardline drives EPA to ~0.
        # start.yardsToEndzone would NOT: the real start (own 35, y2ez 65) is
        # better field position than a touchback and leaves a spurious ~+1.2.
        # 42 of the 83 rows, currently averaging +0.78 EPA and reaching +3.92.
        #
        # (d.ii) No re-kick follows, so the receiving team really did take over
        # and the first real play after this row is the only record of where.
        # The next play is trustworthy here precisely because this row describes
        # nothing: across the 22 such rows whose next play keeps the same
        # possession the two disagree 17 times, by a mean of 14 yards, and every
        # disagreement checked resolves in the next play's favor ("kickoff
        # MURRAY ST Penalty, Delay Of Game to the MurrS 30" holds 30 while the
        # next snap starts at 75, Texas Tech on their own 25). This does NOT
        # generalize to kickoff penalties whose text DOES describe a kick --
        # tested and rejected, it moves 256 of 843 rows and overwrites correct
        # values with the next row's inherited error.
        pl.when(
            (pl.col("type.text").is_in(kickoff_vec).or_(pl.col("text").str.contains(r"(?i)kickoff")))
            .and_(pl.col("text").str.contains(r"(?i)penalty"))
            .and_(
                pl.col("text").str.contains(
                    # Era vocabulary: ESPN wrote "for N yards" through 2013 and
                    # "for N yds" from 2014. The changeover is total -- 98% one
                    # side, 0% the other, no overlap season -- so matching only
                    # "yds" made this gate fire on 108 pre-2014 rows that DO
                    # describe a kick ("kickoff for 50 yards out-of-bounds"),
                    # rewriting an end state that was never in question.
                    # Out-of-bounds is hyphenated in the old texts, spaced in new.
                    # 2025 adds a THIRD kickoff vocabulary. Alongside "for N yards"
                    # (2004-2013) and "for N yds" (2014+), a vendor feed writes
                    # "(15:00) #36 T.Morrison kickoff 65 yards to the SAC00" -- no
                    # "for" at all, and only 57% of 2025 kickoff rows carry the
                    # 2014 form. Without it this gate called those rows "no kick
                    # described": 12 in 2025, 5 in 2023, 1 in 2022.
                    #
                    # The distance is anchored on the word kickoff rather than
                    # matched loosely, because a bare "N yards" also appears as the
                    # PENALTY yardage on exactly the rows part (d) exists to repair
                    # ("kickoff UTEP Penalty, Targeting ... (-15 Yards) to the UTEP
                    # 20"). Anchoring cures all 18 false fires and over-excludes
                    # nothing, in any season from 2005 to 2025.
                    r"(?i)kick(?:off)?\s+(?:for\s+)?-?\d+\s*(?:yds|yards)"
                    r"|for \d+ (?:yds|yards)|touchback|return|out.of.bounds|recovered|downed|fair catch",
                )
                == False
            )
            .and_(pl.col("_ko_pen_rekick_follows") == True),
        )
        .then(cfb_touchback_yardline_expr(pl.col("season")))
        .when(
            (pl.col("type.text").is_in(kickoff_vec).or_(pl.col("text").str.contains(r"(?i)kickoff")))
            .and_(pl.col("text").str.contains(r"(?i)penalty"))
            .and_(
                pl.col("text").str.contains(
                    # Era vocabulary: ESPN wrote "for N yards" through 2013 and
                    # "for N yds" from 2014. The changeover is total -- 98% one
                    # side, 0% the other, no overlap season -- so matching only
                    # "yds" made this gate fire on 108 pre-2014 rows that DO
                    # describe a kick ("kickoff for 50 yards out-of-bounds"),
                    # rewriting an end state that was never in question.
                    # Out-of-bounds is hyphenated in the old texts, spaced in new.
                    # 2025 adds a THIRD kickoff vocabulary. Alongside "for N yards"
                    # (2004-2013) and "for N yds" (2014+), a vendor feed writes
                    # "(15:00) #36 T.Morrison kickoff 65 yards to the SAC00" -- no
                    # "for" at all, and only 57% of 2025 kickoff rows carry the
                    # 2014 form. Without it this gate called those rows "no kick
                    # described": 12 in 2025, 5 in 2023, 1 in 2022.
                    #
                    # The distance is anchored on the word kickoff rather than
                    # matched loosely, because a bare "N yards" also appears as the
                    # PENALTY yardage on exactly the rows part (d) exists to repair
                    # ("kickoff UTEP Penalty, Targeting ... (-15 Yards) to the UTEP
                    # 20"). Anchoring cures all 18 false fires and over-excludes
                    # nothing, in any season from 2005 to 2025.
                    r"(?i)kick(?:off)?\s+(?:for\s+)?-?\d+\s*(?:yds|yards)"
                    r"|for \d+ (?:yds|yards)|touchback|return|out.of.bounds|recovered|downed|fair catch",
                )
                == False
            )
            .and_(pl.col("_pen_nxt_pos") == pl.col("end.pos_team.id"))
            .and_(pl.col("_pen_nxt_start").is_null() == False),
        )
        .then(pl.col("_pen_nxt_start"))
        .otherwise(pl.col("end.yardsToEndzone"))
        .alias("end.yardsToEndzone"),
    ).drop(["_ko_pen_rekick_follows", "_pen_nxt_start", "_pen_nxt_pos"])


def _return_spot_context(plays: pl.DataFrame) -> pl.DataFrame:
    """Collect return spots and the next possession without dropping intervening rows."""
    return plays.with_columns(
        # B3 part (e): the kick-return end state, when ESPN's own structured
        # fields contradict its own text.
        #
        # Raw payload for 401762869 p122 carries end.yardLine 8 and
        # end.yardsToEndzone 8, while its text ends "... to EMU08" -- EMU, the
        # possessing team, on their own 8, which is 92 to go. 8 is the yardline
        # stored where the distance belongs, and start is correct on the same
        # row, so it is not a wholesale feed failure. Published 2025 carries 40
        # kickoff penalties with end.yardsToEndzone <= 25 against 5-11 in each of
        # 2022-24, 29 above |EPA| 4 against 3-4, and a season mean kickoff-penalty
        # EPA of +0.233 where every other year is negative.
        #
        # Parts (b), (c) and (d) all miss it: the end state is present, 8 is not
        # the complement of the NEXT play's start, and the text plainly describes
        # a kick and a return so part (d) correctly declines it.
        #
        # THE TEXT ALONE IS NOT ENOUGH. Where text and field disagree, the field
        # is usually right -- 313 of 326 adjudicable disagreements in 2005, 88 of
        # 94 in 2018, 29 of 39 in 2024 -- because the side resolution fails on
        # older abbreviations and returns the complement. Only 2025 inverts, 73
        # to 38. A repair that trusted the text would corrupt hundreds of rows.
        #
        # So the gate requires TWO independent sources against the field: the
        # text's final spot, and the next real play starting exactly there with
        # possession unchanged. That fires on 113 rows across 2005-2025, of which
        # 73 are 2025 and no season before it exceeds 7.
        _ret_spot=pl.struct(
            [
                "text",
                "homeTeamAbbrev",
                "awayTeamAbbrev",
                "homeTeamName",
                "awayTeamName",
                "homeTeamNameAlt",
                "awayTeamNameAlt",
                "homeTeamMascot",
                "awayTeamMascot",
            ],
        ).map_elements(_parse_return_spot, return_dtype=pl.Utf8),
        # The next REAL play, skipping up to two administrative rows -- a Timeout
        # sits between a kickoff and the ensuing snap often enough that a bare
        # shift(-1) reads the wrong row (401762869: kickoff p122, Timeout p123).
        _nxt_start=pl.when(
            pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE),
        )
        .then(
            pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
            .then(pl.col("start.yardsToEndzone").shift(-3))
            .otherwise(pl.col("start.yardsToEndzone").shift(-2)),
        )
        .otherwise(pl.col("start.yardsToEndzone").shift(-1)),
        _nxt_pos=pl.when(
            pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE),
        )
        .then(
            pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
            .then(pl.col("start.pos_team.id").shift(-3))
            .otherwise(pl.col("start.pos_team.id").shift(-2)),
        )
        .otherwise(pl.col("start.pos_team.id").shift(-1)),
    )


def _resolve_return_spots(plays: pl.DataFrame) -> pl.DataFrame:
    """Use next-snap evidence to correct the distance for the team possessing the ball at play end."""
    return (
        plays.with_columns(
            # Resolved against the END possession team, which is what
            # end.yardsToEndzone expresses -- the distance for whoever has the ball
            # when the play is over. start.pos_team.id agrees on a kickoff (the same
            # team on 99% of them) but is the LOSING side on a punt or an
            # interception, so it returns the complement there. Measured agreement
            # with the field: kickoffs 99.4% end-ref vs 98.7% start-ref in 2024,
            # punts 99.7% vs 3.5%, interceptions 99.3% vs 6.1%.
            _ret_y2ez=pl.when(pl.col("_ret_spot").str.starts_with("mid"))
            .then(pl.lit(50))
            .when(
                (pl.col("_ret_spot").str.starts_with("home")).and_(
                    pl.col("end.pos_team.id") == pl.col("homeTeamId"),
                )
                | (pl.col("_ret_spot").str.starts_with("away")).and_(
                    pl.col("end.pos_team.id") != pl.col("homeTeamId"),
                ),
            )
            .then(pl.lit(100) - pl.col("_ret_spot").str.extract(r":(\d+)$", 1).cast(pl.Int64, strict=False))
            .when(pl.col("_ret_spot").is_not_null())
            .then(pl.col("_ret_spot").str.extract(r":(\d+)$", 1).cast(pl.Int64, strict=False))
            # A kickoff fair catch is a return of no yards, and the spot it rests at (the
            # catch, or a flag's enforcement after it) needs no side: of the two readings take
            # the one the next snap starts at (the gate below). The 2025 vendor feed ("kickoff
            # 36 yards to the ODU29 fair catch by #5 M.James at ODU29") files the end of a
            # catch beyond the 25 wrong on 40 of 41 rows (24 at the 35, 14 at the yard-line
            # number itself), and its team token does not always resolve ("UMD29" for MD).
            .when(
                pl.col("text").str.contains(r"(?i)kickoff")
                & (pl.col("text").str.contains(_RETURN_EXCLUDE_RE.pattern) == False)
                & _fair_catch_spot().is_not_null()
                & (pl.col("_nxt_start") == 100 - _last_spot_number())
            )
            .then(100 - _last_spot_number())
            .when(
                pl.col("text").str.contains(r"(?i)kickoff")
                & (pl.col("text").str.contains(_RETURN_EXCLUDE_RE.pattern) == False)
                & _fair_catch_spot().is_not_null()
                & (pl.col("_nxt_start") == _last_spot_number())
            )
            .then(_last_spot_number())
            .otherwise(None),
        )
        .with_columns(
            pl.when(
                pl.col("_ret_y2ez")
                .is_not_null()
                .and_(pl.col("end.yardsToEndzone").is_null() == False)
                .and_(pl.col("_ret_y2ez") != pl.col("end.yardsToEndzone"))
                .and_(pl.col("_nxt_pos") == pl.col("end.pos_team.id"))
                .and_(pl.col("_nxt_start") == pl.col("_ret_y2ez")),
            )
            .then(pl.col("_ret_y2ez"))
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
        .drop(["_ret_spot", "_ret_y2ez", "_nxt_start", "_nxt_pos"])
        .pipe(_restore_change_of_possession_spots)
    )


#: What comes before the verb in the vendor's text: "(14:56) No Huddle-Shotgun #26 B.Vorosmarty ".
_VENDOR_LEAD = r"^(?:\(\d{1,2}:\d{2}\) ?)?(?:No Huddle-Shotgun |No Huddle |Shotgun |Pistol )?(?:#\d+ )?[^,;()#]{0,40}?"
#: A flag that leaves the snap standing: never "NO PLAY", a score "nullified by penalty" or a grounding (a sack).
_SNAP_WIPED_RE = r"(?i)\bno play\b|\bnullified\b|\bintentional grounding\b"
#: "#46 O.Straw punt 40 yards to the UNT00": the vendor's wording of a punt.
_VENDOR_PUNT_RE = _VENDOR_LEAD + r" punt -?\d+ yards?\b"


def _penalty_typed_snap() -> pl.Expr:
    """A 2025+ row ESPN typed "Penalty" whose snap stands: the foul came after it, or was declined.

    ESPN's box score counts these snaps: it is one attempt or carry ahead of the parsed plays for 20 of 22 declined
    and 57 of 86 enforced ones in 2025-26. A foul before the snap, a grounding (a sack) and a wiped play do not count.
    A score keeps ESPN's reading: the feed files some twice, and the "Penalty" copy would score again (401858261).
    """
    ruling = _ruling_text()
    return (
        (pl.col("type.text") == "Penalty")
        & ruling.str.contains(r"\bPENALTY\b")
        & ~ruling.str.contains(_SNAP_WIPED_RE + r"|\btouchdown\b")
        & (~ruling.str.contains(_PRE_SNAP_FOUL_RE) | ruling.str.contains(r"(?i)\bdeclined\b"))
    ).fill_null(False)


def _penalty_typed_run() -> pl.Expr:
    """A run ESPN typed "Penalty" that is a carry: the vendor text credits it to the spot of the foul, or a foul followed.

    "A.Gray rush left for 59 yards gain (10) ... PENALTY" has the credited yards in parentheses, and ESPN's box counts
    the carry (401762442). A pre-snap foul means the snap did not count ("PENALTY Hawaii Offside", 401778312). The same
    carry with a foul after it has none: "rush left for 4 yards gain to the Tulsa37 ... PENALTY Tulsa Personal Foul"
    (401762512).
    """
    credited = (
        (pl.col("type.text") == "Penalty")
        & pl.col("text").str.contains(_PENALTY_TYPED_RUN_RE).fill_null(False)
        & (pl.col("text").str.contains("NO PLAY").fill_null(False) == False)
        & (pl.col("text").str.contains(_PRE_SNAP_FOUL_RE).fill_null(False) == False)
    )
    followed = _penalty_typed_snap() & pl.col("text").str.contains(
        _VENDOR_LEAD + r" rush (?:(?:left|right|middle) )?for\b"
    )
    return (credited | followed).fill_null(False)


def _penalty_typed_pass() -> pl.Expr:
    """A pass ESPN typed "Penalty" that is an attempt: the foul came after it, or was declined."""
    thrown = pl.col("text").str.contains(_VENDOR_LEAD + r" pass (?:complete|incomplete)\b")
    return (_penalty_typed_snap() & thrown).fill_null(False)


def _repair_retyped_snap_spots(typed: pl.DataFrame, ruling: pl.Expr, flagged_type: pl.Expr) -> pl.DataFrame:
    """Recover the snap boundaries after a vendor ruling changed the play type."""
    retyped = pl.col("type.text") != pl.col("_was")
    stood = pl.col("_declined") & retyped
    # a dead-ball foul after a catch leaves it standing too ("1ST DOWN, PENALTY SJSU False Start", 401864544158)
    caught = flagged_type & ruling.str.contains("(?i)pass complete") & ~ruling.str.contains(_SNAP_WIPED_RE)
    enforced = _penalty_typed_run() | _penalty_typed_pass() | caught.fill_null(False)
    # a foul before the next snap starts where this play ended too, but a kickoff or a try does not
    next_is_snap = (
        _in_same_half(_next_real_play)
        & _next_real_play("start.down").is_between(1, 4)
        & _next_real_play("start.yardsToEndzone").is_between(1, 99)
        & ~_next_real_play("type.text").str.contains(_NOT_A_SNAP_RE)
        & ((_next_real_play("start.team.id") == pl.col("start.team.id")) | (pl.col("start.down") == 4))
    )

    def _last_end(key: str) -> pl.Expr:
        real = ~pl.col("type.text").str.contains(_ADMIN_ROW_RE).fill_null(False)
        return pl.when(real).then(pl.col(f"end.{key}")).shift(1).forward_fill()

    no_down = (
        retyped
        & pl.col("_was").str.contains(r"^Kickoff")
        & (pl.col("start.down") == -1)
        & (pl.col("start.team.id") == _last_end("team.id"))
    )
    return typed.with_columns(
        *(
            pl.when(no_down).then(_last_end(key)).otherwise(pl.col(f"start.{key}")).alias(f"start.{key}")
            for key in ("down", "distance", "yardLine", "yardsToEndzone")
        ),
        *(
            pl.when((stood & _in_same_half(_next_real_play)) | (enforced & next_is_snap))
            .then(_next_real_play(f"start.{key}"))
            .when(stood)
            .then(pl.col(f"start.{key}"))
            .otherwise(pl.col(f"end.{key}"))
            .alias(f"end.{key}")
            for key in ("team.id", "down", "distance", "yardLine", "yardsToEndzone")
        ),
    ).drop("_declined", "_was")


def _resolve_vendor_snap_types(plays: pl.DataFrame) -> pl.DataFrame:
    """Type a kick, or a snap that stood, by its text where ESPN typed the fumble or the flag that followed it.

    The 2025+ vendor feed files "#26 B.Vorosmarty kickoff 57 yards to the NIU08 #24 E.Porter return ... fumbled by
    #24 E.Porter" as "Fumble Recovery (Opponent)" (401864511), and a snap with a foul after it, or a declined one, as
    "Penalty". ESPN itself typed the same kick "Kickoff" through 2024. Read as a fumble, a kickoff kept the kicking
    team in possession. A run or a pass with an enforced foul keeps "Penalty": it is a carry or an attempt
    (``__add_rush_pass_flags``) and a scrimmage play (``_yardage.penalty_typed_carry_or_pass``). A punt with an
    enforced foul on the kicker keeps "Penalty" too: the box counts the punt, but the kicking team keeps the ball
    (401868188), and the type "Punt" values the next snap for the receivers.

    ESPN also types some other plays "Kickoff", which gave them a kickoff's teams and expected points: 26 released rows
    in 2007-26, 23 field goals and punts (18 of them 2025-26 field goals blocked or returned, as 401866418785 in
    overtime) and three 2025-26 turnovers on passes that ended in a lateral (401862809427). A real kickoff that only
    repeats the last play's text stays one (292832633110). The four of 2007-13 have no down, and the field goals have
    the next kickoff's spot (313090197139); the end of the last play has both.

    ESPN ends a snap with a declined foul where the foul would have put it: a 3-yard catch on 3rd & 10 at the 34 ends
    3rd & 15 at the 39 (401858209). The next snap says where the ball went, else (a half's last play, a live game's
    latest) the end stays at the start.

    An enforced foul after a run or pass that counts has the same fault: ESPN's end is the start plus the foul, without
    the gain. A 3-yard run and a 10-yard hold from the 78 end at the 85, not the 88 (401754598323), and a run credited
    with 16 yards ended 99 yards out, EPA -3.97 (401856635255). The next snap has the spot; with none in the half,
    ESPN's end stays.
    """
    ruling = _ruling_text()
    ty = pl.col("type.text")
    flagged_type = ty == "Penalty"
    flagged = _penalty_typed_snap()
    declined = flagged & ruling.str.contains(r"(?i)\bdeclined\b") & ~ruling.str.contains(r"\d yards? from \w")
    kick = ty.is_in(["Fumble Recovery (Own)", "Fumble Recovery (Opponent)", "Fumble"]) | flagged
    not_kickoff = (
        ty.str.contains(r"^Kickoff")
        & ~ruling.str.contains(r"(?i)kick ?off")
        & pl.col("text").ne_missing(pl.col("text").shift(1))
    )
    kicker_re = r"(?i)\b(?:running into|roughing) (?:the )?kicker\b"
    # that foul declined, not another one on the play
    kicker_fouled = ruling.str.contains(kicker_re) & ~ruling.str.contains(kicker_re + r"(?: \([^)]*\))? *declined\b")

    def _says(verb: str) -> pl.Expr:
        return ruling.str.contains(_VENDOR_LEAD + verb)

    typed = plays.with_columns(
        declined.alias("_declined"),
        ty.alias("_was"),
        pl.when(kick & _says(r" kickoff -?\d+ yards?\b"))
        .then(pl.lit("Kickoff"))
        .when(kick & ruling.str.contains(_VENDOR_PUNT_RE) & ~kicker_fouled)
        .then(pl.lit("Punt"))
        .when(not_kickoff & ruling.str.contains(r"(?i)\bfield goal\b.*\bblocked\b"))
        .then(pl.lit("Blocked Field Goal"))
        .when(not_kickoff & ruling.str.contains(r"(?i)\bfield goal\b.*\b(?:no good|missed)\b"))
        .then(pl.lit("Field Goal Missed"))
        .when(not_kickoff & ruling.str.contains(r"(?i)\bfield goal\b.*\bgood\b"))
        .then(pl.lit("Field Goal Good"))
        .when(not_kickoff & ruling.str.contains(r"(?i)\bpunt\b"))
        .then(pl.lit("Punt"))
        .when(not_kickoff & ruling.str.contains(r"(?i)\bpass intercepted\b"))
        .then(pl.lit("Interception Return"))
        .when(
            not_kickoff
            & ruling.str.contains(r"(?i)\bpass complete\b.*\bfumbled\b")
            & (pl.col("start.team.id") != pl.col("end.team.id"))
        )
        .then(pl.lit("Fumble Recovery (Opponent)"))
        .when(flagged & _says(r" sacked for\b"))
        .then(pl.lit("Sack"))
        .when(flagged & _says(r" pass intercepted\b"))
        .then(pl.lit("Interception Return"))
        .when(declined & _says(r" pass incomplete\b"))
        .then(pl.lit("Pass Incompletion"))
        .when(declined & _says(r" pass complete\b"))
        .then(pl.lit("Pass Reception"))
        .when(declined & _says(r" rush (?:(?:left|right|middle) )?for\b"))
        .then(pl.lit("Rush"))
        .otherwise(ty)
        .alias("type.text"),
    )
    return _repair_retyped_snap_spots(typed, ruling, flagged_type)


def _distinct_two_point_try(own_row: pl.Expr, text: pl.Expr, columns: list[str]) -> pl.Expr:
    """Count a separately filed try once, allowing the same wording after a new score."""
    # a try ESPN files twice, again after the kickoff, counts once (313090197: "Two-point conversion
    # attempt, Brandon Weeden pass to Justin Blackmon GOOD." on both rows, the score unmoved by the second;
    # 312670328 files a second-overtime try twice under one label). A two-point shootout attempt is always
    # its own try, even when ESPN files the shootout under one period label and words every miss alike:
    # 401628439 labels nine of its twelve attempts period 5, each "Two-Point Conversion failed".
    prev_try = pl.when(own_row).then(text).forward_fill().shift(1)
    prev_try_period = pl.when(own_row).then(pl.col("period.number")).forward_fill().shift(1)
    repeat = (
        (prev_try == text)
        & (prev_try_period == pl.col("period.number"))
        # A fresh touchdown starts a separate attempt, even with identical copy text.
        & ~pl.col("td_play").shift(1).fill_null(False)
        & ~_ot_no_touchdown_before(columns)
    )
    return (own_row & (repeat == False).fill_null(True)).fill_null(False)


def _separate_folded_try(plays: pl.DataFrame) -> pl.DataFrame:
    """Recognize a copy of a folded two-point try filed as first-and-goal.

    A three-yard spot alone is not evidence. Require an explicit conversion
    in the immediately preceding offensive touchdown and the ensuing kick.
    The feed's scoreboard on the copy can lag the touchdown or double-count
    the try, and the clocks can disagree (401636866).
    """
    if not {"start.down", "start.yardsToEndzone", "start.team.id"} <= set(plays.columns):
        return plays
    kind = pl.col("type.text")
    period = pl.col("period.number")
    text = pl.col("text")
    previous = text.shift(1)
    attempt = previous.str.extract(r"(?i)\(([^()]*\btwo[- ]point (?:run |pass |rush )?conversion[^()]*)\)\s*$", 1)
    missed = attempt.str.contains(r"(?i)\b(?:failed|no good|unsuccessful)\b")
    good = attempt.str.contains(r"(?i)\b(?:for two[- ]point conversion|conversion (?:good|successful))\s*$")
    matched = (
        kind.is_in(["Pass Reception", "Pass Completion", "Pass Incompletion", "Rush"])
        & kind.shift(1).is_in(["Passing Touchdown", "Rushing Touchdown"])
        & kind.shift(-1).is_in(kickoff_vec)
        & (pl.col("start.team.id") == pl.col("start.team.id").shift(1))
        & (pl.col("start.yardsToEndzone") == 3)
        & (pl.col("start.down") == 1)
        & (pl.col("scoringPlay") == False)
        & (period == period.shift(1))
        & (period == period.shift(-1))
        & period.is_between(1, 4)
        & (text.str.strip_chars().str.len_chars() > 0)
        & ~text.str.contains(r"(?i)\b(?:penalty|no play|touchdown|intercepted)\b")
        & (missed | good)
    ).fill_null(False)
    # The normal try path counts the attempt once, with no scrimmage down.
    return plays.with_columns(
        pl.when(matched & missed)
        .then(pl.lit("Two-Point Conversion Missed"))
        .when(matched & good)
        .then(pl.lit("Two-Point Conversion Good"))
        .otherwise(kind)
        .alias("type.text"),
        pl.when(matched).then(0).otherwise(pl.col("start.down")).alias("start.down"),
    )


def _resolve_try_types(plays: pl.DataFrame) -> pl.DataFrame:
    """Use optional scoring labels and the preceding touchdown to identify extra points and tries."""
    if "scoringType.displayName" in plays.columns:
        plays = plays.with_columns(
            pl.when(pl.col("scoringType.displayName") == "Field Goal")
            .then(pl.lit("Field Goal Good"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        ).with_columns(
            pl.when(pl.col("scoringType.displayName") == "Extra Point")
            .then(pl.lit("Extra Point Good"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )

    def _last_td(col: str) -> pl.Expr:
        # ``col`` on the last row before this one whose type names a touchdown
        return (
            pl.when(pl.col("type.text").str.contains("(?i)touchdown"))
            .then(pl.col(col))
            .otherwise(None)
            .forward_fill()
            .shift(1)
        )

    return plays.with_columns(
        pl.when(pl.col("type.text").is_null())
        .then(pl.lit("Unknown"))
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    ).with_columns(
        # 2007-13 types a try the defense returned for two as the kick it started as:
        # "extra point BLOCKED returned for 2-point defensive conversion by Leon
        # McFadden." (Extra Point Missed), "pass attempt failed (intercepted), returned
        # by Hamlin, M for defensive PAT." (Extra Point Good). It scored 0 or +1 for the
        # kicking team instead of the -2 a "Defensive 2pt Conversion" row carries.
        # 2004 files its three ("X (T), missed PAT returned.") with no type, "Unknown"
        # by now, and the model scored them as scrimmage snaps (EPA -1.4 to -2.9).
        pl.when(
            (pl.col("type.text").is_in(_TRY_TYPES) | (pl.col("type.text") == "Unknown")).and_(
                pl.col("text").str.contains(_DEFENSIVE_TRY_RETURN)
            ),
        )
        .then(pl.lit("Defensive 2pt Conversion"))
        # An untyped regulation row that describes the two-point try its touchdown row
        # already folds, at that touchdown's clock: 401525903 (2023) files "Dee Wiggins
        # 7 Yd pass from Ryan Montgomery (Two-Point Run Conversion Failed)", the kickoff,
        # then "fumbled, recovered by KU JONES, Emory two-point conversion rushing
        # attempt failed; conversion is no good ...". As "Unknown" the model scored it
        # as a scrimmage snap. Typed as the try, it moves back behind its touchdown
        # (_place_tries_filed_after_the_kickoff) and realizes nothing there, the
        # touchdown having realized it. The only such row 2004-26; the untyped
        # overtime copies of shootout attempts (401426542's parenthesized rows) are
        # left alone.
        .when(
            (pl.col("type.text") == "Unknown")
            & (pl.col("period.number") <= 4)
            & (pl.col("scoringPlay") != True)  # noqa: E712
            & pl.col("text").str.contains(r"(?i)two-point conversion").fill_null(False)
            & (_last_td("period.number") == pl.col("period.number"))
            & (_last_td("clock.displayValue") == pl.col("clock.displayValue"))
            & _last_td("text").str.contains(r"(?i)conversion").fill_null(False)
        )
        .then(
            pl.when(pl.col("text").str.contains(r"(?i)failed|no good"))
            .then(pl.lit("Two-Point Conversion Missed"))
            .otherwise(pl.lit("Two-Point Conversion Good"))
        )
        # An untyped overtime row that IS a shootout attempt, not a copy of one:
        # 401112489 (2019, six overtimes) records three of its four attempts only as
        # "Sam Howell Two-Point Rush Attempt Failed" / "... Pass Attempt Failed".
        # As "Unknown" they were scored as scrimmage snaps (wp_after 0.0). The only
        # three such rows 2004-26.
        .when(
            (pl.col("type.text") == "Unknown")
            & (pl.col("period.number") >= 5)
            & pl.col("text").str.contains(r"(?i)two-point (?:pass|rush) attempt failed").fill_null(False)
        )
        .then(pl.lit("Two-Point Conversion Missed"))
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    )


def _resolve_merged_touchdowns(plays: pl.DataFrame) -> pl.DataFrame:
    """Recover the original snap type where a feed combines the touchdown and its try."""
    return plays.with_columns(
        # 2007-13 old-NCAA feeds file a touchdown play and its kick as ONE row typed
        # as the kick: "Maynard, Zach left side pass complete to Miller, Anthony for 19
        # yards to the WSU0, 1ST DOWN CAL, TOUCHDOWN, clock 03:41, D'Amato, Vincen kick
        # attempt good." / "Jahvid Best rush for 1 yard for a TOUCHDOWN. Jordan Kay
        # extra point GOOD." (270 rows typed "Extra Point Good|Missed"). The try pin
        # scored the whole drive-ending play as a kick (EPA +0.08). A pass or rush
        # touchdown is retyped to the scrimmage type ESPN uses for it, so the pipeline
        # makes it a Passing/Rushing Touchdown, and __add_xp_suffix_cols reads its
        # kick. Not the try texts that end "... for a TOUCHDOWN" ("Two-point
        # conversion attempt, X rush GOOD for a TOUCHDOWN."), and not a return or
        # fumble touchdown (23 rows): ESPN's start team on those is the scorer, not
        # the team the play began with, so the defensive touchdown types would book
        # the points to the wrong side; they keep the kick's type.
        pl.when(
            # and one "2pt Conversion" (282410024: "... for 15 yards for a TOUCHDOWN.
            # Two-point conversion attempt, Lyle Moevao pass to Shane Morales GOOD.")
            pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed", "2pt Conversion"])
            & pl.col("text").str.contains(r"(?i)touchdown|\btd\b")
            & ~pl.col("text").str.contains(
                r"(?i)(?:extra point|kick attempt|conversion).*(?:touchdown|\btd\b)"
                r"|intercept|fumble|punt|kick ?off|\breturn"
            ),
        )
        .then(
            pl.when(pl.col("text").str.contains(r"(?i)\bpass\b"))
            .then(pl.lit("Pass Completion"))
            .when(pl.col("text").str.contains(r"(?i)\brush|\brun\b|scramble|sneak"))
            .then(pl.lit("Rush"))
            .otherwise(pl.col("type.text"))
        )
        # A return or fumble touchdown filed the same way, where the row keeps the snap:
        # "Kelly,John pass intercepted by Littlejohn,C. at the SFU37, Littlejohn,C.
        # return 37 yards to the SFU0, TOUCHDOWN, clock 06:37, Jastram,Ryan kick attempt
        # good." (2007-13, 16 rows). Its start team is the one that gave up the score and
        # its end team the scorer, so it is that return's touchdown type; a punting team
        # that recovers its own punt and scores keeps the ball (332782638). Where ESPN
        # instead filed the kick's own start -- the scorer at the 3, down -1: "Chris
        # Stevens returned fumble 30 yards for a TOUCHDOWN. Ryan Perkins extra point
        # GOOD." (7 rows) -- the row keeps the kick's type: it holds no snap to score.
        .when(
            pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed"])
            & pl.col("text").str.contains(r"(?i)touchdown|\btd\b")
            & ~pl.col("text").str.contains(r"(?i)(?:extra point|kick attempt|conversion).*(?:touchdown|\btd\b)")
            & pl.col("text").str.contains(r"(?i)intercept|fumbl|\bpunt")
            & ~_touchdown_negated()
            & (
                (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
                | pl.col("text").str.contains(r"(?i)\bpunt\b.*\bfumbl")
            )
        )
        .then(
            pl.when(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
            .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
            .when(pl.col("text").str.contains(r"(?i)\bpunt\b.*\bblocked|\bblocked punt"))
            .then(pl.lit("Blocked Punt Touchdown"))
            .when(pl.col("text").str.contains(r"(?i)\bpunt\b"))
            .then(pl.lit("Punt Return Touchdown"))
            .when(pl.col("text").str.contains(r"(?i)intercept"))
            .then(pl.lit("Interception Return Touchdown"))
            .otherwise(pl.lit("Fumble Recovery (Opponent) Touchdown"))
        )
        # The same feeds type a handful of other plays as a kick (2008-12, 6 rows): a
        # kickoff, a penalty on the try, a field goal, an overtime marker.
        .when(
            pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed"])
            & ~pl.col("text").str.contains(r"(?i)extra point|kick attempt|conversion|pass attempt|rush attempt")
        )
        .then(
            pl.when(pl.col("text").str.contains(r"(?i)\bkickoff\b"))
            .then(pl.lit("Kickoff"))
            .when(pl.col("text").str.contains(r"(?i)field goal (?:is )?good"))
            .then(pl.lit("Field Goal Good"))
            .when(pl.col("text").str.contains(r"(?i)\bpenalty\b"))
            .then(pl.lit("Penalty"))
            .when(pl.col("text").str.contains(r"(?i)(?:start|end) of .*(?:quarter|half|overtime)"))
            .then(pl.lit("End Period"))
            .otherwise(pl.col("type.text"))
        )
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    )


def _apply_snap_rulings(plays: pl.DataFrame) -> pl.DataFrame:
    """Correct rush labels and overturned scores from the final ruling."""
    return plays.with_columns(
        # ESPN types some passes and sacks "Rush": "Andrew Luck pass complete to Drew Terrell
        # for 29 yards, fumbled, ..." (313160024), "Tobias Oliver sacked by Xavier Thomas ...",
        # 36 rows in 2004-26. Typed a rush, the play counted as a carry with no completion, no
        # receiving yards and no sack. A text that names a pass or a sack and no run takes the
        # pass type; a touchdown only when it was a completion ("Rushing Touchdown" on an
        # interception or a sack would also move who scored, so it stays).
        pl.when(
            pl.col("type.text").is_in(["Rush", "Rushing Touchdown"])
            & _ruling_text().str.contains(r"(?i)\bpass (?:complete|incomplete|intercepted)|\bsacked\b")
            & ~_ruling_text().str.contains(r"(?i)\b(?:runs?|rush(?:es|ed)?|scrambles?|kneels?|sneak)\b")
        )
        .then(
            pl.when(pl.col("type.text") == "Rushing Touchdown")
            .then(
                pl.when(_ruling_text().str.contains(r"(?i)\bpass complete"))
                .then(pl.lit("Passing Touchdown"))
                .otherwise(pl.col("type.text"))
            )
            .when(_ruling_text().str.contains(r"(?i)\bsacked\b"))
            .then(pl.lit("Sack"))
            .when(_ruling_text().str.contains(r"(?i)\bpass intercepted"))
            .then(pl.lit("Interception Return"))
            .when(_ruling_text().str.contains(r"(?i)\bpass incomplete"))
            .then(pl.lit("Pass Incompletion"))
            .otherwise(pl.lit("Pass Reception"))
        )
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    ).with_columns(
        # A touchdown replay took away keeps ESPN's touchdown type (95 rows in 2004-26: 55
        # Passing / 34 Rushing Touchdown, six return or fumble ones), and the type alone
        # books the score. It takes the type of the play that stood.
        pl.when(pl.col("type.text").str.contains("(?i)touchdown") & _review_reversed_touchdown())
        .then(
            pl.when(pl.col("type.text") == "Passing Touchdown")
            .then(
                pl.when(_ruling_text().str.contains(r"(?i)\bincomplete\b"))
                .then(pl.lit("Pass Incompletion"))
                .when(_ruling_text().str.contains(r"(?i)\bintercept"))
                .then(pl.lit("Interception Return"))
                .when(_ruling_text().str.contains(r"(?i)\bsacked\b"))
                .then(pl.lit("Sack"))
                .otherwise(pl.lit("Pass Reception"))
            )
            .when(pl.col("type.text") == "Rushing Touchdown")
            .then(pl.lit("Rush"))
            .when(pl.col("type.text") == "Kickoff Return Touchdown")
            .then(pl.lit("Kickoff Return (Offense)"))
            .when(pl.col("type.text") == "Fumble Return Touchdown")
            .then(pl.lit("Fumble Recovery (Opponent)"))
            .otherwise(pl.col("type.text").str.replace(r"(?i)\s*touchdown$", ""))
        )
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    )


def _punt_touchdown_from_try() -> pl.Expr:
    # 332782638134 was filed as its own PAT. Recover the punt only when
    # the preceding snap hands the same team an exact down, distance and
    # spot. Never default a punt to first down on incomplete evidence.
    return (
        pl.col("orig_play_type").is_in(["Extra Point Good", "Extra Point Missed"])
        & (pl.col("type.text") == "Punt Team Fumble Recovery Touchdown")
        & (pl.col("start.down") == -1)
        & (pl.col("start.distance") == -1)
        & (pl.col("start.pos_team.id") == pl.col("end.pos_team.id").shift(1))
        & (pl.col("period.number") == pl.col("period.number").shift(1))
        & (pl.col("start.yardsToEndzone") == pl.col("end.yardsToEndzone").shift(1))
        & (pl.col("end.down").shift(1) == 4)
        & (pl.col("end.distance").shift(1) > 0)
    ).fill_null(False)


def _restore_touchdown_start(plays: pl.DataFrame) -> pl.DataFrame:
    """Infer missing down and distance from a previous real play only when the spots agree."""

    def _prev_play(col: str) -> pl.Expr:
        # ``col`` on the last row before this one that is not a timeout or period marker
        real = ~pl.col("type.text").str.contains(r"(?i)^(?:timeout|end\b)").fill_null(False)
        return pl.when(real).then(pl.col(col)).otherwise(None).shift(1).forward_fill()

    # a 2007-13 touchdown filed as its own kick and retyped to its snap (below), or a 2010-13
    # snap ESPN itself filed with the try's no-down sentinel (-1, -1): a pass completion, an
    # interception-return or fumble-recovery touchdown (NM-0293: 9 rows the repair missed)
    _merged_td = pl.when(
        _punt_touchdown_from_try()
        | (
            pl.col("orig_play_type").is_in(["Extra Point Good", "Extra Point Missed", "2pt Conversion"])
            & pl.col("type.text").is_in(["Pass Completion", "Rush"])
        )
        | (
            (pl.col("start.down") == -1)
            & pl.col("type.text").is_in(_SENTINEL_SNAP_TYPES)
            & ~pl.col("text")
            .str.contains(r"(?i:two[- ]point|2[- ]?pt|2-point|conversion|extra point)|\bPAT\b")
            .fill_null(False)
        )
    )
    _prev_spot_ok = (
        (_prev_play("end.yardsToEndzone") == pl.col("start.yardsToEndzone"))
        & _prev_play("end.down").is_in([1, 2, 3, 4])
    ).fill_null(False)

    return (
        plays.with_columns(
            # Such a row keeps the try's start state (down -1, often the 3). A touchdown's
            # gain is its distance to the end zone, so the text's "for 19 yards" is where
            # the snap was (it matches ESPN's own start on 195 of the 245 rows naming one).
            pl.when(
                pl.col("orig_play_type").is_in(["Extra Point Good", "Extra Point Missed", "2pt Conversion"])
                & pl.col("type.text").is_in(["Pass Completion", "Rush"])
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)\bfor (\d{1,2}) (?:yards?|yds?|yd)\b", 1)
                .cast(pl.Int64, strict=False)
                .fill_null(pl.col("start.yardsToEndzone"))
            )
            .otherwise(pl.col("start.yardsToEndzone"))
            .alias("start.yardsToEndzone"),
        )
        .with_columns(
            # ... and the try's down and distance (-1, -1): ESPN's 2005-13 sentinel for a
            # play with no down, which the EP model cannot score (its down one-hots are all
            # zero: 302602440's rushing touchdown read EP 0.1). The snap's down is the end
            # state of the play before it when that play ended at the snap's spot (219 of
            # the 248 such rows 2007-13, a change of possession included: ESPN's end state is
            # already the new offense's); otherwise first down, and goal to go inside the 10.
            _merged_td.then(pl.when(_prev_spot_ok).then(_prev_play("end.down")).otherwise(pl.lit(1)))
            .otherwise(pl.col("start.down"))
            .alias("start.down"),
            # ESPN writes "& Goal" as distance 0: goal to go is the distance to the goal line,
            # however far out (a penalty can back a goal-to-go snap past the 10)
            _merged_td.then(
                pl.when(_prev_spot_ok & (_prev_play("end.distance") > 0))
                .then(pl.min_horizontal(_prev_play("end.distance"), pl.col("start.yardsToEndzone")))
                .when(_prev_spot_ok & (_prev_play("end.distance") == 0))
                .then(pl.col("start.yardsToEndzone"))
                .otherwise(pl.min_horizontal(pl.lit(10), pl.col("start.yardsToEndzone")))
            )
            .otherwise(pl.col("start.distance"))
            .alias("start.distance"),
        )
        .with_columns(
            # A real down with a negative distance is a 2005-16 feed error (NM-0293: 49 rows, 31 in
            # 2010, "-5" on 16): the play before it gives the distance when it ended at this spot; a
            # first down with no such play is 10, goal to go inside the 10 (the sentinel repair's
            # rule above), and a later down with none stays null rather than an invented 10.
            pl.when(pl.col("start.down").is_in([1, 2, 3, 4]) & (pl.col("start.distance") < 0))
            .then(
                pl.when(_prev_spot_ok & (_prev_play("end.distance") > 0))
                .then(pl.min_horizontal(_prev_play("end.distance"), pl.col("start.yardsToEndzone")))
                .when(_prev_spot_ok & (_prev_play("end.distance") == 0))
                .then(pl.col("start.yardsToEndzone"))
                .when(pl.col("start.down") == 1)
                .then(pl.min_horizontal(pl.lit(10), pl.col("start.yardsToEndzone")))
            )
            .otherwise(pl.col("start.distance"))
            .alias("start.distance"),
        )
    )


def _passing_table(play_df: pl.DataFrame, pass_box: pl.DataFrame) -> pl.DataFrame:
    """Enrich CFB passing totals with the league model using the cleaned player names."""
    passer_box = (
        _group_totals(
            pass_box,
            ["pos_team", "passer_player_name"],
            fill=_fill_missing,
            Comp=pl.col("completion").sum(),
            Att=pl.col("pass_attempt").sum(),
            # cp_game_state, NOT cp: see __process_cpoe. Summing the hybrid
            # would blend two scales within one passer and across passers.
            # Over attempts only, the plays Att counts: sacks carry a cp too.
            xComp=pl.col("cp_game_state").filter(pl.col("pass_attempt") == True).sum(),
            Yds=pl.col("yds_receiving").sum(),
            Pass_TD=pl.col("pass_td").sum(),
            Int=pl.col("int").sum(),
            YPA=pl.col("yds_receiving").mean(),
            EPA=pl.col("EPA").sum(),
            EPA_per_Play=pl.col("EPA").mean(),
            WPA=pl.col("wpa").sum(),
            SR=pl.col("EPA_success").mean(),
            Sck=pl.col("sack_vec").sum(),
        )
        .with_columns(
            CompPct=(pl.when(pl.col("Att") == pl.lit(0)).then(0).otherwise(pl.col("Comp") / pl.col("Att"))),
            xCompPct=(pl.when(pl.col("Att") == pl.lit(0)).then(0).otherwise(pl.col("xComp") / pl.col("Att"))),
        )
        .with_columns(
            CPOE=(pl.col("CompPct") - pl.col("xCompPct")),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        .join(_air_yards_box(pass_box, "passer_player_name"), on=["pos_team", "passer_player_name"], how="left")
    )
    qbs_list = passer_box["passer_player_name"].to_list()
    pass_qbr_box = play_df.filter(
        (pl.col("athlete_name").is_not_null() == True)
        & (pl.col("scrimmage_play") == True)
        & (pl.col("athlete_name").is_in(qbs_list)),
    )
    pass_qbr = (
        _group_totals(
            pass_qbr_box,
            ["pos_team", "athlete_name"],
            qbr_epa=_qbr_weighted_mean("qbr_epa", "weight"),
            sack_epa=_qbr_weighted_mean("sack_epa", "sack_weight"),
            pass_epa=_qbr_weighted_mean("pass_epa", "pass_weight"),
            rush_epa=_qbr_weighted_mean("rush_epa", "rush_weight"),
            pen_epa=_qbr_weighted_mean("pen_epa", "pen_weight"),
            spread=(pl.col("start.pos_team_spread").first()),
        )
        .pipe(_fill_missing)
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    # One-hot rule-era dummies (era0..era3, cuts CFB_MODEL_ERA_CUTS). Era is constant
    # within a game, so they are added as literal columns from the game's season.
    _qbr_season = int(play_df["season"].drop_nulls().max())
    _era_lo, _era_mid, _era_hi = CFB_MODEL_ERA_CUTS
    pass_qbr = pass_qbr.with_columns(
        era0=pl.lit(1 if _qbr_season <= _era_lo else 0, dtype=pl.Int32),
        era1=pl.lit(1 if _era_lo < _qbr_season <= _era_mid else 0, dtype=pl.Int32),
        era2=pl.lit(1 if _era_mid < _qbr_season <= _era_hi else 0, dtype=pl.Int32),
        era3=pl.lit(1 if _qbr_season > _era_hi else 0, dtype=pl.Int32),
    )

    dtest_qbr = DMatrix(pass_qbr[qbr_vars])
    # No passers yet (a live game's opening drive): score the empty frame without XGBoost's
    # "Empty dataset" log line.
    with xgboost.config_context(verbosity=0 if pass_qbr.height == 0 else xgboost.get_config()["verbosity"]):
        qbr_result = qbr_model.predict(dtest_qbr)
    pass_qbr = pass_qbr.with_columns(exp_qbr=pl.lit(qbr_result))
    # LEFT, not inner: QBR is an enrichment. An inner join means any failure
    # to score QBR deletes the passing box score outright, which is how a
    # stale athlete_name silently emptied the passers table on every game.
    return passer_box.join(
        pass_qbr,
        left_on=["passer_player_name", "pos_team"],
        right_on=["athlete_name", "pos_team"],
        how="left",
    ).sort("Att", descending=True)  # 0.36-live: box tables sorted by volume


def _passer_from_text() -> pl.Expr:
    return (
        pl.when(
            (pl.col("pass") == True).and_(pl.col("sack_vec") == False).and_(pl.col("type.text") != "Passing Touchdown"),
        )
        .then(
            _extract_player_name(
                pl.col("text").str.replace(_PASSER_PREAMBLE, ""),
                # the last arm: the Fox / CBS / Yahoo adapters' spike, "Hendrick Brooks spikes the ball."
                r"(?i)(.{0,30} )pass |(?i)(.{0,30} )sacked\s+by|(?i)(.{0,30} )sacked for|(?i)(.{0,30} )incomplete|(?i)pass from (.{0,30} ) \( |(?i)(.{0,30} )spike[sd] the ball",
                # a doubled text ("Will Rogers pass incomplete pass complete to ...", 2021) puts
                # an earlier "pass" inside the window: the name ends there
            ).str.replace(r"(?i)\s*\bpass\b.*$|(?i) sacked\s+by|(?i) sacked for|(?i) incomplete", ""),
        )
        .when(
            (pl.col("pass") == True).and_(pl.col("sack_vec") == True).and_(pl.col("type.text") != "Passing Touchdown"),
        )
        .then(
            _extract_player_name(
                pl.col("text").str.replace(_PASSER_PREAMBLE, ""),
                r"(?i)(.{0,30} )sacked\s+by|(?i)(.{0,30} )sacked for",
            ).str.replace(r"(?i)pass |(?i) sacked\s+by|(?i) sacked for|(?i) incomplete", ""),
        )
        .when((pl.col("pass") == True).and_(pl.col("type.text") == "Passing Touchdown"))
        .then(
            pl.col("text")
            .str.extract(r"(?i)pass from(.+)")
            .str.replace(r"pass from", "")
            .str.replace(r" \((.+)\)", "")
            .str.replace(r" \,", ""),
        )
        .otherwise(None)
    )


def _sack_names() -> pl.Expr:
    return (
        pl.when(
            (pl.col("sack") == True).or_((pl.col("fumble_vec") == True).and_(pl.col("pass") == True)),
        )
        .then(
            pl.coalesce(
                pl.col("text")
                # "sacked by Mario Reese, fumbled at the MSU 48, recovered by Steve Davis": the sacker ends at the fumble
                # (or at the spot before it: "sacked by A.J. Epenesa to the Wisc 16 Jack Coan fumbled")
                .str.replace(r"(?i)(sacked\s+by .+?)(?:(?:,| to the | at the | for ).*?)? fumbled?\b.*", "$1")
                .str.extract(r"(?i)sacked\s+by(.+)")
                .str.replace(r"for (.+)", "")
                .str.replace(r"(.+) by ", "")
                .str.replace(r" at the (.+)", ""),
                # The vendor template (ESPN 2025+, stats.ncaa.org) has no "sacked by": the
                # sackers are the parenthetical after the spot -- "sacked for loss of 4 yards
                # to the AKR43 (#97 M.Herron, #52 D.Afalava)", "... to the TENN07
                # (Herring,Caleb)". Split sackers are joined with " and " for the split below;
                # the comma inside "Last,First" carries no space and is left alone.
                pl.col("text")
                .str.extract(r"(?i)sacked for (?:loss of -?\d+ yards?|no gain) to the [A-Za-z]*\s?\d{0,2} \(([^()]+)\)")
                .str.replace_all(r";\s*|,\s+(#)", " and $1"),
            )
        )
        .otherwise(None)
    )


def _clean_pass_targets(play_df: pl.DataFrame) -> pl.DataFrame:
    """Drop jersey and yardline false positives before applying vendor-specific name fallbacks."""
    return (
        play_df.with_columns(
            # Not receivers: a bare yardline ("thrown to UM20" names no target and
            # the capture returned "UM20"), and a lone initial ("to K. thrown UNC25"
            # is ESPN's own truncation). Null beats a phantom box-score row.
            # The yardline may be mixed case ("Tulsa25") and the team may stand
            # alone with no number ("FAU"); in this template a real name always
            # carries an initial and a period, so a bare token is never one.
            # Trailing punctuation left by a trim ("T.J. Simpson," after cutting
            # "broken up by ..."). That debris predates 2025 by fifteen years: the
            # chain's `\\,.+` trim carries a doubled backslash, so it matches a
            # literal "\," and has never fired -- "Anthony Miller, broken up by
            # Omar Bolden." survived intact from 2010 on. Left in place, since a
            # real first-comma cut would break "Garcia Rodriguez,Guillermo".
            # ...and an UNCLOSED parenthetical -- "Corey (WR Brown, clock:55" (2010)
            # -- which the " \((.+)\)" trim above needs a closing paren to catch.
            # No receiver name contains "(".
            receiver_player=pl.col("receiver_player")
            .str.replace(r"\s*\(.*$", "")
            .str.replace(r"\b(Jr|Sr)\.$", "${1}\x00")  # protect a suffix period ...
            .str.replace(r"[,.\s]+$", "")  # ... strip "Troy Evans." / "T.J. Simpson," ...
            .str.replace("\x00", "."),  # ... and restore it. Rust regex has no lookbehind.
        )
        .with_columns(
            receiver_player=pl.when(
                pl.col("receiver_player").str.contains(r"^[A-Za-z]{2,8}\d{1,2},?$")
                | pl.col("receiver_player").str.contains(r"^[A-Z]{2,6}$")
                | pl.col("receiver_player").str.contains(r"^[A-Z]\.?$")
                # a bare jersey ("pass complete to #87 for 8 yards", 2005) is not a name
                | pl.col("receiver_player").str.contains(r"^#\d{1,3}$"),
            )
            .then(None)
            .otherwise(pl.col("receiver_player")),
        )
        .with_columns(
            pass_player=pl.when(pl.col("pass") == True)
            .then(
                # the readers above leave "" or "TEAM" where they find nobody
                pl.when(pl.col("pass_player").str.strip_chars().is_in(["", "TEAM"]) == False)
                .then(pl.col("pass_player"))
                .otherwise(pl.coalesce(pl.col("text").str.extract(_VENDOR_PASSER_RE), "pass_player"))
            )
            .otherwise(pl.col("pass_player")),
            receiver_player=pl.when(pl.col("pass") == True)
            .then(
                pl.coalesce(
                    pl.col("text").str.extract(_VENDOR_SHORT_RECEIVER_RE),
                    pl.col("text").str.extract(_VENDOR_END_ZONE_CATCH_RE),
                    "receiver_player",
                )
            )
            .otherwise(pl.col("receiver_player")),
        )
    )


def _credit_pass_and_rush(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            # --- RB Names -----
            rush_player=pl.when(pl.col("rush") == True)
            .then(
                _extract_player_name(
                    pl.col("text"),
                    # "Brian Kimbrow rush, fumbled, ..." and "Tajh Boyd scramble for 3 yards" (2006-13)
                    r"(?i)(.{0,25} )run |(?i)(.{0,25} )\d{0,2} Yd Run|(?i)(.{0,25} )rush[ ,]|(?i)(.{0,25} )scrambles? |(?i)(.{0,25}(?: \(\w{1,9}\))? )rushed ",
                )
                # a verb inside the window, never the surname: "Cooper Rush rush for no gain"
                .str.replace(r"(?i) (?:run|rush) \S.*$|(?i) \d+ Yd Run", "")
                .str.replace(r" \((.+)\)", "")
                .fill_null(pl.col("text").str.extract(_VENDOR_SCRAMBLER_RE)),
            )
            .otherwise(None),
            # --- QB Names -----
            pass_player=_passer_from_text(),
        )
        .pipe(_espn_text.add_pass_names)
        # a scoring summary has no "to": "Drake Stoops 2 Yd pass from Dillon Gabriel (Zach Schmit Kick)"
        .with_columns(
            receiver_player=pl.coalesce(
                "receiver_player",
                pl.when(pl.col("pass") == True).then(
                    pl.col("text").str.extract(r"(?i)(.{0,25}) \d{0,2} Yd (?:TD )?pass")
                ),
            )
        )
        .with_columns(
            receiver_player=pl.col("receiver_player")
            .str.replace(r"(?i) &", "")
            .str.replace(r"(?i)A&M", "")
            # Strip a stray trailing team/state token only as the FINAL standalone
            # word -- anchored so it can't corrupt real names (" ST" used to eat the
            # " St" inside "Stewart" -> "ewart").
            .str.replace(r"(?i)\s(ST|GA|UL|FL|OH|NC)$", "")
            .str.replace(r'(?i) "', "")
            .str.replace(r"(?i) \\u00c9", "")
            .str.replace(r"(?i) fumbled,", "")
            .str.replace(r"(?i)\bthe (.+)", "")
            .str.replace(r"(?i)pass incomplete to", "")
            .str.replace(r"(?i)(.+)pass incomplete", "")
            .str.replace(r"(?i)pass incomplete", "")
            .str.replace(r"(?i) \((.+)\)", "")
            # 2025's vendor template continues past the receiver -- "to #3 A.Evans
            # III caught at ARK40", "to J.Hayes thrown TCU45", "thrown to UM20
            # broken up by #1 G.Smith" -- and none of the trims above knew those
            # clauses, so the capture ran on into them. The participant join hides
            # it on the site; the regex fallback is what produced the phantom
            # box-score rows in the first place, so it has to be right on its own.
            .str.replace(r"(?i)\s*(?:caught at|thrown|broken up|intended for|defended by)\b.*$", "")
            .str.strip_chars(),
            # --- Sack Names -----
            sack_players=_sack_names(),
        )
        .pipe(_clean_pass_targets)
    )


def _interceptor_from_text() -> pl.Expr:
    return (
        pl.when(pl.col("text").str.contains(r"(?i)yd interception return"))
        .then(
            _extract_player_name(
                pl.col("text"),
                r"(?i)(.{0,25} )\d{0,2} Yd Interception Return|(?i)(.{0,25} )\d{0,2} yd interception return",
            )
            .str.replace(r"return (.+)", "")
            .str.replace(r"(.+) intercepted", "")
            .str.replace(r"intercepted", "")
            .str.replace(r"Yd Interception Return", "")
            .str.replace(r"for a 1st down", "")
            .str.replace(r"(\d{1,2})", "")
            .str.replace(r"for a TD", "")
            .str.replace(r"at the (.+)", "")
            .str.replace(r" by ", ""),
        )
        # Narrative texts name the interceptor in two era-dependent
        # shapes: "pass intercepted by <Name> (TEAM)..." (older
        # seasons) and "pass intercepted <Name> return for ..."
        # (newer seasons, no "by"). Capture capitalized name tokens
        # with the case-toggle idiom so the lowercase tail (return/
        # for/at) terminates the name — the old `intercepted (.+)`
        # capture took the whole tail and missed the no-"by" era.
        # First token allows a bare initial ("S Castille", "M Tauiliili");
        # an optional "#NN " consumes NCAA-style jersey prefixes
        # ("intercepted by #3 J.Dugger").
        .when(pl.col("text").str.contains(r"(?i)intercepted"))
        .then(
            pl.coalesce(
                pl.col("text").str.extract(
                    r"(?i)intercepted by (?:#\d+\s+)?(?-i:([A-Z][\w'.\-]*(?:\s+[A-Z][\w'.\-]*){0,2}))",
                    1,
                ),
                # 2014-2024 also writes the result between the verb and the name:
                # "pass intercepted, touchback. Jacoby Glenn return for no gain",
                # "pass intercepted for a TD Lamarcus Farmer return for 22 yds",
                # "pass intercepted for a 1ST down Damontae Kazee return for 28 yds".
                pl.col("text").str.extract(
                    r"(?i)pass intercepted(?:,? touchback\.?| for a (?:td|1st down)|\.)? (?:#\d+\s+)?"
                    r"(?-i:([A-Z][\w'.\-]*(?:\s+[A-Z][\w'.\-]*){0,2}))",
                    1,
                ),
            ),
        )
        .otherwise(None)
    )


#: 2004 only: "Punt by Vinnie Burns (VT) returned 9 yards by Reggie Bush (USC) to the Trojans 27.", "Punt by Tom Malone
#: (USC) no return by Hokies.", "Trojans kickoff, touchback by Hokies.", "Aggies punt blocked, recovered by ...". A player
#: carries his team in parentheses; a bare name is a TEAM and is nobody's kick, punt or return.
_PUNT_BY_RE = r"^(?:\(\d{1,2}:\d{2}\) )?Punt by ([^()]{2,40}?) (?:\(|at the |no return)"
_RETURNED_BY_TAGGED_RE = r"returned (?:-?\d+ yards? )?by ([^(),]{2,40}?) \("
_TEAM_KICKOFF_RE = r"^[^,()\d]+ kickoff, (?:touchback|no return) by [^,()]+\.$"
_NO_RETURN_BY_TEAM_RE = r"no return by [^,()]+\.$"
_TEAM_PUNT_BLOCKED_RE = r"^[^,()\d]+ punt blocked, recovered"

#: The whole name in "returned by Roderick Rook-Chungong for 22 yards" or "fair catch by Jayson Foster, PENALTY GSU":
#: a fixed 25-character window cuts into the next word or stops short.
_NAME_WORD = r"\p{Lu}[\w.'\x{2019}\-]*"
_NAME_WORDS = rf"{_NAME_WORD}(?: (?:{_NAME_WORD}|de|la|van|von)){{1,3}}?"
_RETURNED_BY_RE = rf"(?:returned|fair catch) by ({_NAME_WORDS})(?: at the | for (?:a loss|a TD|no gain|-?\d)| to the |, PENALTY|, tackled|\.?$)"

#: 2008-24 text puts the recovering team's short name before the player: "recovered by KntSt Aaron Hull at the KntSt 39",
#: "recovered by UMass Steve Casali , return for 0 yards". The team is one the game's own spots use ("to the KntSt 39").
_RECOVERED_BY_TEAM_PLAYER_RE = rf"^([A-Z][\w&'.\-]*) ({_NAME_WORDS})(?:\s*,|\s{{2}}| at the | in the | for | to the | out-of| return| \p{{Lu}}\. | \[|\.?$)"
_RECOVERED_BY_TEAM_ONLY_RE = r"recovered by [A-Z][\w&'.\-]* (?:[A-Z][A-Z&.'\-]* )+(?-i:Penalty|PENALTY)\b"
_SPOT_TEAM_RE = r"\b(?:to|at) the ([A-Z][\w&'.\-]*) \d{1,2}\b"


def _recoverer_after_team() -> pl.Expr:
    """The player in "recovered by <team> <player>", null when the first word is not a team of this game."""
    # the first recovery only: a play printed twice names him again as "Lockett III,Sam"
    # 2023 runs into the next play: "SC DQ Smith Shotgun Leary,Devin pass", "NEV Brendon Lewis Lewis,Brendon rush"
    named = (
        pl.col("text")
        .str.extract(r"(?s)recovered by (.+)", 1)
        .str.replace(r"(?s)\s+(?:No Huddle|Shotgun|QB Keeper)\b.*", "")
        .str.replace(
            rf"(?s)\s+{_NAME_WORD}(?: (?:Jr\.?|Sr\.?|II|III|IV))?(?:, ?{_NAME_WORD}|,{_NAME_WORD} {_NAME_WORD}) (?:rush|pass|sacked)\b.*",
            "",
        )
    )
    team = named.str.extract(_RECOVERED_BY_TEAM_PLAYER_RE, 1)
    spots = pl.col("text").str.extract_all(_SPOT_TEAM_RE).list.join("|").str.join("|")
    return pl.when(
        pl.concat_str([pl.lit("|"), spots, pl.lit(" ")]).str.contains(
            pl.concat_str([pl.lit(" the "), team, pl.lit(" ")]), literal=True
        )
    ).then(named.str.extract(_RECOVERED_BY_TEAM_PLAYER_RE, 2))


def _credit_defenders_and_punts(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        sack_player1=pl.col("sack_players").str.replace(r"and (.+)", ""),
        sack_player2=pl.when(pl.col("sack_players").str.contains(r"and (.+)"))
        .then(pl.col("sack_players").str.replace(r"(.+) and", ""))
        .otherwise(None),
        # --- Interception Names -----
        interception_player=_interceptor_from_text(),
        # --- Pass Breakup Players ----
        pass_breakup_player=pl.when(pl.col("pass") == True)
        .then(
            pl.col("text")
            .str.extract(r"(?i)broken up by (.+)")
            .str.replace(r"(.+) broken up by", "")
            .str.replace(r"broken up by", "")
            .str.replace(r"Penalty(.+)", "")
            .str.replace(r"SOUTH FLORIDA", "")
            .str.replace(r"WEST VIRGINIA", "")
            .str.replace(r"MISSISSIPPI ST", "")
            .str.replace(r"CAMPBELL", "")
            .str.replace(r"COASTL CAROLINA", ""),
        )
        .otherwise(None),
        # --- Punter Names ----
        # The jersey-style clause ("#43 M.Chiumento punt 43 yards") is read
        # first; the windowed captures below are the pre-2025 phrasings. ESPN's
        # participants, when the game has them, overwrite either in
        # __join_participants -- the text name is the fallback.
        punter_player=pl.when(
            pl.col("type.text").str.contains("Punt"), pl.col("text").str.contains(_TEAM_PUNT_BLOCKED_RE) == False
        )
        .then(
            pl.coalesce(
                _espn_text.jersey_punter(),
                pl.col("text").str.extract(_PUNT_BY_RE, 1),
                _extract_player_name(
                    # "Silas Bolden 65 Yd Punt Return" names the returner, not the punter
                    pl.col("text").str.replace(_SHORT_PUNT_RETURN_RE, "").str.replace(_SHORT_BLOCKED_PUNT_RE, ""),
                    r"(?i)(.{0,30}) punt|(?i)Punt by (.{0,30})",
                )
                .str.replace(r"(?i) punt", "")
                .str.replace(r"(?i) for\b(.+)", "")
                .str.replace(r"(?i)Punt by ", "")
                .str.replace(r"(?i)\((.+)\)", "")
                .str.replace(r"(?i) returned \d+", "")
                .str.replace(r"(?i) returned", "")
                .str.replace(r"(?i) no return", ""),
            )
        )
        .otherwise(None),
        # --- Punt Returner Names ----
        punt_return_player=pl.when(
            pl.col("type.text").str.contains("Punt"), pl.col("text").str.contains(_NO_RETURN_BY_TEAM_RE) == False
        )
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_SHORT_PUNT_RETURN_RE, 1),
                pl.col("text").str.extract(_RETURNED_BY_TAGGED_RE, 1),
                pl.col("text").str.extract(_RETURNED_BY_RE, 1),
                # "#0 B.Inniss return 16 yards" / "fair catch by #21 R.Niblett"
                _espn_text.jersey_returner(),
                # the same clause with a name of any other shape: "#2 R.Vander Zee",
                # "#16 M.Beltran, Jr.", "Niblett,Ryan", 2005-07's "Brandon McLean"
                _espn_text.jersey_name(_espn_text.CLAUSE_RETURNER_RE),
                _extract_player_name(
                    pl.col("text"),
                    r"(?i), (.{0,25}) returns|(?i)fair catch by (.{0,25})|(?i), returned by (.{0,25})|(?i)yards by (.{0,30})|(?i) return by (.{0,25})",
                )
                .str.replace(r"(?i), ", "")
                .str.replace(r"(?i) returns", "")
                .str.replace(r"(?i) returned", "")
                .str.replace(r"(?i) return", "")
                .str.replace(r"(?i)fair catch by", "")
                .str.replace(r"(?i) at (.+)", "")
                .str.replace(r"(?i) for (.+)", "")
                .str.replace(r"(?i)(.+) by ", "")
                .str.replace(r"(?i) to (.+)", "")
                .str.replace(r"(?i)\((.+)\)", ""),
            )
        )
        .otherwise(None),
        # --- Punt Blocker Names ----
        punt_block_player=pl.when(pl.col("type.text").str.contains("Punt"))
        .then(
            _extract_player_name(pl.col("text"), r"(?i)punt blocked by (.{0,25})|(?i)blocked by(.+)")
            .str.replace(r"punt blocked by |for a(.+)", "")
            .str.replace(r"blocked by(.+)", "")
            .str.replace(r"blocked(.+)", "")
            .str.replace(r" for\b(.+)", "")
            .str.replace(r",(.+)", "")
            .str.replace(r"punt blocked by |for a(.+)", ""),
        )
        .otherwise(None),
    )


def _field_goal_blocker() -> pl.Expr:
    return (
        pl.when(pl.col("type.text").str.contains(r"(?i)Field Goal"))
        .then(
            pl.coalesce(
                pl.col("text").str.extract(
                    # Single spaces throughout, deliberately. ESPN writes
                    # "blocked by TEAM  Teu Kautai return for 12" when the block
                    # is credited to the team rather than a player: TEAM is the
                    # correct answer and the double space marks the start of the
                    # RETURN clause. With \s+ the optional team token swallowed
                    # "TEAM" and the capture ran on into the returner's name.
                    r"(?i)blocked by (?:(?-i:[A-Z]{2,6}) )?(?:#\d+ )?"
                    r"((?-i:[A-Z][\w'.\-]*(?:\s[A-Z][\w'.\-]*){1,2}))",
                    1,
                ),
                pl.col("text")
                .str.extract(r"(?i)blocked by (.{0,25})")
                .str.replace(r",(.+)", "")
                .str.replace(r"blocked by ", "")
                .str.replace(r"  (.)+", ""),
            )
        )
        .otherwise(None)
    )


def _field_goal_kicker() -> pl.Expr:
    return (
        pl.when(pl.col("type.text").str.contains(r"(?i)Field Goal"))
        .then(
            pl.coalesce(
                _espn_text.jersey_fg_kicker(),
                # multi-word surnames ("#92 J.Echeverria Lozano", "#81 A.De La Poza"),
                # stats.ncaa.org's "(00:00) Gilbert,Max field goal attempt" and 2005's
                # spelled-out "Bryan Hahnfeldt field goal attempt from 34 GOOD"
                _espn_text.jersey_name(_espn_text.CLAUSE_FG_KICKER_RE),
                # 2004-2009: "30 yard field goal by Eric Neihouse (ASU) is good."
                pl.col("text").str.extract(
                    r"(?i)yard field goal by (?:#\d+\s+)?(?-i:([A-Z][\w'.\-]*(?:\s+[A-Z][\w'.\-]*){0,2}))",
                    1,
                ),
                _extract_player_name(
                    pl.col("text"),
                    r"(?i)(.{0,25} )\d{0,2} yd field goal|(?i)(.{0,25} )\d{0,2} yd fg|(?i)(.{0,25} )\d{0,2} yard field goal",
                )
                .str.replace(r"(?i) Yd Field Goal|(?i)Yd FG |(?i)yd FG|(?i) yd FG", "")
                .str.replace(r"(\d{1,2})", ""),
            )
        )
        .otherwise(None)
    )


def _kickoff_returner() -> pl.Expr:
    return (
        pl.when(pl.col("type.text").str.contains(r"(?i)ickoff"), pl.col("text").str.contains(_TEAM_KICKOFF_RE) == False)
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_SHORT_KICKOFF_RETURN_RE, 1),
                pl.col("text").str.extract(_RETURNED_BY_RE, 1),
                _espn_text.jersey_returner(),
                # The same clause when the name is not "X.Surname" ("#10 J.Malau’ulu",
                # "#21 J.Washington lll", "#9 J.Ruffin, Jr.") or is stats.ncaa.org's
                # "Branch,Zachariah". Ahead of the legacy window, which reads "Jr." there.
                _espn_text.jersey_name(_espn_text.CLAUSE_RETURNER_RE),
                _extract_player_name(
                    pl.col("text"),
                    # "kickoff for 40 yds fair catch by Peyton Lewis at the TENN 2" (ESPN-plain)
                    r"(?i), (.{0,25}) return|(?i), (.{0,25}) fumble|(?i)returned by (.{0,25})|(?i)touchback by (.{0,25})|(?i)fair catch by (.{0,25})",
                )
                .str.replace(r", ", "")
                .str.replace(r"(?i) for .*", "")
                .str.replace(r"(?i) return|(?i) fumble|(?i) returned by|(?i)touchback by |(?i)fair catch by ", "")
                .str.replace(r"(?i) at the.*", "")
                .str.replace(r"(?i) to the.*", "")
                .str.replace(r"\((.+)\)(.+)", ""),
            )
        )
        .otherwise(None)
    )


def _credit_kick_returns(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            punt_block_player=pl.when(pl.col("type.text").str.contains(r"(?i)yd return of blocked punt"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.+) yd return of blocked")
                .str.replace(r"(?i)blocked|(?i)Blocked", "")
                .str.replace(r"(?i)\d+", "")
                .str.replace(r"(?i)yd return of", ""),
            )
            .otherwise(pl.col("punt_block_player")),
            # --- Punt Block Returner Names ----
            punt_block_return_player=pl.when(
                (pl.col("type.text").str.contains(r"Punt"))
                .and_(pl.col("text").str.contains(r"(?i)blocked"))
                .and_(pl.col("text").str.contains(r"(?i)return")),
            )
            .then(pl.col("text").str.extract(r"(?i)(.+) return"))
            .otherwise(None),
        )
        .with_columns(
            punt_block_return_player=pl.struct("punt_block_player", "punt_block_return_player").map_elements(
                lambda cols: (
                    cols["punt_block_return_player"]
                    .replace(r"(?i)(.+)blocked by", "")
                    .replace(str(pl.format(r"(?i)blocked by {}", cols["punt_block_player"])), "")
                    if cols["punt_block_return_player"] is not None
                    else None
                ),
                return_dtype=pl.Utf8,
            ),
        )
        .with_columns(
            punt_block_return_player=pl.col("punt_block_return_player")
            .str.replace(r"(?i)return(.+)", "")
            .str.replace(r"(?i)return", "")
            .str.replace(r"for a TD(.+)|for a SAFETY(.+)", "")
            .str.replace(r"(?i)blocked by ", "")
            .str.replace(r", ", ""),
            # --- Kickoff Names ----
            kickoff_player=pl.when(
                pl.col("type.text").str.contains(r"(?i)kickoff"), pl.col("text").str.contains(_TEAM_KICKOFF_RE) == False
            )
            .then(
                pl.coalesce(
                    _espn_text.jersey_kicker(),
                    # the 25 characters below cut into the clock of "(15:00) Sappington,Atticus kickoff 65 yards"
                    pl.col("text").str.extract(r"^\(\d{1,2}:\d{2}\) ([^#()]{2,40}?) kickoff -?\d", 1),
                    _extract_player_name(
                        # "Barion Brown 99 Yd Kickoff Return" names the returner, not the kicker
                        pl.col("text").str.replace(_SHORT_KICKOFF_RETURN_RE, ""),
                        r"(?i)(.{0,25}) kickoff|(.{0,25}) on-side",
                    ).str.replace(r"(?i) on-side| kickoff", ""),
                )
            )
            .otherwise(None),
            # --- Kickoff Returner Names ----
            kickoff_return_player=_kickoff_returner(),
            # --- Field Goal Kicker Names ----
            fg_kicker_player=_field_goal_kicker(),
            # --- Field Goal Blocker Names ----
            # Name-shaped capture first, legacy fixed-window chain as the fallback --
            # the same two-tier shape the recovered-by extraction already uses below.
            #
            # The window is (.{0,25}) and its cleanup trims at the first comma, which
            # cannot help when ESPN appends the NEXT play's text directly after the
            # name: "blocked by LaMareon James (00:07) Boomer,Colton field goal
            # attempt from 27 yards NO GOOD" yields "LaMareon James (00:07) Bo" --
            # exactly 25 characters, the window's ceiling, with the clock arriving
            # before any comma. 9 such rows in the published 2024 season and 1 in
            # 2023; the identical defect in fumble_recovered_player_name was already
            # cured by giving it a name-shaped pattern, so this follows suit rather
            # than adding another cleanup step to a chain of twenty.
            fg_block_player=_field_goal_blocker(),
            # --- Field Goal Returner Names ----
            fg_return_player=pl.when(
                (pl.col("type.text").str.contains(r"(?i)Field Goal"))
                .and_(pl.col("text").str.contains(r"(?i)blocked by|missed"))
                .and_(pl.col("text").str.contains(r"(?i)return")),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)  (.+)")
                .str.replace(r"(?i),(.+)", "")
                .str.replace(r"(?i)return ", "")
                .str.replace(r"(?i)returned ", "")
                .str.replace(r"(?i) for (.+)", "")
                .str.replace(r"(?i) for (.+)", ""),
            )
            .otherwise(None),
        )
    )


def _fumble_recovery_name_expr() -> pl.Expr:
    return (
        pl.when(
            (pl.col("text").str.contains(r"(?i)fumble")).and_(pl.col("text").str.contains(r"(?i)recovered by")),
        )
        .then(
            pl.col("text")
            .str.extract(r"(?i)recovered by(.{0,30})")
            .str.replace(r"(?i)for a 1ST down", "")
            .str.replace(r"(?i)for a 1st down", "")
            .str.replace(r"(?i)(.+)recovered", "")
            .str.replace(r"(?i)(.+) by", "")
            .str.replace(r"(?i), recove(.+)", "")
            .str.replace(r"(?i), re(.+)", "")
            .str.replace(r"(?i)a 1st down", "")
            .str.replace(r"(?i) a 1st down", "")
            .str.replace(r"(?i), for(.+)", "")
            .str.replace(r"(?i) for a", "")
            .str.replace(r"(?i) fo", "")
            .str.replace(r"(?i) , r", "")
            .str.replace(r"(?i), r", "")
            .str.replace(r"(?i)  (.+)", "")
            .str.replace(r"(?i) ,", "")
            .str.replace(r"(?i)penalty(.+)", "")
            .str.replace(r"(?i)for a 1ST down", "")
            .str.replace(r"(?i) at the.*", ""),
        )
        # "Shawn Robinson fumble Davon Hamilton 0 Yd Fumble Return": the second man has the ball
        .otherwise(pl.col("text").str.extract(_SHORT_FUMBLE_RE, 1).str.replace(r"^.*\bfumbled? ", ""))
    )


# Some ESPN summaries append a second rendering before the first clause ends.
# "recovered by NMSU Chris Bellamy PAVIA, Diego pass ..." has a recoverer.
# "recovered by ORST UIAGALELEI, DJ pass ..." has only the school.
_REPEATED_PASS = (
    r"(?i:recovered by)\s+[A-Z]{2,6}\s+"
    r"(?:([A-Z][\w'.\-]*(?:\s+[A-Z][\w'.\-]*){1,2})\s+)?"
    r"[A-Z][A-Z'.\-]+,\s+[A-Z][\w'.\-]*\s+pass\b"
)


def _recovery_name() -> pl.Expr:
    text = pl.col("text")
    return (
        pl.when((pl.col("type.text") == "Penalty") | text.str.contains(_RECOVERED_BY_TEAM_ONLY_RE))
        .then(None)
        .when(text.str.contains(_REPEATED_PASS))
        .then(text.str.extract(_REPEATED_PASS, 1))
        .otherwise(
            pl.coalesce(
                text.str.extract(_RECOVERED_BY_JERSEY_RE, 1),
                _recoverer_after_team(),
                text.str.extract(_RECOVERED_BY_NAME_RE, 1),
                pl.col("fumble_recovered_player"),
            )
        )
    )


def _credit_fumbles(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            fg_return_player=pl.when(
                (pl.col("type.text").is_in(["Missed Field Goal Return", "Missed Field Goal Return Touchdown"])),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.+)return")
                .str.replace(r"(?i) return", "")
                .str.replace(r"(?i)(.+),", ""),
            )
            .otherwise(pl.coalesce(pl.col("text").str.extract(_SHORT_BLOCKED_FG_RE, 1), pl.col("fg_return_player"))),
            # --- Fumble Recovery Names ----
            fumble_player=pl.when(pl.col("text").str.contains(r"(?i)fumble"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.{0,25} )fumble|(?i)(.{0,25} )fumble")
                .str.replace(r"(?i) fumble(.+)", "")
                .str.replace(r"(?i)fumble", "")
                .str.replace(r"(?i) yds", "")
                .str.replace(r"(?i) yd", "")
                .str.replace(r"(?i)yardline", "")
                .str.replace(r"(?i) yards|(?i) yard|(?i)for a TD|(?i)or a safety", "")
                .str.replace(r"(?i) for ", "")
                .str.replace(r"(?i) a safety", "")
                .str.replace(r"(?i)r no gain", "")
                .str.replace(r"(?i)(\d{1,2})", "")
                .str.replace(r", ", ""),
            )
            .otherwise(None),
        )
        .with_columns(
            # Name-shaped capture first (optional #NN jersey prefix, 1-3
            # capitalized tokens, case-toggle termination); the legacy
            # fragment capture is the fallback. Measured: 100% of sampled
            # name-set/id-null fumble rows were dirty fragment captures
            # ("o the UTAH Nate Johnson") that then failed the roster
            # attach; simulated fix lifts fumble credit joins 56% -> 79%.
            # _fumbler_name keeps "Yd", the recoverer and the subject of "X fumble by Y" out.
            fumble_player=pl.when(pl.col("type.text") == "Penalty")
            .then(None)
            .otherwise(_fumbler_name(pl.col("text"), pl.col("fumble_player"))),
            # --- Forced Fumble Names ----
            fumble_forced_player=pl.when(
                (pl.col("text").str.contains(r"(?i)fumble")).and_(pl.col("text").str.contains(r"(?i)forced by")),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)forced by(.{0,25})")
                .str.replace(r"(?i)(.+)forced by", "")
                .str.replace(r"(?i)forced by", "")
                .str.replace(r"(?i), recove(.+)", "")
                .str.replace(r"(?i), re(.+)", "")
                .str.replace(r"(?i), fo(.+)", "")
                .str.replace(r"(?i), r", "")
                .str.replace(r"(?i), ", "")
                .str.replace(r"(?i) at th.*", ""),
            )
            .otherwise(None),
        )
        .with_columns(
            fumble_forced_player=pl.when(pl.col("type.text") == "Penalty")
            .then(None)
            .otherwise(pl.col("fumble_forced_player")),
            # --- Fumble Recovered Names ----
            fumble_recovered_player=_fumble_recovery_name_expr(),
        )
        .with_columns(
            fumble_recovered_player=_recovery_name(),
        )
    )


def _publish_player_names(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        ## Extract player names. _strip_presentational_tokens runs HERE, at the one
        ## point every name column is finalized, so the direct
        ## .str.extract fallbacks (receiver 'to (.+)', the Passing
        ## Touchdown 'pass from(.+)') are covered too -- not just the
        ## ones routed through _extract_player_name.
        passer_player_name=_strip_presentational_tokens(pl.col("pass_player")),
        rusher_player_name=_strip_presentational_tokens(pl.col("rush_player")),
        receiver_player_name=_strip_presentational_tokens(pl.col("receiver_player")),
        sack_player_name=_strip_presentational_tokens(pl.col("sack_player1")),
        sack_player_name2=_strip_presentational_tokens(pl.col("sack_player2")),
        pass_breakup_player_name=_strip_presentational_tokens(pl.col("pass_breakup_player")),
        interception_player_name=_strip_presentational_tokens(pl.col("interception_player")),
        fg_kicker_player_name=_strip_presentational_tokens(pl.col("fg_kicker_player")),
        fg_block_player_name=_strip_presentational_tokens(pl.col("fg_block_player")),
        fg_return_player_name=_strip_presentational_tokens(pl.col("fg_return_player")),
        kickoff_player_name=_strip_presentational_tokens(pl.col("kickoff_player")),
        kickoff_return_player_name=_strip_presentational_tokens(pl.col("kickoff_return_player")),
        punter_player_name=_strip_presentational_tokens(pl.col("punter_player")),
        punt_block_player_name=_strip_presentational_tokens(pl.col("punt_block_player")),
        punt_return_player_name=_strip_presentational_tokens(pl.col("punt_return_player")),
        punt_block_return_player_name=_strip_presentational_tokens(pl.col("punt_block_return_player")),
        fumble_player_name=_strip_presentational_tokens(pl.col("fumble_player")),
        fumble_forced_player_name=_strip_presentational_tokens(pl.col("fumble_forced_player")),
        fumble_recovered_player_name=_strip_presentational_tokens(pl.col("fumble_recovered_player")),
    ).drop(
        [
            "rush_player",
            "receiver_player",
            "pass_player",
            "sack_player1",
            "sack_player2",
            "pass_breakup_player",
            "interception_player",
            "punter_player",
            "fg_kicker_player",
            "fg_block_player",
            "fg_return_player",
            "kickoff_player",
            "kickoff_return_player",
            "punt_return_player",
            "punt_block_player",
            "punt_block_return_player",
            "fumble_player",
            "fumble_forced_player",
            "fumble_recovered_player",
        ],
    )


def _credit_laterals(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        # A lateral is one row: "... pass complete short right to #12 D.Haughton caught at
        # TENN45, for 2 yards to the TENN39 lateral to #6 C.Nettles for 9 yards gain ...".
        # The catch, the carry and the return stay with the player who made them; the
        # first player to take a lateral is named here (nflfastR's lateral_receiver, as
        # in the NFL frame). 2004 files the recipient as the subject: "Jason Carter
        # (TA&M) took lateral and rushed for 2 yards." 2017-20 texts never name a
        # lateral. No lateral yards: since 2025 ESPN's per-carrier clauses do not add up
        # to the play's gain ("for 33 yards ... lateral to #1 D.Haskin for 29 yards
        # gain" on a 4-yard play).
        lateral_play=_ruling_text().str.contains(r"(?i)\blaterals?(?: back)? to\b|\btook lateral\b").fill_null(False),
        lateral_player_name=_strip_presentational_tokens(
            pl.coalesce(
                _ruling_text().str.extract(r"(?i)\blaterals?(?: back)? to (?:#\d+\s+)?(.{1,30})", 1),
                _ruling_text().str.extract(r"(?i)^(.{1,40}?) took lateral\b", 1),
            )
            # the name ends at the clause after it: "lateral to #2 N.Amachree, End Of Play"
            # (401866410), "lateral to WKU for 0 yards" (401864432, a team placeholder)
            .str.replace(r"(?:(?i:\s+for\b|\s+to the\b)|,\s*(?:End\b|[a-z\d])|,\s*$).*$", "")
            .str.replace(r"(?i)\s+(?:touchdown|fumbled?)\b.*$", "")
            .str.replace(r"\s*\(.*$", "")
            # a placeholder, not a player: "lateral to N/A", "lateral to Team", "lateral to WKU"
            .str.replace(r"^\s*(?:N/?A|(?i:team)|[A-Z]{2,5})\s*$", "")
        ),
    )


def _sacks_and_interceptions() -> dict[str, pl.Expr]:
    return {
        # --- Sacks -----
        "sack": pl.when(pl.col("type.text").is_in(["Sack"]))
        .then(True)
        .when(
            (
                pl.col("type.text").is_in(
                    [
                        "Fumble Recovery (Opponent)",
                        "Fumble Recovery (Opponent) Touchdown",
                        "Fumble Recovery (Own)",
                        "Fumble Recovery (Own) Touchdown",
                    ],
                )
            )
            .and_(pl.col("pass") == True)
            .and_(pl.col("text").str.contains("(?i)sacked")),
        )
        .then(True)
        .when((pl.col("type.text").is_in(["Safety"])).and_(pl.col("text").str.contains("(?i)sacked")))
        .then(True)
        .otherwise(False),
        # --- Interceptions ------
        # A pick whose returner then fumbled, typed a fumble recovery, is an interception
        # too, and not a completion below (2005 and 2025: 19 rows booked a completion)
        "int": pl.col("type.text").is_in(["Interception Return", "Interception Return Touchdown"])
        | _fumble_recovery_pick(),  # also the pick fumbled back into the passer's own TD (401013365)
        "int_td": pl.col("type.text").is_in(["Interception Return Touchdown"]),
    }


def _pass_completion() -> pl.Expr:
    # each type arm needs ``pass``: a run ``_type_espn_scored_rows`` retyped "Passing Touchdown"
    # stays a rush, with no completion, attempt or target (NM-0293)
    return (
        pl.when(
            pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Passing Touchdown"])
            & (pl.col("pass") == True),
        )
        .then(True)
        # A completion on a penalty play COUNTS when the play stood
        # (penalty_no_play False). ESPN's box includes these; measured
        # against the team box this is a +0.1 to +0.4pp monotone gain
        # in every season, never negative. Nullified plays stay
        # excluded -- counting those is catastrophic in every season.
        .when(
            (pl.col("type.text") == "Penalty")
            .and_(pl.col("text").str.contains(r"(?i)pass complete"))
            .and_(pl.col("penalty_no_play") == False)
            .and_(pl.col("pass") == True),
        )
        .then(True)
        .when(
            (
                pl.col("type.text").is_in(
                    [
                        "Fumble Recovery (Opponent)",
                        "Fumble Recovery (Opponent) Touchdown",
                        "Fumble Recovery (Own)",
                        "Fumble Recovery (Own) Touchdown",
                    ],
                )
            )
            .and_(pl.col("pass") == True)
            .and_(pl.col("text").str.contains("(?i)sacked") == False)
            .and_(~_fumble_recovery_pick()),
        )
        .then(True)
        .when(
            (pl.col("type.text") == "Fumble")
            .and_(pl.col("text").str.contains("(?i)pass complete"))
            .and_(pl.col("pass") == True)
        )
        .then(True)
        # A catch downed in the passer's own end zone, typed "Safety" by ESPN or by ``_safeties_and_tries``,
        # was an attempt and a target but no completion ("D.Hall for a loss of 4 yards for a SAFETY", 400935245).
        .when(
            (pl.col("type.text") == "Safety")
            .and_(pl.col("pass") == True)
            .and_(pl.col("penalty_no_play").fill_null(False) == False)
            .and_(_ruling_text().str.contains(_COMPLETE_RE))
            .and_(_catch_wiped_out() == False),
        )
        .then(True)
        .otherwise(False)
    )


def _pass_attempts_and_targets() -> dict[str, pl.Expr]:
    return {
        # A grounded throw ESPN types "Sack" is a sack, not an attempt or a target, though the vendor text
        # calls it "pass incomplete short middle ... Intentional Grounding" (401757284). ESPN's 2025-26 box
        # leaves it out of the attempts in 119 of 130 team games and counts it in 5. nflfastR books an NFL
        # grounding as an incomplete attempt; college scoring does not.
        "pass_attempt": pl.when(
            pl.col("type.text").is_in(
                ["Pass Reception", "Pass Completion", "Passing Touchdown", "Pass Incompletion"],
            )
            & (pl.col("pass") == True),
        )
        .then(True)
        .when(
            (
                pl.col("type.text").is_in(
                    [
                        "Fumble Recovery (Opponent)",
                        "Fumble Recovery (Opponent) Touchdown",
                        "Fumble Recovery (Own)",
                        "Fumble Recovery (Own) Touchdown",
                    ],
                )
            )
            .and_(pl.col("pass") == True)
            .and_(pl.col("text").str.contains("(?i)sacked") == False),
        )
        .then(True)
        .when(
            (pl.col("pass") == True)
            .and_(pl.col("text").str.contains("(?i)sacked") == False)
            .and_(pl.col("type.text") != "Sack")
        )
        .then(True)
        .otherwise(False),
        "target": pl.when(
            pl.col("type.text").is_in(
                ["Pass Reception", "Pass Completion", "Passing Touchdown", "Pass Incompletion"],
            )
            & (pl.col("pass") == True),
        )
        .then(True)
        .when(
            (
                pl.col("type.text").is_in(
                    [
                        "Fumble Recovery (Opponent)",
                        "Fumble Recovery (Opponent) Touchdown",
                        "Fumble Recovery (Own)",
                        "Fumble Recovery (Own) Touchdown",
                    ],
                )
            )
            .and_(pl.col("pass") == True)
            .and_(pl.col("text").str.contains("(?i)sacked") == False),
        )
        .then(True)
        .when(
            (pl.col("pass") == True)
            .and_(pl.col("text").str.contains("(?i)sacked") == False)
            .and_(pl.col("type.text") != "Sack")
        )
        .then(True)
        .otherwise(False),
        "pass_breakup": pl.when(pl.col("text").str.contains("(?i)broken up by")).then(True).otherwise(False),
    }


def _touchdown_flags() -> dict[str, pl.Expr]:
    return {
        # --- Pass/Rush TDs ------
        # ESPN keeps the "Passing Touchdown" / "Rushing Touchdown" label
        # on a play it also says was wiped out, so gating `td_play`
        # alone is not enough -- the label branch below would still fire.
        # Measured on 2025: 15 `pass_td` and 15 `rush_td` on negated
        # plays, every one of them reaching a player leaderboard, where
        # `summarize_passer` sums `pass_td` straight into `passing_td`.
        # A return touchdown is not the offense's: "Interception Return Touchdown"
        # rows carry pass = True (a pass was thrown) and td_play = True (the text
        # says touchdown), so the text branch below credited the passer with the
        # touchdown -- 26 of 26 interception-return and 13 of 13 opponent-fumble-
        # recovery touchdowns in the 2004-2026 sweep sample -- and summarize_passer
        # summed them into passing_td. cfbfastR sets pass_td / rush_td from the
        # "Passing Touchdown" / "Rushing Touchdown" labels alone; the text branch is
        # kept for the generic labels of 2004-2013 ("Pass Completion" with "for a 44
        # yard touchdown") but never for a return, fumble, kick or defensive type.
        # ESPN's type alone does not catch every return TD: 2005-2007 pick-sixes
        # are labeled "Passing Touchdown", so the text -- which says the ball was
        # intercepted or lost and THEN scored -- gates ahead of the label (O3).
        "pass_td": pl.when(_touchdown_negated())
        .then(False)
        .when(_espn_text.returned_for_touchdown("text"))
        .then(False)
        .when(pl.col("type.text").is_in(["Passing Touchdown"]))
        .then(True)
        .when(pl.col("type.text").str.contains(_NOT_OFFENSE_TD_TYPE_RE))
        .then(False)
        .when((pl.col("pass") == True).and_(pl.col("td_play") == True))
        .then(True)
        .otherwise(False),
        "rush_td": pl.when(_touchdown_negated())
        .then(False)
        .when(_espn_text.returned_for_touchdown("text"))
        .then(False)
        .when(pl.col("type.text").is_in(["Rushing Touchdown"]))
        .then(True)
        .when(pl.col("type.text").str.contains(_NOT_OFFENSE_TD_TYPE_RE))
        .then(False)
        # a run ESPN typed "Penalty": its touchdown did not stand
        .when(pl.col("type.text") == "Penalty")
        .then(False)
        .when((pl.col("rush") == True).and_(pl.col("td_play") == True))
        .then(True)
        .otherwise(False),
    }


_ON_DOWNS_RE = r"(?i)turnover on downs"
#: The call a review overturned, which follows the ruling.
_OVERTURNED_CALL_RE = r"(?is)\(original play:.*$"
#: A fumble the feed names no recovery for that went out of bounds on a failed fourth down.
_FUMBLED_OUT_ON_DOWNS_RE = r"(?i)fumbled.*out of bounds.*turnover on downs"


#: The 2004-13 feed's enforced foul: "Nevada penalty 15 yard personal foul accepted." It says "for a 1ST
#: down" on some, mostly where a play gained yards first.
_ACCEPTED_FOUL_RE = r"(?i)\bpenalty \d+ yards? .*\baccepted\b"
#: Fouls by a defense that can give a first down short of the line to gain, in that feed's words ("DH", "DPI").
_AUTOMATIC_FOUL_RE = (
    r"(?i)personal foul|rough(?:ing|ness)|holding|face ?mask|unsportsmanlike|horse collar|use of hands|\bD(?:PI|H)\b"
)


def _foul_gave_a_first_down() -> pl.Expr:
    """A defensive foul in the 2005-13 wording that gave the offense a first down.

    Most of these texts name the yards and "accepted" but no first down, so ``penalty_1st_conv`` is
    false, and ESPN's box counts them. Scored on every 2006-13 game with ESPN's total:

    * A foul that reaches the line to gain: 5,140 rows typed Penalty went uncounted, and the 4,005 team
      games that hold one matched ESPN 6.7% of the time. With them counted, 62.7%.
    * A personal foul or another automatic first down that stops short of it ("penalty 4 yard Roughing
      Passer" on 3rd & 6, 323360061092): 502 rows, and their 489 team games go from 12.5% to 63.0%.

    The offense's next snap has to be a first down, so a foul that only shortened the distance is out. On
    1st down that says nothing about a short foul, so the second kind is read from 2nd down on.
    """
    c = pl.col
    gain = pl.when(c("penalty_no_play") == True).then(0).otherwise(c("statYardage").fill_null(0))  # noqa: E712
    automatic = (
        c("text").str.contains(_AUTOMATIC_FOUL_RE)
        & (c("start.down") > 1)
        & (_next_real_play("drive.id") == c("drive.id"))
    )
    return (
        c("text").str.contains(_ACCEPTED_FOUL_RE)
        & (c("penalized_team") == c("def_pos_team"))
        & ~c("penalty_declined")
        & ~c("penalty_offset")
        & ~c("scoringPlay")
        & ~c("punt")
        & c("start.down").is_between(1, 4)
        & (c("start.distance") > 0)
        & (c("yds_penalty").abs() > 0)
        & ((gain + c("yds_penalty").abs() >= c("start.distance")) | automatic)
        & (_next_real_play("start.pos_team.id") == c("start.pos_team.id"))
        & (_next_real_play("start.down") == 1)
    ).fill_null(False)


def _ball_lost_on_downs() -> pl.Expr:
    """A failed fourth down that the yardage alone does not show.

    ``statYardage < start.distance`` misses two shapes. The 2025 vendor feed types a carry
    fumbled out of bounds "Fumble", never a normal play (401757314393, 11 yards on 4th & 19,
    "TURNOVER ON DOWNS"), and the feed can store a loss without its sign, so it reads as a gain
    past the line ("run for loss of 3 yds" is ``3``, 401520307101859001; a loss of 1 on 4th & 1 is
    ``1``, 401415620104966101). The second needs the next snap: the other team's 1st down where this
    play ended, gained or lost, with no fumble or first down in the text.
    """
    c = pl.col
    nxt = _next_real_play
    ruling = c("text").str.replace(_OVERTURNED_CALL_RE, "")
    failed = (
        c("type.text").is_in([*normalplay, "Fumble"])
        & (c("start.down") == 4)
        & (c("start.pos_team.id") != c("end.pos_team.id"))
        & ~c("scoringPlay")
        & ~c("punt")
        & ~c("penalty_1st_conv")
        & ~c("penalty_no_play")
    )
    snapped = 100 - c("start.yardsToEndzone")
    taken_there = (
        (nxt("start.pos_team.id") == c("end.pos_team.id"))
        & (nxt("start.down") == 1)
        & _in_same_half(nxt)
        & (nxt("start.yardsToEndzone") == c("end.yardsToEndzone"))
        & (((c("end.yardsToEndzone") - snapped).abs() - c("statYardage").abs()).abs() <= 2)
        # a gain, then a fumble the other team has, is a lost fumble; "1ST DOWN" is a conversion
        & ~ruling.str.contains(r"(?i)fumbl|\b1st down\b")
    )
    return (failed & (ruling.str.contains(_ON_DOWNS_RE) | taken_there)).fill_null(False)


def _turnovers_and_kicks() -> dict[str, pl.Expr]:
    return {
        # --- Change of possession via turnover
        "turnover_vec": pl.col("type.text").is_in(turnover_vec),
        "offense_score_play": pl.col("type.text").is_in(offense_score_vec),
        "defense_score_play": pl.col("type.text").is_in(defense_score_vec),
        "downs_turnover": pl.when(
            (pl.col("type.text").is_in(normalplay))
            .and_(pl.col("statYardage") < pl.col("start.distance"))
            .and_(pl.col("start.down") == 4)
            .and_(pl.col("penalty_1st_conv") == False),
        )
        .then(True)
        .otherwise(False),
        # --- Touchdowns ----
        "scoring_play": pl.col("type.text").is_in(scores_vec),
        # Two text styles: "punt for 43 yards" (through 2024) and the 2025 vendor
        # template's jersey style, "#43 M.Chiumento punt 43 yards to the OSU36".
        # "punt for a loss of 12 yards" is a punt that ended 12 yards BEHIND the line of
        # scrimmage, which ESPN's own field position confirms (7 of the 9 rows in a
        # 2004-2026 sample that state no return: the next snap is exactly N yards behind
        # the punt spot). cfbfastR reads the same clause unsigned (R/helper_pbp_add_yardage.R
        # :235-240), so published +12 punts are a shared defect, reported for the R side.
        "yds_punted": pl.coalesce(_punt_for_yards(), _espn_text.jersey_punt_yards()),
        "yds_punt_gained": pl.when(pl.col("punt") == True).then(pl.col("statYardage")).otherwise(None),
        # a kick a penalty wiped out (NO PLAY) is no attempt, as nflverse's field_goal_attempt
        "fg_attempt": pl.when(
            (pl.col("type.text").str.contains(r"(?i)Field Goal")).or_(
                pl.col("text").str.contains(r"(?i)Field Goal"),
            )
            & (_no_play_kick() == False),
        )
        .then(True)
        .otherwise(False),
        "fg_made": _fg_made() & (_no_play_kick() == False),
        # "47 Yd Field Goal Good" (through 2024) or the jersey style's "field goal
        # attempt from 26 yards GOOD" / "NO GOOD" / "BLOCKED" (2025).
        "yds_fg": pl.coalesce(
            pl.col("text")
            .str.extract(
                r"(?i)(\d+)\s?Yd Field|(?i)(\d+)\s?YD FG|(?i)(\d+)\s?Yard FG|(?i)(\d+)\s?Field|(?i)(\d+)\s?Yards? Field",
                0,
            )
            .str.extract(r"(\d+)")
            .cast(pl.Int32),
            _espn_text.jersey_fg_yards(),
        ),
    }


def _point_after_mask(play_df: pl.DataFrame, summary: list[dict]) -> pl.Expr:
    """Eligible bundled or standalone tries, excluding mandatory shootout attempts."""
    pat_mask = pl.lit(False)
    if "pointAfterAttempt.text" in play_df.columns:
        label = pl.col("pointAfterAttempt.text").cast(pl.String).str.strip_chars()
        pat_mask = (~label.is_in(["", "Not Available"])) | (
            (label == "Not Available") & _try_evidence(play_df, summary)
        )
    for c in ("extra_point_result", "two_point_conv_result"):
        if c in play_df.columns:
            pat_mask = pat_mask | pl.col(c).is_not_null()
    # Pre-2014 games carry no pointAfterAttempt / extra_point_result columns and
    # instead represent the PAT as a SEPARATE play row ("Extra Point Good",
    # "Two-Point Conversion Good", ...). Detect those by play type so the
    # decision surface covers older games too. (On those separate rows
    # pos_score_diff_start is already the post-TD score and pass_td/rush_td are
    # False, so the +6 post-TD adjustment below correctly does not apply.)
    for tcol in ("type.text", "play_type", "type"):
        if tcol in play_df.columns:
            pat_mask = pat_mask | pl.col(tcol).cast(pl.Utf8).str.contains(r"(?i)extra point|two.?point")
            break
    # a two-point shootout attempt is not a choice: there is no kick to weigh it against
    if {"period.number", "type.text"}.issubset(play_df.columns):
        shootout = _ot_no_touchdown_before(play_df.columns) & pl.col("type.text").is_in(_TRY_TYPES)
        pat_mask = pat_mask & ~shootout.fill_null(False)
    return pat_mask


def _kickoff_punt_flags(play_df: pl.DataFrame) -> pl.DataFrame:
    """Kickoff outcomes and punts, after base kickoff and scoring flags exist."""
    return play_df.with_columns(
        kickoff_tb=pl.when((pl.col("text").str.contains("(?i)touchback")).and_(pl.col("kickoff_play") == True))
        .then(True)
        # 2018+ NCAA rule: a fair catch of a kickoff between the goal line and
        # the receiver's 25 is a touchback (ball spotted at the 25). Gated on
        # season so it does not mis-place pre-rule fair-caught kickoffs.
        # (0.36-live applied this ungated; the season gate is the correctness
        # refinement. Confirm the 2018 cutoff if porting to other rulebooks.)
        # Rule 6-5-1: a catch BEYOND the 25 is dead at the spot, not a touchback.
        # ESPN's next snap agrees on 142 of 144 clean 2018-2025 catches beyond the
        # 25 (of the other two, one snaps 5 yards short and one ends the half); no
        # stated spot keeps the touchback (9 of 9 such rows snap at the 25, once the
        # five "illegal fair catch signal" fouls, which are not catches, are left out).
        .when(
            _is_fair_catch()
            .and_(pl.col("kickoff_play") == True)
            .and_(pl.col("season") >= CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM)
            .and_((_fair_catch_spot() > 25).fill_null(False) == False),
        )
        .then(True)
        .when((pl.col("text").str.contains("(?i)kickoff$")).and_(pl.col("kickoff_play") == True))
        .then(True)
        .otherwise(False),
        kickoff_onside=pl.when(
            (pl.col("text").str.contains("(?i)on-side|(?i)onside|(?i)on side")).and_(
                pl.col("kickoff_play") == True,
            ),
        )
        .then(True)
        .otherwise(False),
        # An "out of bounds" written after a return clause is the returner stepping
        # out, not the kick -- "returned by Tim Crawley for 22 yards to the SJSt 36,
        # tackled by Stan Sedberry out-of-bounds" (2013), "#0 B.Inniss return 16 yards
        # to the TEX48 (#81 N.Townsend), out of bounds" (2025) -- and a kick that goes
        # out of bounds is never returned. 161 of the 1,529 kick and punt rows with the
        # token in a 2004-2024 sample say "return" first.
        kickoff_oob=_kick_went_out(pl.col("kickoff_play") == True),
        kickoff_fair_catch=pl.when(
            _is_fair_catch().and_(
                pl.col("kickoff_play") == True,
            ),
        )
        .then(True)
        .otherwise(False),
        kickoff_downed=pl.when((pl.col("text").str.contains("(?i)downed")).and_(pl.col("kickoff_play") == True))
        .then(True)
        .otherwise(False),
        kick_play=pl.col("text").str.contains("(?i)kick|(?i)kickoff"),
        kickoff_safety=pl.when(
            (pl.col("text").str.contains("(?i)kickoff")).and_(
                pl.col("safety") == True,
                pl.col("type.text").is_in(["Blocked Punt", "Penalty"]) == False,
            ),
        )
        .then(True)
        .otherwise(False),
        # --- Punts----
        # a blocked punt out of the end zone is typed "Safety": the kick still happened (66 rows). Not
        # "On a punt, ball is snapped through the endzone", where it did not.
        punt=pl.col("type.text").is_in(punt_vec)
        | ((pl.col("type.text") == "Safety") & pl.col("text").str.contains(r"(?i)\bpunt (?:blocked|for|-?\d)"))
        # still typed "Penalty": the kicker was fouled and his team kept the ball
        | (_penalty_typed_snap() & _ruling_text().str.contains(_VENDOR_PUNT_RE)).fill_null(False),
        punt_play=pl.col("text").str.contains("(?i)punt"),
    ).with_columns(
        punt_tb=pl.when((pl.col("text").str.contains("(?i)touchback")).and_(pl.col("punt") == True))
        .then(True)
        .otherwise(False),
        punt_oob=_kick_went_out(pl.col("punt") == True),
        punt_fair_catch=pl.when(
            (pl.col("text").str.contains("(?i)fair catch|(?i)fair caught")).and_(pl.col("punt") == True),
        )
        .then(True)
        .otherwise(False),
        punt_downed=pl.when((pl.col("text").str.contains("(?i)downed")).and_(pl.col("punt") == True))
        .then(True)
        .otherwise(False),
        punt_safety=pl.when((pl.col("text").str.contains("(?i)punt")).and_(pl.col("safety") == True))
        .then(True)
        .otherwise(False),
        punt_blocked=pl.when((pl.col("text").str.contains("(?i)blocked")).and_(pl.col("punt") == True))
        .then(True)
        .otherwise(False),
        penalty_safety=pl.when((pl.col("type.text").is_in(["Penalty"])).and_(pl.col("safety") == True))
        .then(True)
        .otherwise(False),
    )


def _fumble_pass_evidence() -> pl.Expr:
    """A play labeled by its fumble can still be an attempted pass or strip-sack."""
    return (
        (pl.col("type.text") == "Fumble Recovery (Own)")
        .and_(
            pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
        )
        .or_((pl.col("type.text") == "Fumble Recovery (Own)").and_(pl.col("text").str.contains("(?i)sacked")))
        .or_(
            (pl.col("type.text") == "Fumble Recovery (Own) Touchdown").and_(
                pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
            ),
        )
        .or_(
            (pl.col("type.text") == "Fumble Recovery (Own) Touchdown").and_(
                pl.col("text").str.contains("(?i)sacked"),
            ),
        )
        .or_(
            (pl.col("type.text") == "Fumble Recovery (Opponent)").and_(
                pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
            ),
        )
        .or_(
            (pl.col("type.text") == "Fumble Recovery (Opponent)").and_(
                pl.col("text").str.contains("(?i)sacked"),
            ),
        )
        .or_(
            (pl.col("type.text") == "Fumble Recovery (Opponent) Touchdown").and_(
                pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
            ),
        )
        # a strip-sack returned for a score is a pass play, as it is on every other
        # fumble type (2011: 312460025139 and 312462638135 were neither pass nor sack)
        .or_(
            (pl.col("type.text") == "Fumble Recovery (Opponent) Touchdown").and_(
                pl.col("text").str.contains("(?i)sacked"),
            ),
        )
        .or_(
            (pl.col("type.text") == "Fumble Return Touchdown").and_(
                pl.col("text").str.contains(r"(?i)pass complete|pass incomplete"),
            ),
        )
        .or_(
            (pl.col("type.text") == "Fumble Return Touchdown").and_(pl.col("text").str.contains("(?i)sacked")),
        )
        # 2025+ ESPN type for a fumble with no recovery (out of bounds)
        .or_(
            (pl.col("type.text") == "Fumble").and_(
                pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
            ),
        )
        # Yahoo, Fox and CBS completions typed by the fumble that followed
        .or_(
            pl.col("type.text").str.contains("Fumble")
            & pl.col("text").str.contains(_VENDOR_COMPLETE_RE)
            & (pl.col("text").str.contains(r"(?i)\bkicks\b|\bpunt(?:s|ed)\b") == False)
        )
    )


def _pass_flag() -> pl.Expr:
    """Resolve pass evidence before sack and rush/pass conflict handling."""
    return (
        pl.when(
            (
                pl.col("type.text").is_in(
                    [
                        "Pass Reception",
                        "Pass Completion",
                        "Passing Touchdown",
                        "Sack",
                        "Pass",
                        "Interception",
                        "Pass Interception Return",
                        "Interception Return Touchdown",
                        "Pass Incompletion",
                        "Sack Touchdown",
                        "Interception Return",
                    ],
                )
            )
            # the text literals fold case, as cfbfastR's ignore_case does (C-L16)
            .or_((pl.col("type.text") == "Safety").and_(pl.col("text").str.contains("(?i)sacked")))
            .or_((pl.col("type.text") == "Safety").and_(pl.col("text").str.contains("(?i)pass complete")))
            .or_(
                (pl.col("type.text") == "Safety")
                & pl.col("text").str.contains(_VENDOR_COMPLETE_RE)
                & (_catch_wiped_out() == False)
            )
            .or_(_fumble_pass_evidence())
            # Interception plays are pass attempts. The branches above
            # only catch them in the 2005 and 2014+ text formats; 2004
            # and 2006-2013 interception rows shipped with pass=False
            # (measured: season flag-rate 0.0 there vs 1.0 elsewhere;
            # 12,890 rows -- the int_implies_pass definitional WARN).
            .or_(
                pl.col("type.text")
                .is_in(
                    [
                        "Interception Return",
                        "Interception Return Touchdown",
                        "Pass Interception",
                        "Pass Interception Return",
                    ],
                )
                .and_(pl.col("text").str.contains(r"(?i)intercept")),
            )
            .or_(_penalty_typed_pass()),
        )
        .then(True)
        .otherwise(False)
        .alias("pass")
    )


def _rush_flag() -> pl.Expr:
    return (
        pl.when(
            (pl.col("type.text") == "Rush")
            .or_(pl.col("type.text") == "Rushing Touchdown")
            .or_(
                (
                    pl.col("type.text").is_in(
                        [
                            "Safety",
                            "Fumble Recovery (Opponent)",
                            "Fumble Recovery (Opponent) Touchdown",
                            "Fumble Recovery (Own)",
                            "Fumble Recovery (Own) Touchdown",
                            "Fumble Return Touchdown",
                            "Fumble",
                        ],
                    )
                )
                # 2025+ ESPN writes "rush right for 6 yards gain" (and stats crews
                # "rush middle , fumble by"); "run for" alone left 435 FBS scrimmage
                # fumbles in 2025 neither rush nor pass. Case-sensitive on purpose:
                # "(X Run for Two-Point Conversion)" is a try, not this play.
                .and_(
                    pl.col("text").str.contains(r"run for|\brush (?:(?:left|right|middle) )?(?:for\b|,)")
                    # only up to the fumble: "FUMBLES (aborted). Fumble RECOVERED by WAS-W.Rogers at WST 22.
                    # W.Rogers rushed for -5 yards" tells what came after it
                    | pl.col("text")
                    .str.replace(r"(?is)\bfumble.*$", "")
                    .str.contains("|".join((_RUN_WITH_HOLE_RE, _VENDOR_RUN_RE, _VENDOR_RUN_NO_GAIN_RE)))
                ),
            )
            # a run ESPN types "Penalty" because its accepted foul is enforced: the vendor text writes the
            # run's credited yards in parentheses ("A.Gray rush left for 59 yards gain (10) ... PENALTY"),
            # and ESPN's box counts the carry (401762442). Not a NO PLAY.
            .or_(_penalty_typed_run()),
        )
        .then(True)
        .otherwise(False)
        .alias("rush")
    )


# Preserve historical first-match precedence even where foul patterns overlap.
_PENALTY_DETAIL_RULES = (
    ("(?i)roughing (?:the )?passer", "Roughing the Passer"),
    ("(?i)offensive holding", "Offensive Holding"),
    # inter?ference: ESPN ships a literal "Inteference" typo
    ("(?i)pass inter?ference", "Pass Interference"),
    ("(?i)encroachment", "Encroachment"),
    ("(?i)defensive pass inter?ference", "Defensive Pass Interference"),
    ("(?i)offensive pass inter?ference", "Offensive Pass Interference"),
    ("(?i)illegal procedure", "Illegal Procedure"),
    ("(?i)defensive holding", "Defensive Holding"),
    ("(?i)holding", "Holding"),
    ("(?i)offensive off-?side|(?i)off-?side offense", "Offensive Offside"),
    ("(?i)defensive off-?side|(?i)off-?side defense", "Defensive Offside"),
    # off-?side: hyphenated vendor spelling ("off-side") observed 44x in 2025
    ("(?i)off-?side", "Offside"),
    ("(?i)(?:illegal|invalid) fair catch signal", "Illegal Fair Catch Signal"),
    (r"(?i)illegal bat(?:ting)?\b", "Illegal Batting"),
    ("(?i)neutral zone infraction", "Neutral Zone Infraction"),
    # inelgible: another literal vendor typo
    ("(?i)inel[ei]gible downfield|(?i)inelgible downfield", "Ineligible Downfield"),
    ("(?i)illegal use of hands", "Illegal Use of Hands"),
    ("(?i)kickoff out of bounds|(?i)kickoff out-of-bounds", "Kickoff Out of Bounds"),
    ("(?i)12 men on the field", "12 Men on the Field"),
    ("(?i)block(?:ing)? below (?:the )?waist", "Block Below the Waist"),
    ("(?i)chop block", "Chop Block"),
    ("(?i)illegal block|(?i)low block", "Illegal Block"),
    ("(?i)personal foul", "Personal Foul"),
    ("(?i)false start", "False Start"),
    ("(?i)substitution infraction|(?i)illegal substitution", "Substitution Infraction"),
    ("(?i)illegal formation", "Illegal Formation"),
    # prefix covers "Illegal Touching" / "Illegal Touch Pass" / "Illegal Touch-Pass"
    ("(?i)illegal touch", "Illegal Touching"),
    ("(?i)sideline inter?ference", "Sideline Interference"),
    ("(?i)clipping", "Clipping"),
    ("(?i)sideline infraction", "Sideline Infraction"),
    ("(?i)crackback", "Crackback"),
    ("(?i)illegal snap", "Illegal Snap"),
    ("(?i)illegal helmet contact", "Illegal Helmet Contact"),
    ("(?i)roughing holder", "Roughing the Holder"),
    ("(?i)horse collar tackle", "Horse Collar Tackle"),
    ("(?i)illegal participation", "Illegal Participation"),
    ("(?i)tripping", "Tripping"),
    ("(?i)illegal shift", "Illegal Shift"),
    ("(?i)illegal motion", "Illegal Motion"),
    ("(?i)roughing (?:the )?kicker", "Roughing the Kicker"),
    ("(?i)delay of game", "Delay of Game"),
    ("(?i)targeting", "Targeting"),
    ("(?i)face mask", "Face Mask"),
    ("(?i)illegal forward pass", "Illegal Forward Pass"),
    ("(?i)intentional grounding", "Intentional Grounding"),
    ("(?i)illegal kicking", "Illegal Kicking"),
    ("(?i)illegal conduct", "Illegal Conduct"),
    ("(?i)kick catching interference", "Kick Catch Interference"),
    ("(?i)kick catch interference", "Kick Catch Interference"),
    ("(?i)unnecessary roughness", "Unnecessary Roughness"),
    ("(?i)Penalty, UR", "Unnecessary Roughness"),
    ("(?i)roughing the snapper", "Roughing the Snapper"),
    ("(?i)illegal blindside block", "Illegal Blindside Block"),
    ("(?i)unsportsmanlike conduct", "Unsportsmanlike Conduct"),
    ("(?i)running into (?:the )?kicker", "Running Into Kicker"),
    ("(?i)failure to wear required equipment", "Failure to Wear Required Equipment"),
    ("(?i)player disqualification", "Player Disqualification"),
    ("(?i)disconcerting", "Disconcerting Signals"),
    (r"(?i)\bleaping\b", "Leaping"),
)


def _penalty_detail() -> pl.Expr:
    """Keep the first matching foul name even if declined or offset."""
    text = pl.col("text")
    return pl.coalesce(
        [
            *(pl.when(text.str.contains(pattern)).then(pl.lit(label)) for pattern, label in _PENALTY_DETAIL_RULES),
            pl.when(pl.col("penalty_offset") == 1).then(pl.lit("Offsetting")),
            pl.when(pl.col("penalty_declined") == 1).then(pl.lit("Declined")),
            pl.when(pl.col("penalty_flag") == True).then(pl.lit("Missing")),
        ]
    )


def _penalty_ruling_flags(play_df: pl.DataFrame) -> pl.DataFrame:
    # What a foul did to THIS play (NO PLAY, a first down, the enforcement class) reads the play's own ruling
    # (_ruling_head): a try's foul after a touchdown's clock tail, or a reversed call's in a review tail, did
    # nothing to it. What the row's fouls were (penalty_flag / penalty_detail / declined / offsetting, the
    # counts) keeps the whole text: those fouls happened, and the team penalty box counts them, except one that only
    # an overturned call's note or a review's label names (_penalty_accepted).
    head = _ruling_head("scoringPlay" in play_df.columns)
    on_play = (pl.col("type.text") == "Penalty") | head.str.contains("(?i)penalty")
    return (
        play_df.with_columns(
            # -- T/F flag conditions penalty_flag
            penalty_flag=pl.when((pl.col("type.text") == "Penalty").or_(pl.col("text").str.contains("(?i)penalty")))
            .then(True)
            .otherwise(False),
            # -- T/F flag conditions penalty_declined
            # The second branch is NOT redundant: ESPN labels most penalty
            # plays as "Penalty", but writes plenty of them onto a normally
            # labeled play ("Pass Incompletion", "Rush"). Gating only on
            # the play label missed 576 of 894 "declined" texts in 2025.
            penalty_declined=(
                ((pl.col("type.text") == "Penalty") | pl.col("text").str.contains("(?i)penalty"))
                & pl.col("text").str.contains("(?i)declined")
            ).fill_null(False),
            # -- T/F flag conditions penalty_no_play
            # "nullified by penalty" is ESPN's own verdict that the play did
            # not count, and it is the RELIABLE signal. Deriving negation
            # ourselves from the infraction name is not safe: a play can
            # carry two fouls on the same side where one is declined and the
            # other accepted (so "declined" in the text does NOT mean the
            # play stood), or a live-ball foul plus a dead-ball foul that are
            # BOTH accepted. ESPN's marker already reflects the net
            # enforcement outcome. 179 plays carry it in 2025; 26 of them
            # say nothing about "no play".
            # On a row ESPN scored, a marker after the touchdown's clock tail is the try's, not the
            # touchdown's ("... TOUCHDOWN, clock 05:49 #10 T.Ti'a pass attempt failed PENALTY WSU
            # Offside ... NO PLAY #34 J.Reichle rush attempt Successful", 401752946): see
            # _touchdown_negated, which already reads td_play / rush_td / pass_td this way.
            penalty_no_play=(on_play & head.str.contains(_PENALTY_NEGATED_TEXT)).fill_null(False),
            # -- T/F flag conditions penalty_offset
            # ESPN spells this BOTH ways and overwhelmingly without the
            # hyphen: 44 "offsetting" vs 1 "off-setting" in 2025, of which
            # the hyphen-only pattern matched exactly one.
            penalty_offset=(
                ((pl.col("type.text") == "Penalty") | pl.col("text").str.contains("(?i)penalty"))
                & pl.col("text").str.contains("(?i)off-?set")
            ).fill_null(False),
            # -- T/F flag conditions penalty_1st_conv
            penalty_1st_conv=(on_play & head.str.contains("(?i)1st down")).fill_null(False),
            # -- T/F flag for penalty text but not penalty play type --
            penalty_in_text=pl.when(
                (pl.col("text").str.contains("(?i)penalty")).and_(
                    pl.col("type.text") != "Penalty",
                    pl.col("text").str.contains("(?i)declined") == False,
                    pl.col("text").str.contains("(?i)off-?set") == False,
                    pl.col("text").str.contains(_PENALTY_NEGATED_TEXT) == False,
                ),
            )
            .then(True)
            .otherwise(False),
        )
        # the enforcement class is this play's: read off its own ruling, while penalty_count /
        # penalty_declined_count keep counting every foul the row's text carries
        .with_columns(__full_text=pl.col("text"), text=head)
        .pipe(_add_penalty_enforcement_cols)
        .with_columns(
            text=pl.col("__full_text"),
            penalty_count=pl.col("__full_text").str.count_matches("(?i)penalty"),
            penalty_declined_count=pl.col("__full_text").str.count_matches("(?i)declined"),
        )
        .with_columns(
            penalty_all_declined=(pl.col("penalty_count") > 0)
            & (pl.col("penalty_count") == pl.col("penalty_declined_count"))
        )
        .drop("__full_text")
        # a foul only outside the play's own ruling (the try's, a reversed call's) left this play standing
        .with_columns(
            penalty_enforcement=pl.when((pl.col("penalty_flag") == True) & ~on_play.fill_null(False))
            .then(pl.lit("play_stands"))
            .otherwise(pl.col("penalty_enforcement")),
            penalty_negated_play=pl.when((pl.col("penalty_flag") == True) & ~on_play.fill_null(False))
            .then(False)
            .otherwise(pl.col("penalty_negated_play")),
        )
    )


def _header_team(team: dict) -> tuple[int, str, str, str, str]:
    """Keep missing adapter names empty instead of rendering the string None."""
    name = str(team["location"] or "")
    return (
        int(team["id"]),
        str(team.get("name") or ""),
        name,
        str(team["abbreviation"] or ""),
        re.sub("Stat(.+)", "St", name),
    )


class _PlayerNames:
    """Unique roster and box candidates, with initials and surnames scoped to a team."""

    def __init__(self, records: list[tuple[str, int, str]]) -> None:
        from collections import defaultdict

        # Exclude ambiguous names at each tier independently.
        by_name, by_name_team = defaultdict(set), defaultdict(set)
        for nn, aid, tid in records:
            by_name[nn].add(aid)
            by_name_team[(nn, tid)].add(aid)
        self.team_lu = {k: next(iter(v)) for k, v in by_name_team.items() if len(v) == 1}
        self.global_lu = {k: next(iter(v)) for k, v in by_name.items() if len(v) == 1}

        # Fallback tiers for pre-2014 games, where the name comes from play text
        # rather than participants[] and may not render as the roster's full
        # name ("A. Smith" / bare surname). Both are TEAM-SCOPED and require the
        # key to be unique within that team -- a global last-name fallback
        # collides far too often to be safe.
        by_initial, by_last = defaultdict(set), defaultdict(set)
        for nn, aid, tid in records:
            parts = nn.split()
            if len(parts) >= 2:
                by_initial[(f"{parts[0][0]} {parts[-1]}", tid)].add(aid)
                by_last[(parts[-1], tid)].add(aid)
        self.initial_lu = {k: next(iter(v)) for k, v in by_initial.items() if len(v) == 1}
        self.last_lu = {k: next(iter(v)) for k, v in by_last.items() if len(v) == 1}
        self.full_named = {aid for nn, aid, _ in records if len(nn.split()[0]) > 1}  # not just "B. Glenn"

    def _match(
        self, name: str | None, team_id: str | int | None, *, allow_fallback: bool = True, prefer_local: bool = True
    ) -> int | None:
        """Exact tiers always; the fuzzy tiers only when ``allow_fallback``.

        The fuzzy tiers key on a bare surname, so they must NOT be run on a
        name that still carries a narrative tail -- the tail word is itself a
        plausible surname. See resolve.
        """
        nn = _norm_player_name(name)
        if not nn:
            return None
        tid = str(team_id)
        aid = self.team_lu.get((nn, tid))
        if aid is not None:
            return aid
        # 2021+ text writes "#12 D.Haughton", which normalizes to one token ("dhaughton"); the
        # catcher on a lateral keeps that name (coalesce_participants), so read it as an initial
        parts = _name_parts(name, _norm_player_name)
        local = self.initial_lu.get((f"{parts[0][0]} {parts[-1]}", tid)) if len(parts) >= 2 and parts[-1] else None
        aid = self.global_lu.get(nn)
        if aid is not None:
            # a local player known only by initial (a current game's roster) beats the other team's full name
            return local if prefer_local and local is not None and local not in self.full_named else aid
        if not allow_fallback:
            return None
        return local if local is not None else self.last_lu.get((parts[-1], tid))

    def resolve(self, name: str | None, team_id: str | int | None, prefer_local: bool = True) -> dict:
        """Resolve a captured name to (display_name, athlete_id).

        The narrative-tail strip is applied HERE rather than blanket-applied
        during cleanup, and only when it actually earns a match. A name is
        rewritten only when the roster/box confirms the trimmed form, so a
        legitimate surname that happens to collide with a stopword
        ("John Middle", "Alex Screen") survives intact instead of being
        truncated and then mis-resolved by the surname fallback.
        """
        if not name:
            return {"name": None, "id": None}
        trimmed = _PLAYER_NAME_TAIL.sub("", str(name)).strip()
        has_tail = trimmed != name

        # A name that still carries a narrative tail is only trustworthy for
        # an EXACT match. The fuzzy tiers key on a bare surname, and a tail
        # word is itself a plausible surname: with roster entries
        # "Russell Wilson" and "Alex Screen", running the surname tier on
        # "Russell Wilson screen" resolves it to ALEX SCREEN. Withhold the
        # fuzzy tiers until the tail is gone.
        aid = self._match(name, team_id, allow_fallback=not has_tail, prefer_local=prefer_local and not has_tail)
        if aid is not None:
            return {"name": name, "id": aid}
        if has_tail and trimmed:
            aid = self._match(trimmed, team_id, prefer_local=prefer_local)
            if aid is not None:
                return {"name": trimmed, "id": aid}
        # Neither form matched: keep the name as captured. Without a roster
        # hit there is no evidence the tail is narrative bleed rather than
        # part of the name, so trimming here would be a guess.
        return {"name": name, "id": None}


def _flipped_wp(play_df: pl.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    # B14: the same end-state prediction with the score differential restated in
    # the END team's perspective (see _apply_wp_derivation). Consumed on the last row
    # of a game in progress, and handed to the try after a return or defensive
    # touchdown as that touchdown's end state for the scorer.
    #
    # On such a touchdown (a scoring play whose end.team ESPN flipped to the scorer)
    # the expected margin is restated too: end.ExpScoreDiff sits in whichever frame
    # pos_score_diff_end landed in, and before 2014 it subtracts the try as the start
    # team's loss (defense_score_vec) or leaves it out (a pick-six typed "Interception
    # Return"). The scorer's board is its lead plus, before 2014, the try it is about
    # to attempt -- what an offensive touchdown's end.ExpScoreDiff carries.
    _flipped_td = (
        (pl.col("scoringPlay") == True)
        & (pl.col("td_play") == True)
        & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
    )
    _flip_df = play_df.with_columns((-pl.col("end.pos_score_diff")).alias("end.pos_score_diff")).with_columns(
        pl.when(_flipped_td)
        .then(
            (
                pl.col("end.pos_score_diff")
                + pl.when(pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM).then(0.92).otherwise(0.0)
            )
            / (pl.col("end.adj_TimeSecsRem") + 1)
        )
        .otherwise(pl.col("end.ExpScoreDiff_Time_Ratio"))
        .alias("end.ExpScoreDiff_Time_Ratio"),
    )
    _, _, WP_end_flip = _wp_predict(
        _flip_df, wp_model, wp_final_names, wp_start_touchback_columns, wp_start_columns, wp_end_columns
    )
    _, _, WP_end_flip_naive = _wp_predict(
        _flip_df,
        wp_naive_model,
        wp_naive_final_names,
        wp_naive_start_touchback_columns,
        wp_naive_start_columns,
        wp_naive_end_columns,
    )
    return WP_end_flip, WP_end_flip_naive


def _before_try_kickoff(play_df: pl.DataFrame) -> pl.DataFrame:
    # Before a standalone try the touchdown's end state is the kickoff to come: the
    # receiver's touchback view, with the scorer's lead plus the try's expected 0.92,
    # restated for the scorer. ESPN ends the touchdown at down -1 on the scorer's own 1,
    # which the model read as the scorer pinned at its goal line, so every 2004-13 try
    # started below its board (made-XP WPA median +0.016, and +0.007 on a miss). The
    # try's wp_after is the same view with the try's realized points
    # (_apply_wp_derivation): the touchdown, the try and the kickoff read one board, and
    # the try's WPA is its result. A try filed without a kickoff after it (overtime, the
    # end of regulation) keeps the touchdown's own end state.
    t = pl.col("type.text")
    start_team, end_team = pl.col("start.pos_team.id"), pl.col("end.pos_team.id")
    stop = t.is_in(_CLOCK_STOPPAGES)
    dead = stop | _penalty_before_try()
    kick = (t.is_in(kickoff_vec) | (pl.col("penalty_assessed_on_kickoff") == True)).fill_null(False)
    kick_team = _next(start_team, ~kick)
    # The scorer's lead before the try, read off the kickoff row the try hands to: the
    # receiver's margin there is -(lead + the try's points), or lead + the try's points when
    # the scorer itself receives (a try that ends the first half). Where ESPN counts the kick
    # on the touchdown row already, end.pos_score_diff sits a point high; the kickoff's
    # margin is the one the try's wp_after is restated from, so the board is built on it.
    _try_type = _next(t, dead)
    _realised = (
        pl.when(_try_type == "Extra Point Good")
        .then(1.0)
        .when(_try_type == "Two-Point Conversion Good")
        .then(2.0)
        .when(_try_type.is_in(["Extra Point Missed", "Two-Point Conversion Missed", "Blocked PAT"]))
        .then(0.0)
        .otherwise(None)
    )
    _kick_psd = _next(pl.col("pos_score_diff_start"), ~kick)
    lead = (
        pl.when(_realised.is_not_null() & _kick_psd.is_not_null())
        .then(
            pl.when(kick_team == end_team).then(_kick_psd).otherwise(-_kick_psd).cast(pl.Float64) - _realised,
        )
        .otherwise(
            pl.when(start_team == end_team)
            .then(pl.col("end.pos_score_diff"))
            .otherwise(-pl.col("end.pos_score_diff"))
            .cast(pl.Float64)
        )
    )
    before_try = (
        ~t.is_in(_TRY_TYPES)
        & _next(t, dead).is_in(_TRY_TYPES)
        & (_next(start_team, dead) == end_team)
        & _next(_next(kick, stop), dead)
        & ((start_team == end_team) | (pl.col("scoringPlay") == True))
        & kick_team.is_not_null()
    ).fill_null(False)
    return play_df.with_columns(
        lead.alias("_lead"),
        _next(pl.col("EP_start_touchback"), ~kick).alias("_ko_ep"),
        (kick_team == end_team).fill_null(False).alias("_ko_is_end"),
        before_try.alias("_before_try"),
        (start_team == end_team).fill_null(False).alias("_kept"),
        # a two by the try row's type, or by the touchdown's own attempt text when the
        # try that follows is the defense's (a Defensive 2pt Conversion names no attempt)
        (
            _next(t, dead).is_in(
                ["Two-Point Conversion Good", "Two-Point Conversion Missed", "Two Point Pass", "Two Point Rush"]
            )
            | (
                pl.col("pointAfterAttempt.text").cast(pl.Utf8).str.contains("(?i)two point")
                if "pointAfterAttempt.text" in play_df.columns
                else pl.lit(False)
            )
        )
        .fill_null(False)
        .alias("_two"),
    ).with_columns([_next(pl.col(c), ~kick).alias(c) for c in wp_start_touchback_columns])


def _apply_try_boards(
    _ko_df: pl.DataFrame,
    WP_end: np.ndarray,
    WP_end_flip: np.ndarray,
    WP_end_naive: np.ndarray,
    WP_end_flip_naive: np.ndarray,
) -> None:
    """Update end probabilities in place for touchdowns with a standalone try."""

    def _view(pos_pts: float, exp_pts: float) -> pl.DataFrame:
        sign = pl.when(pl.col("_ko_is_end")).then(1.0).otherwise(-1.0)
        return _ko_df.with_columns(
            (sign * (pl.col("_lead") + pos_pts)).alias("pos_score_diff_start"),
            ((sign * (pl.col("_lead") + exp_pts) + pl.col("_ko_ep")) / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                "start.ExpScoreDiff_Time_Ratio_touchback"
            ),
        )

    # The board before the try is its expectation over the try's outcomes: a kick lands
    # 1 point 92% of the time, a two-point try 2 points 46% of the time (the corpus rates
    # the 0.92 pin encodes). Scoring the kickoff view at each outcome and weighting keeps
    # the try's own WPA to its result -- a made kick a little above the board, a miss well
    # below it -- instead of a single 0.92 board that reads every kick as a gain.
    is_end = _ko_df["_ko_is_end"].to_numpy()
    two = _ko_df["_two"].to_numpy()
    kept_before_try = (_ko_df["_before_try"] & _ko_df["_kept"]).to_numpy()
    flipped_before_try = (_ko_df["_before_try"] & ~_ko_df["_kept"]).to_numpy()
    for model, names, cols, arrays in (
        (wp_model, wp_final_names, wp_start_touchback_columns, (WP_end, WP_end_flip)),
        (wp_naive_model, wp_naive_final_names, wp_naive_start_touchback_columns, (WP_end_naive, WP_end_flip_naive)),
    ):

        def _board_at(
            pos_pts: float, exp_pts: float, model: Booster = model, names: list[str] = names, cols: list[str] = cols
        ) -> np.ndarray:
            ko = _view(pos_pts, exp_pts).select(cols)
            ko.columns = names
            return _play_array(_adjust_wp(model.predict(DMatrix(ko)), ko).astype(np.float32))

        w0, w1, w2 = _board_at(0.0, 0.0), _board_at(1.0, 1.0), _board_at(2.0, 2.0)
        board = np.where(two, 0.46 * w2 + 0.54 * w0, 0.92 * w1 + 0.08 * w0).astype(np.float32)
        board = np.where(is_end, board, 1 - board)
        arrays[0][kept_before_try] = board[kept_before_try]
        arrays[1][flipped_before_try] = board[flipped_before_try]


def _folded_kick_row(play_df: pl.DataFrame, is_td_row: pl.Expr, xp_old_re: str, xp_ncaa_re: str) -> pl.Expr:
    """Find touchdown rows that carry the kick instead of a separate try record."""
    # 2007-13: the pass and rush touchdowns ESPN typed as their own kick (retyped in
    # __helper_cfb_pbp_features) have no separate try row; their kick is read here too,
    # including the old wording "... for a TOUCHDOWN. Jordan Kay extra point GOOD.". So
    # is a field goal returned for a touchdown that ESPN typed as the field goal (retyped
    # in __add_new_play_types): "... field goal BLOCKED, returned by Patrick Peterson for
    # 52 yards, to the Miss 0 for a TOUCHDOWN. Josh Jasper extra point GOOD.".
    folded_kick_row = (
        pl.col("orig_play_type").is_in(
            ["Extra Point Good", "Extra Point Missed", "Field Goal Good", "Field Goal Missed"]
        )
        & pl.col("type.text").str.contains("(?i)touchdown")
        if "orig_play_type" in play_df.columns
        else pl.lit(False)
    )
    # 2007-13, mostly 2010: the touchdown keeps its own type and its text ends with the kick ("Dion Lewis rush
    # for 3 yards for a TOUCHDOWN. Dan Hutchins extra point GOOD."). Most have no try row; where there is one, it
    # has the kick (272870068 files Jaekle's blocked kick both ways). It is a try row before the next touchdown, or
    # one before this touchdown that the previous touchdown does not account for (282780167).
    # A touchdown row typed as its own kick (283562653) is the touchdown, not a try row.
    is_td = is_td_row.fill_null(False)
    is_try_row = pl.col("type.text").str.contains(r"(?i)extra point|two-point|2pt|\bPAT\b").fill_null(False) & ~is_td
    td_no = is_td.cum_sum()
    tries = is_try_row.sum().over(td_no)
    spare_before = tries.shift(1).fill_null(0) > (td_no > 1).cast(pl.Int64)
    return folded_kick_row | (
        (pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM)
        & (pl.col("text").str.contains(xp_old_re) | pl.col("text").str.contains(xp_ncaa_re)).fill_null(False)
        & (tries == 0)
        & ~spare_before
    )


def _standalone_kick(is_td_row: pl.Expr) -> tuple[pl.Expr, pl.Expr, pl.Expr]:
    """Return the standalone attempt mask, outcome and kicker from older feeds."""
    # Through 2013 the try is its own row: "Extra point by Dave Rayner (MSU) is good."
    # (2004-06), "Felipe Macias extra point GOOD." (2007-13). The row is the attempt; its
    # result is in the text, else in the type. 46.6k such rows had no flags.
    standalone = (
        (pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM)
        & (
            pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed", "Blocked PAT"])
            # a kicked try the defense returned, retyped above; 2014+ counts it on the TD row
            | (
                (pl.col("type.text") == "Defensive 2pt Conversion")
                & pl.col("text").str.contains(r"(?i)extra point|\bpat\b").fill_null(False)
            )
        )
        & ~is_td_row.fill_null(False)
        # 2012-13 types two-point tries the same way ("Johnny Manziel pass attempt failed .")
        & ~pl.col("text").str.contains(r"(?i)(?:pass|rush) attempt").fill_null(False)
    ).fill_null(False)
    sa_missed = pl.col("text").str.contains(r"(?i)missed|blocked|no good|failed").fill_null(False)
    sa_good = (pl.col("text").str.contains(r"(?i)\bgood\b").fill_null(False) & ~sa_missed) | (
        (pl.col("type.text") == "Extra Point Good") & ~sa_missed
    )
    sa_name = r"([A-Z][\w'\.\-]*(?:\s[A-Z][\w'\.\-]+)*)"
    sa_kicker = pl.coalesce(
        pl.col("text").str.extract(r"(?i:extra point by)\s+" + sa_name, 1),
        pl.col("text").str.extract(r"^" + sa_name + r"\s+(?i:extra point)", 1),
    ).str.strip_chars()
    sa_kicker = pl.when(sa_kicker.str.to_lowercase() != "team").then(sa_kicker)  # "Team extra point GOOD."
    return standalone, sa_good, sa_kicker


class CFBPlayProcess:
    """Process ESPN college-football play-by-play feeds into a tidy game-level dictionary.

    Wraps the ESPN ``playbyplay`` / ``summary`` endpoints (or a local JSON dump)
    and pipes the result through a chain of feature-engineering steps --
    down/distance, play-type flags, EPA, WPA, QBR, drive aggregation, and an
    advanced box score. Use ``run_processing_pipeline()`` for the full feature
    set or ``run_cleaning_pipeline()`` for a lighter clean.

    Example:
        End-to-end pipeline against the live ESPN endpoint::

            from sportsdataverse.cfb import CFBPlayProcess
            proc = CFBPlayProcess(gameId=401628334)
            proc.espn_cfb_pbp()
            result = proc.run_processing_pipeline()
            len(result["plays"])

        Offline replay from a JSON dump::

            proc = CFBPlayProcess(gameId=401628334, path_to_json="./pbp_dump")
            proc.cfb_pbp_disk()
            result = proc.run_processing_pipeline()
    """

    gameId = 0
    # logger = None
    ran_pipeline = False
    ran_cleaning_pipeline = False
    raw = False
    path_to_json: str | os.PathLike[str] = "/"
    return_keys = None

    source: str

    def __init__(
        self,
        gameId: str | int = 0,
        raw: bool = False,
        path_to_json: str | os.PathLike[str] = "/",
        return_keys: list[str] | None = None,
        odds_override: dict | None = None,
        game_roster: dict | list | pl.DataFrame | None = None,
        participants: dict | list | pl.DataFrame | None = None,
        join_participants: bool = True,
        resolve_missing: bool = True,
        ncaa_plays: pl.DataFrame | None = None,
        **kwargs: object,
    ) -> None:
        """CFBPlayProcess.

        Args:
            gameId: ESPN game id.
            raw: if True, espn_cfb_pbp() returns the (allowlisted) summary verbatim.
            path_to_json: directory for cfb_pbp_disk() offline loads.
            return_keys: optional subset of result keys to return.
            odds_override: optional dict {gameSpread, overUnder, homeFavorite,
                gameSpreadAvailable} that short-circuits odds resolution (sets
                odds_source="injected") so offline rebuilds never hit the live
                core-odds endpoint or fall back to defaults. Validated + coerced here.
                An optional ``overUnderAvailable`` key says whether ``overUnder`` is a
                market total (True/False, ``"true"``/``"false"``/``"1"``/``"0"``, or
                None; anything else raises ``ValueError``). Without it (missing, None or
                a pandas NaN) it resolves to True only for a market spread with a total
                other than the 55.5 default, so the payload value and the play column are
                never null; a market total of exactly 55.5 then reads False, so a
                producer that knows passes the key. EPA / WP are unchanged by the flag. A
                rebuild of a game whose total was defaulted passes
                ``overUnderAvailable=False`` and warns.
            game_roster: optional pre-fetched game roster (the list of athlete
                records from :func:`~sportsdataverse.cfb.cfb_game_rosters.espn_cfb_game_rosters`,
                or the ``{"data": [...]}`` wrapper). Used by ``__attach_player_ids``
                to resolve a roster-backed ``{type}_player_id`` for each extracted
                ``{type}_player_name`` on games that lack a structured
                ``participants[]`` array (pre-2014), and by the usage box for
                positions and tacklers' teams. Passing it makes offline rebuilds
                fetch-free; when omitted the live path reads the two team-roster
                pages (three requests for a current game, not one per athlete; an older
                game's unnamed entries fetch only those athletes) and keeps the result here.
            join_participants: when True (default) the pipeline coalesces ESPN
                per-play participant names over the regex-extracted names and
                resolves a roster-backed ``{type}_player_id`` -- both of which hit
                the network (the participants/playbyplay endpoints and the game
                roster). Set False (``CFBPlayProcess(..., join_participants=False)``)
                to skip those lookups for a ~20x faster, network-free run. EPA / WPA /
                CPOE are unaffected (the models key on game state, not player
                identity); the cost is that ``{type}_player_id`` columns go null and
                names fall back to regex-from-text instead of clean ESPN displays.
            ncaa_plays: optional full NCAA PBP for this one game, with espn_game_id
                and contest_id. Fill missing tackle slots only for unique plays
                and unique ESPN defenders. No NCAA requests are made.
            resolve_missing: passed to
                :func:`~sportsdataverse.cfb.cfb_play_participants.espn_cfb_play_participants`
                when the pipeline fetches participants. True (default) fetches each athlete
                the participants sidecar omits (up to 50 requests); False keeps the
                fetch to the sidecar, for a caller serving requests.

        Attributes:
            odds_source: provenance of the resolved spread —
                "summary_pickcenter" | "core_odds_api" | "default" | "injected".
            overUnderAvailable: True only when ``overUnder`` is a market total, False when
                it is the 55.5 default; never None (also a payload key and a play column,
                R837-2, ACC-2026-0112).
        """
        if odds_override is not None:
            odds_override = _validated_odds_override(odds_override)
        self.gameId = int(gameId)
        # self.logger = logger
        self.ran_pipeline = False
        self.ran_cleaning_pipeline = False
        # The enriched polars frame, set when the pipeline runs the models (None on the corrupt-pbp,
        # no-drives and no-pbp-source paths), so callers read it without hasattr, as on NFLPlayProcess.
        self.plays_frame = None
        self.raw = raw
        self.path_to_json = path_to_json
        self.return_keys = return_keys
        self.odds_line_type: str | None = None
        self.odds_provider: str | None = None
        self.odds_source: str | None = None
        self.odds_override = odds_override
        self.game_roster = game_roster
        self.participants = participants
        self.join_participants = bool(join_participants)
        self.resolve_missing = bool(resolve_missing)
        self.ncaa_plays = ncaa_plays

    def espn_cfb_pbp(self, summary: dict | None = None, **kwargs: object) -> dict:
        """espn_cfb_pbp() - Pull the game by id. Data from API endpoints: `college-football/playbyplay`,
        `college-football/summary`

        Args:
            summary (dict, optional): A previously fetched ESPN summary payload. When given, no
                request is made -- the offline path for committed raw libraries -- and the
                pipeline joins participants only if ``participants=`` was passed at
                construction (it never fetches them, nor a roster, for a supplied summary).
            game_id (int): Unique game_id, can be obtained from cfb_schedule().
            raw (bool): If True, returns the raw json from the API endpoint. If False, returns a
            cleaned dictionary of datasets.

        Returns:
            Dict: Dictionary of game data with keys - "gameId", "plays", "boxscore", "header", "broadcasts",
             "videos", "playByPlaySource", "standings", "leaders", "timeouts", "homeTeamSpread", "overUnder",
             "pickcenter", "againstTheSpread", "odds", "predictor", "winprobability", "espnWP",
             "gameInfo", "season"

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                pbp = game.espn_cfb_pbp()
                print(list(pbp.keys()))

            Pull only the raw ESPN summary payload (skip cleaning)::

                raw_pbp = CFBPlayProcess(gameId=401628334, raw=True).espn_cfb_pbp()

            Pipeline next step (run the full processing pipeline for advanced features)::

                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                processed = game.run_processing_pipeline()  # adds EPA, WPA, box score

            See Also:
                * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package for CFB PBP
                * `nflverse <https://nflverse.nflverse.com>`_ -- companion data ecosystem for the NFL
        """
        pbp_txt: dict = {"timeouts": {}}
        self._offline = summary is not None
        if summary is not None and self.participants is None:
            # a supplied summary is the offline path: the pipeline must not reach
            # the network for participants (or a roster) unless they were passed in
            self.join_participants = False
        if summary is None:
            cache_buster = int(time.time() * 1000)
            # summary endpoint for pickcenter array
            summary_url = f"https://site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event={self.gameId}&{cache_buster}"
            summary = _download_json(download, summary_url, **kwargs)
        if self.raw == True:
            logger.debug(f"{self.gameId}: raw cfb_pbp data requested, returning keys: {summary.keys()}")
            return _summary_with_defaults(summary)

        logger.debug(f"{self.gameId}: full cfb_pbp data requested, returning keys: {summary.keys()}")
        pbp_txt.update(_summary_with_defaults(summary))
        self.json = pbp_txt

        return self.json

    def cfb_pbp_disk(self) -> dict:
        """Load a previously cached ESPN summary JSON for this game from disk.

        Reads ``{path_to_json}/{gameId}.json`` where ``path_to_json`` was passed
        to the :class:`CFBPlayProcess` constructor.

        Reading from disk does not make the pipeline offline: with the defaults,
        ``run_processing_pipeline()`` still requests ESPN participants for every play, and a summary
        with fewer than two pickcenter providers still requests ESPN's odds endpoint. For a rebuild
        that makes no request, pass ``join_participants=False`` and the persisted ``odds_override``
        to the constructor, or hand the file to ``espn_cfb_pbp(summary=...)``, which sets both.

        Returns:
            dict: Parsed JSON contents, also stored on ``self.json``.

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334, path_to_json="./cache")
                pbp = game.cfb_pbp_disk()
                print(list(pbp.keys()))

            Offline rebuild (no network)::

                odds = {"gameSpread": -4.0, "overUnder": 58.5, "homeFavorite": True, "gameSpreadAvailable": True}
                game = CFBPlayProcess(gameId=401628334, path_to_json="./cache", join_participants=False,
                                      odds_override=odds)
                game.cfb_pbp_disk()
                out = game.run_processing_pipeline()
        """
        with open(os.path.join(self.path_to_json, f"{self.gameId}.json"), encoding="utf-8") as json_file:
            pbp_txt = json.load(json_file)
        # every key the file has is kept; a verbatim ESPN summary's absent sections get the same defaults
        # espn_cfb_pbp() gives them (audit #26)
        self.json = {**_summary_with_defaults(pbp_txt), **pbp_txt}
        return self.json

    def cfb_pbp_json(self, **kwargs: object) -> dict:
        """Return the JSON payload currently attached to this :class:`CFBPlayProcess`
        instance.

        Returns:
            dict: The cached JSON payload (``self.json``).

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                cached = game.cfb_pbp_json()
        """
        return self.json

    def __helper_cfb_pbp_drives(self, pbp_txt: dict) -> dict:
        pbp_txt, init = self.__helper_cfb_pbp(pbp_txt)

        pbp_txt["plays"] = pl.DataFrame()
        # negotiating the drive meta keys into columns after unnesting drive plays
        # concatenating the previous and current drives categories when necessary
        if (
            "drives" in pbp_txt.keys()
            and _summary_header(pbp_txt).get("competitions")[0].get("playByPlaySource") != "none"
        ):
            pbp_txt = self.__helper_cfb_pbp_features(pbp_txt, init)
        else:
            pbp_txt["drives"] = {}
        return pbp_txt

    def __helper_cfb_pbp_features(self, pbp_txt: dict, init: dict) -> dict:
        pbp_txt["plays"] = _prepare_plays(pbp_txt["drives"])
        pbp_txt["timeouts"] = {
            init["homeTeamId"]: {"1": [], "2": []},
            init["awayTeamId"]: {"1": [], "2": []},
        }

        logger.debug(f"{self.gameId}: plays_df length - {len(pbp_txt['plays'])}")
        if len(pbp_txt["plays"]) == 0:
            return pbp_txt
        n_plays = len(pbp_txt["plays"])
        if (n_plays < 50 or n_plays > 500) and (
            _summary_header(pbp_txt).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            many = "many" if n_plays > 500 else "few"
            logger.debug(f"{self.gameId}: appear to be too {many} plays ({n_plays}) for a completed game")
            # the game gets no EPA / WP, but its plays still say which line it had (ACC-2026-0112)
            pbp_txt["plays"] = (
                pbp_txt["plays"].with_columns(**_odds_columns(init)).with_columns(homeTeamSpread=_HOME_TEAM_SPREAD)
            )
            return pbp_txt
        _missing = _missing_play_columns(pbp_txt["plays"])
        if _missing:
            pbp_txt["plays"] = pbp_txt["plays"].with_columns(_missing)
        contextual = _add_game_context(pbp_txt["plays"], self.gameId, pbp_txt["header"], init, _odds_columns(init))
        pbp_txt["plays"] = _add_game_clock(contextual)
        pbp_txt["plays"] = _order_game_plays(pbp_txt["plays"], pbp_txt.get("scoringPlays"))
        pbp_txt["drives"] = _repair_drive_payload(pbp_txt["drives"], pbp_txt["plays"])
        # before the possession step, which flips a kickoff to the receiving team by its type
        pbp_txt["plays"] = _resolve_vendor_snap_types(pbp_txt["plays"])
        pbp_txt["plays"] = _restore_snap_side(pbp_txt["plays"], pbp_txt.get("boxscore"))
        pbp_txt["plays"] = _resolve_play_teams(pbp_txt["plays"], init, pbp_txt.get("scoringPlays"))

        # All stages operate on one game in the order established above. They neither join nor
        # filter rows: shifts for period boundaries and the next real snap depend on this order.
        season = (pbp_txt["header"].get("season") or {}).get("year") or 0
        timed, pbp_txt["timeouts"] = _team_timeout_windows(
            pbp_txt["plays"], season, init, espn_feed=getattr(self, "source", "espn") == "espn"
        )
        plays, pbp_txt["firstHalfKickoffTeamId"] = _play_clock_and_possession(timed, init)
        pbp_txt["plays"] = (
            plays.pipe(_resolve_drive_spots)
            .pipe(_kickoff_penalty_context)
            .pipe(_resolve_kickoff_penalties)
            .pipe(_return_spot_context)
            .pipe(_resolve_return_spots)
            .pipe(_separate_folded_try)
            .pipe(_resolve_try_types)
            .pipe(_resolve_merged_touchdowns)
            .pipe(_apply_snap_rulings)
            .pipe(_restore_touchdown_start)
        )

        return pbp_txt

    def __helper_cfb_pbp(self, pbp_txt: dict) -> tuple[dict, dict]:
        # ESPN's summary endpoint intermittently returns a payload with no
        # `header.competitions` (transient gap / a game not yet ingested).
        # Short-circuit with a clear, catchable NoDataError *before* pickcenter
        # resolution (which would otherwise make a fallback odds network hop) and
        # before the deep `KeyError: 'competitions'` in __helper_cfb_game_data.
        # Local import so the error class doesn't leak into the package namespace
        # (it is not a public wrapper) and trip the codegen autodoc/parsed gates.
        from sportsdataverse.errors import NoDataError

        if not ((pbp_txt.get("header") or {}).get("competitions") or []):
            raise NoDataError(
                f"ESPN summary for game {self.gameId} has no header.competitions; cannot build play-by-play.",
            )
        # ESPN emits a PLACEHOLDER competitor when a game has no settled opponent:
        # a NEGATIVE team id, "TBD" location/abbreviation, and a stub key set that
        # omits `name`, `color`, `logos` and `groups`. 2020 is full of these (COVID
        # cancellations). There is no play-by-play to build, so short-circuit here
        # -- catchable, and before the pickcenter odds hop -- rather than dying deep
        # in __helper_cfb_game_data on a bare `KeyError: 'name'`.
        _competitors = (pbp_txt["header"]["competitions"][0] or {}).get("competitors") or []
        if any(str(((c or {}).get("team") or {}).get("id", "")).strip().startswith("-") for c in _competitors):
            raise NoDataError(
                f"ESPN summary for game {self.gameId} has a placeholder (TBD) competitor; "
                "there is no play-by-play to build.",
            )
        init = self.__helper_cfb_pickcenter(pbp_txt)
        return self.__helper_cfb_game_data(pbp_txt, init)

    def __helper__espn_cfb_odds_information__(self) -> tuple[float, float, bool, bool, bool]:
        """Fetch pre-game spread/total from ESPN's modern core odds endpoint.

        Returns ``(gameSpread, overUnder, homeFavorite, gameSpreadAvailable, overUnderAvailable)``.
        ESPN emptied the legacy ``pickcenter`` array on the summary endpoint
        for 2024+ college games; this helper restores the data path for those
        games via the ``sports.core.api.espn.com`` v2 odds collection. Falls
        back to defaults ``(2.5, 55.5, True, False, False)`` when the endpoint
        returns no items, errors out, or the JSON cannot be decoded —
        preserving the legacy caller-visible behavior on those failure
        paths.
        """
        cache_buster = int(time.time() * 1000)
        odds_url = (
            f"https://sports.core.api.espn.com/v2/sports/football/leagues/"
            f"college-football/events/{self.gameId}/competitions/{self.gameId}/"
            f"odds?limit=100&{cache_buster}"
        )
        try:
            odds = _download_json(download, odds_url)
        except Exception as e:
            logger.warning(
                "%s: core odds fetch failed (%r); the summary's line or the defaults are used",
                self.gameId,
                e,
            )
            return (2.5, _DEFAULT_TOTAL, True, False, False)

        items = odds.get("items", []) if isinstance(odds, dict) else []
        if not items:
            return (2.5, _DEFAULT_TOTAL, True, False, False)

        line = _pregame_line(items)
        if line is None:
            return (2.5, _DEFAULT_TOTAL, True, False, False)
        gameSpread, ou_raw, homeFavorite, self.odds_line_type, self.odds_provider = line
        gameSpreadAvailable = True
        overUnder = ou_raw if ou_raw is not None else _DEFAULT_TOTAL
        if gameSpreadAvailable and ou_raw is None:
            _warn_default_total(self.gameId, "core_odds_api", overUnder)
        return (gameSpread, overUnder, homeFavorite, gameSpreadAvailable, ou_raw is not None)

    def __inject_odds(self, o: dict) -> dict:
        self.gameSpread = o["gameSpread"]
        self.overUnder = o["overUnder"]
        self.homeFavorite = o["homeFavorite"]
        self.gameSpreadAvailable = o["gameSpreadAvailable"]
        self.overUnderAvailable = o["overUnderAvailable"]
        self.odds_source = "injected"
        if not self.gameSpreadAvailable:
            # a rebuild of a default-odds game is still a default-odds game (R828-2)
            _warn_default_odds(self.gameId, self.odds_source, self.gameSpread, self.overUnder)
        elif self.overUnderAvailable is False:
            # and a rebuild of a defaulted total is still a defaulted total (R837-2)
            _warn_default_total(self.gameId, self.odds_source, self.overUnder)
        return {
            "gameSpread": self.gameSpread,
            "overUnder": self.overUnder,
            "homeFavorite": self.homeFavorite,
            "gameSpreadAvailable": self.gameSpreadAvailable,
            "overUnderAvailable": self.overUnderAvailable,
        }

    def __odds_sources(
        self, pbp_txt: dict, offline: bool
    ) -> tuple[pd.DataFrame | None, tuple[float, float, bool, bool, bool] | None]:
        """Try core first only for a live, single-provider summary. Cache that attempt for fallback."""
        n_pick = len(pbp_txt.get("pickcenter", []))
        # offline (a supplied summary): the summary's own pickcenter is the only
        # odds source, so one provider is enough and an empty array means the
        # documented defaults, never a request
        pickcenter = None
        core = None
        if n_pick == 1 and not offline:
            # one provider live: the core odds API is asked first (it carries more books), and that one
            # provider's line beats the defaults when the request fails (audit #25)
            core = self.__helper__espn_cfb_odds_information__()
        if n_pick > 1 or (n_pick == 1 and (core is None or not core[3])):
            pickcenter = pd.json_normalize(data=pbp_txt, record_path="pickcenter")
            if "provider.name" in pickcenter.columns:
                pickcenter = pickcenter[
                    ~pickcenter["provider.name"].astype("string").str.contains("live odds", case=False, na=False)
                ]
            pickcenter = pickcenter.sort_values(by=["provider.id"])
        return pickcenter, core

    def __helper_cfb_pickcenter(self, pbp_txt: dict) -> dict:
        self.odds_line_type = None
        self.odds_provider = None
        if self.odds_override is not None:
            return self.__inject_odds(self.odds_override)
        offline = getattr(self, "_offline", False)
        pickcenter, core = self.__odds_sources(pbp_txt, offline)

        @_overload
        def _first(column: str, default: float) -> float: ...

        @_overload
        def _first(column: str, default: None) -> float | None: ...

        def _first(column: str, default: float | None) -> float | None:
            """The first provider's non-null ``column`` (``provider.id`` order), else ``default``.

            An all-null column used to raise IndexError on the empty filter (C-NF-10(b), R828-3).
            """
            if pickcenter is None or column not in pickcenter.columns:
                return default
            values = pickcenter[column].dropna()
            return values.iloc[0] if len(values) else default

        # a pickcenter whose providers carry no spread is no spread: it takes the path below, as an
        # empty pickcenter does (C-NF-10(b))
        if pickcenter is not None and _first("spread", None) is not None:
            homeFavorite = _first("homeTeamOdds.favorite", True)
            gameSpread = _first("spread", 2.5)
            overUnder = _first("overUnder", None)
            overUnderAvailable = overUnder is not None
            if overUnder is None:
                overUnder = _DEFAULT_TOTAL
                _warn_default_total(self.gameId, "summary_pickcenter", overUnder)
            # pandas hands back numpy values: unwrap to Python scalars so the payload's odds are a
            # valid (JSON-safe) odds_override (C-M19); the values chosen are unchanged
            homeFavorite = bool(np.asarray(homeFavorite).item())
            gameSpread = float(np.asarray(gameSpread).item())
            overUnder = float(np.asarray(overUnder).item())
            gameSpreadAvailable = True
            self.odds_source = "summary_pickcenter"
            # self.logger.info(f"Spread: {gameSpread}, home Favorite: {homeFavorite}, ou: {overUnder}")
        else:
            # Cascade: legacy `pickcenter` array is empty (true for all 2024+
            # games on ESPN's summary endpoint). Try the modern core odds
            # endpoint before silently falling through to defaults — which
            # would otherwise corrupt every WPA/EP downstream calculation
            # because every play would inherit `(2.5, 55.5, True)`.
            (
                gameSpread,
                overUnder,
                homeFavorite,
                gameSpreadAvailable,
                overUnderAvailable,
            ) = (
                (2.5, _DEFAULT_TOTAL, True, False, False)
                if offline
                else (core or self.__helper__espn_cfb_odds_information__())
            )
            self.odds_source = "core_odds_api" if gameSpreadAvailable else "default"
            if not gameSpreadAvailable:
                _warn_default_odds(self.gameId, self.odds_source, gameSpread, overUnder)
        self.gameSpread = gameSpread
        self.overUnder = overUnder
        self.homeFavorite = homeFavorite
        self.gameSpreadAvailable = gameSpreadAvailable
        self.overUnderAvailable = overUnderAvailable
        return {
            "gameSpread": gameSpread,
            "overUnder": overUnder,
            "homeFavorite": homeFavorite,
            "gameSpreadAvailable": gameSpreadAvailable,
            "overUnderAvailable": overUnderAvailable,
        }

    def __helper_cfb_game_data(self, pbp_txt: dict, init: dict) -> tuple[dict, dict]:
        pbp_txt["timeouts"] = {}
        pbp_txt["teamInfo"] = pbp_txt["header"]["competitions"][0]
        pbp_txt["season"] = pbp_txt["header"]["season"]
        pbp_txt["playByPlaySource"] = pbp_txt["header"]["competitions"][0]["playByPlaySource"]
        pbp_txt["boxscoreSource"] = pbp_txt["header"]["competitions"][0]["boxscoreSource"]
        pbp_txt["gameSpreadAvailable"] = init["gameSpreadAvailable"]
        pbp_txt["gameSpread"] = init["gameSpread"]
        pbp_txt["homeFavorite"] = init["homeFavorite"]
        pbp_txt["homeTeamSpread"] = np.where(
            init["homeFavorite"] == True,
            abs(init["gameSpread"]),
            -1 * abs(init["gameSpread"]),
        )
        pbp_txt["overUnder"] = init["overUnder"]
        pbp_txt["overUnderAvailable"] = init["overUnderAvailable"]
        pbp_txt["odds_source"] = self.odds_source
        # Avoid carrying a previous quote into a reused summary or an explicit override.
        for key in ("odds_provider", "odds_line_type"):
            pbp_txt.pop(key, None)
        if self.odds_source == "core_odds_api" and self.odds_provider:
            pbp_txt["odds_provider"] = self.odds_provider
            pbp_txt["odds_line_type"] = self.odds_line_type
        competition = pbp_txt["teamInfo"]
        competitors = competition["competitors"]
        sides = ("home", "away") if competitors[0]["homeAway"] == "home" else ("away", "home")
        for i, side in enumerate(sides):
            competition[side] = competitors[i]["team"]
        homeTeamId, homeTeamMascot, homeTeamName, homeTeamAbbrev, homeTeamNameAlt = _header_team(competition["home"])
        awayTeamId, awayTeamMascot, awayTeamName, awayTeamAbbrev, awayTeamNameAlt = _header_team(competition["away"])
        # The header's final score (null while the game is live): the only statement of the end
        # state that does not come from a play row, used to anchor the last row's score repair.
        completed = (competition.get("status") or {}).get("type", {}).get("completed") is True
        for side in ("home", "away"):
            comp: dict = next((c for c in competitors if c.get("homeAway") == side), {})
            score = str(comp.get("score") or "")
            init[f"{side}FinalScore"] = int(score) if completed and score.isdigit() else None
        init["homeTeamId"] = homeTeamId
        init["homeTeamMascot"] = homeTeamMascot
        init["homeTeamName"] = homeTeamName
        init["homeTeamAbbrev"] = homeTeamAbbrev
        init["homeTeamNameAlt"] = homeTeamNameAlt
        init["awayTeamId"] = awayTeamId
        init["awayTeamMascot"] = awayTeamMascot
        init["awayTeamName"] = awayTeamName
        init["awayTeamAbbrev"] = awayTeamAbbrev
        init["awayTeamNameAlt"] = awayTeamNameAlt
        self.homeTeamId = homeTeamId
        self.homeTeamMascot = homeTeamMascot
        self.homeTeamName = homeTeamName
        self.homeTeamAbbrev = homeTeamAbbrev
        self.homeTeamNameAlt = homeTeamNameAlt
        self.awayTeamId = awayTeamId
        self.awayTeamMascot = awayTeamMascot
        self.awayTeamName = awayTeamName
        self.awayTeamAbbrev = awayTeamAbbrev
        self.awayTeamNameAlt = awayTeamNameAlt
        return pbp_txt, init

    def __add_downs_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * id, drive_id, game_id
            * down, ydstogo (distance), game_half, period
        """
        play_df = _sort_plays_ot_aware(play_df, (self.json or {}).get("scoringPlays"))

        play_df = play_df.unique(
            subset=["text", "id", "type.text", "start.down", "sequenceNumber"],
            keep="last",
            maintain_order=True,
        )
        play_df = _reconcile_play_scores(play_df)
        play_df = play_df.filter(
            pl.col("type.text").str.contains("(?i)end of|(?i)coin toss|(?i)end period|(?i)wins toss") == False,
            ~_note_only(),
        )
        overtimes = _linescore_overtimes((self.json or {}).get("header"))
        ot_periods = None
        if overtimes == 2:
            play_df, ot_periods = _restore_ot_reply(play_df, (self.json or {}).get("scoringPlays"))
            if ot_periods is None:
                ot_periods = _lone_ot_touchdown(play_df, (self.json or {}).get("header"))
        _warn_period_steps_back(play_df, self.gameId)
        play_df = _restore_takeover_states(_restore_confirmed_first_downs(play_df))
        play_df = _timeout_start_state(play_df)
        # A half or game that ends on a Timeout row ends on the play before it (C-NF-12): end_of_half
        # reads the next row that is not a Timeout, and a Timeout row never takes it.
        half_play = pl.col("type.text").fill_null("") != "Timeout"
        next_half = pl.when(half_play).then(pl.col("half")).shift(-1).backward_fill()
        next_period = pl.when(half_play).then(pl.col("period")).shift(-1).backward_fill()
        # ``period`` is the overtime a row belongs to by the possession sequence where ESPN files later
        # overtimes under period 5; ``period.number`` keeps ESPN's label
        if ot_periods is None:
            ot_periods = _ot_possession_periods(play_df, overtimes)
        play_df = (
            play_df.with_columns(
                period=pl.col("period.number") if ot_periods is None else ot_periods,
                half=pl.when(pl.col("period.number") <= 2).then(1).otherwise(2),
                # C-L1: the order is final here (re-sorted, copies and markers dropped), so the
                # row-index columns follow it. The numbers keep their gaps; only their order moves.
                game_play_number=pl.col("game_play_number").sort(),
            )
            # one chunk per column: polars 2.0 panics on a later struct whose fields disagree
            .rechunk()
            .with_columns(
                # A kickoff the receiving team returns ends at its first down. ESPN files
                # that end at down -1 ("Kickoff Return (Offense)", 2014 on), and the EP and
                # WP models read it as no down at all: 401282817's second-half return to the
                # 17 scored 0.79 where the 1st & 10 snapped there scores 1.83.
                pl.when(
                    pl.col("type.text").is_in(kickoff_vec)
                    & (pl.col("scoringPlay") == False)
                    & ~pl.col("end.down").is_in([1, 2, 3, 4]).fill_null(False)
                )
                .then(1)
                .otherwise(pl.col("end.down"))
                .alias("end.down"),
                lead_half=pl.col("half").shift(-1),
                lag_half=pl.col("half").shift(1),  # C-L1: the previous row of the final order
                lag_scoringPlay=pl.col("scoringPlay").shift(1),
            )
            .with_columns(
                pl.when(pl.col("lead_half").is_null()).then(2).otherwise(pl.col("lead_half")).alias("lead_half"),
                # The possession ends with the half: the first half's last row, regulation's
                # last row in a game that goes to overtime (overtime is half 2 here, and starts
                # a fresh possession), and a finished game's last row (a live game's latest row
                # has no next row YET). This compared against lead_half in the same
                # with_columns as its fill, so it read the unfilled null on the game's last row.
                end_of_half=half_play
                & (
                    ((next_half != pl.col("half")) | ((pl.col("period") == 4) & (next_period >= 5))).fill_null(False)
                    | (next_half.is_null() & (pl.col("status_type_completed") == True)).fill_null(False)
                ),
                down_1=pl.col("start.down") == 1,
                down_2=pl.col("start.down") == 2,
                down_3=pl.col("start.down") == 3,
                down_4=pl.col("start.down") == 4,
                down_1_end=pl.col("end.down") == 1,
                down_2_end=pl.col("end.down") == 2,
                down_3_end=pl.col("end.down") == 3,
                down_4_end=pl.col("end.down") == 4,
            )
        )

        return play_df

    def __add_play_type_flags(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Flags for fumbles, scores, kickoffs, punts, field goals
        """
        # --- Touchdown, Fumble, Special Teams flags -----------------
        play_df = play_df.with_columns(
            scoring_play=pl.when(pl.col("type.text").is_in(scores_vec)).then(True).otherwise(False),
            # A touchdown ESPN says was wiped out is not a touchdown. The
            # marker has to be applied HERE, at the definition, because the
            # scoring logic below consumes `td_play` long before
            # `__setup_penalty_data` runs -- hence the shared constant
            # rather than a second copy of the pattern.
            td_play=pl.col("text").str.contains("(?i)touchdown|(?i)for a TD") & ~_touchdown_negated(),
            touchdown=pl.col("type.text").str.contains("(?i)touchdown") & ~_touchdown_negated(),
            ## Portion of touchdown check for plays where touchdown is not listed in the play_type--
            td_check=pl.col("text").str.contains("(?i)touchdown") & ~_touchdown_negated(),
            safety=pl.col("text").str.contains("(?i)safety"),
            # a fumble named only in a review's reversed call ("(Original Play: ... fumbled by
            # #3 A.Allen ...)", "Ruling on field of a fumble was reviewed and overturned.") was no
            # fumble: 94 such rows in 2025-26
            fumble_vec=_ruling_text().str.contains("(?i)fumble").fill_null(False),
            forced_fumble=_ruling_text().str.contains("(?i)forced by").fill_null(False),
            # --- Kicks----
            kickoff_play=pl.col("type.text").is_in(kickoff_vec)
            | ((pl.col("type.text") == "Safety") & pl.col("text").str.contains(r"(?i)\bkickoff (?:for|-?\d)")),
        )
        return _kickoff_punt_flags(play_df)

    def __add_rush_pass_flags(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Rush, Pass, Sacks
        """

        play_df = (
            play_df.with_columns(_rush_flag(), _pass_flag())
            .with_columns(
                # --- Sacks----
                sack_vec=pl.when(
                    (pl.col("type.text").is_in(["Sack", "Sack Touchdown"])).or_(
                        (
                            pl.col("type.text").is_in(
                                [
                                    "Fumble Recovery (Own)",
                                    "Fumble Recovery (Own) Touchdown",
                                    "Fumble Recovery (Opponent)",
                                    "Fumble Recovery (Opponent) Touchdown",
                                    "Fumble Return Touchdown",
                                ],
                            )
                        ).and_(pl.col("text").str.contains("(?i)sacked"), pl.col("pass") == True),
                    ),
                )
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                pl.when(pl.col("sack_vec") == True).then(True).otherwise(pl.col("pass")).alias("pass"),
            )
            # A row whose text holds two plays ("AJ Long run for a loss of 1 yard ... fumbled, recovered by Syrac
            # ... AJ Long pass intercepted", 400547746, or a replay's "(Original Play: ...)") matches both regexes
            # (NM-0293: 12 rows 2004-26); ``rush`` is only ever set on run, fumble, safety and penalty types, so
            # the type cannot decide. Unreviewed, the row is the play its text names first; reviewed, the ruling
            # decides (a pass only when it names no run). A sack stays a pass.
            .with_columns(
                _both=(pl.col("rush") == True) & (pl.col("pass") == True) & (pl.col("sack_vec") == False),
                _pass_ruling=pl.when(_ruling_text() == pl.col("text"))
                .then(
                    pl.col("text").str.find(
                        r"(?i:pass (?:complete|incomplete|intercepted))|" + _VENDOR_COMPLETE_RE + r"|\bpassed to\b"
                    )
                    < pl.col("text").str.find(
                        r"run for|\brush (?:(?:left|right|middle) )?(?:for\b|,)|"
                        + "|".join((_RUN_WITH_HOLE_RE, _VENDOR_RUN_RE, _VENDOR_RUN_NO_GAIN_RE))
                    )
                )
                .otherwise(
                    _ruling_text().str.contains(r"(?i)pass (?:complete|incomplete|intercepted)")
                    & ~_ruling_text().str.contains(r"(?i)\b(?:rush(?:es|ed)?|runs?|scrambles?|kneels?)\b")
                )
                .fill_null(False),
            )
            .with_columns(
                pl.when(pl.col("_both") & pl.col("_pass_ruling")).then(False).otherwise(pl.col("rush")).alias("rush"),
                pl.when(pl.col("_both") & ~pl.col("_pass_ruling")).then(False).otherwise(pl.col("pass")).alias("pass"),
            )
            .drop("_both", "_pass_ruling")
        )

        return play_df

    def _repaired_running_scores(self, play_df: pl.DataFrame) -> tuple[list, list]:
        home, away = _scores.repaired_running_scores(play_df, (self.json or {}).get("scoringPlays"), self.gameId)
        if not isinstance(home, list) or not isinstance(away, list):
            raise TypeError("expected home and away running-score lists")
        return home, away

    def __add_team_score_variables(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Repair the running scores before measuring either team's margin or a change of possession."""
        home, away = self._repaired_running_scores(play_df)
        _scores._credit_bundled_conversion(play_df, home, away)
        _scores._credit_overtime_scores(play_df, home, away)
        _settle_late_try_points(
            home,
            away,
            play_df["type.text"].to_list(),
            play_df["text"].to_list(),
            play_df["scoringPlay"].to_list(),
            play_df["period.number"].to_list(),
        )
        return (
            play_df.with_columns(
                pos_team=pl.col("start.pos_team.id"),
                def_pos_team=pl.col("start.def_pos_team.id"),
            )
            .with_columns(
                # Installed before the lags so the score-difference columns read the repaired score.
                # Score repair. ESPN's per-row score is wrong on about 0.7% of rows: a one-row
                # dip or spike that the next row does not repeat (2005 401207158 goes 3-1 ->
                # 7-1 -> 3-0 on a 5-yard run; 2021 401309611 shows 29-10 on two timeout rows
                # between a 29-16 touchdown and a 29-16 kickoff), and occasionally a late
                # attachment (the try's point on the next kickoff row), which persists. The
                # previous version reverted every upward jump on a non-scoring row, so the
                # real score carried by a game's last row ("End of Game" at 29-30 after the
                # winning touchdown row went missing) was thrown away, and never repaired a
                # drop: its "drop" branch returned the row's own value. The rule is now
                # persistence: a change that the next row does not confirm is reverted to the
                # previous row's score -- any drop, or a rise on a non-scoring row -- and the
                # last row, which has no next row, is confirmed by the header's final score.
                # A change that persists (a review reversal, a score the feed attached one
                # row late, the real final) is kept. Scoring rows keep their rises (73% of
                # one-row deviations in the 2004-2026 sample return to the previous score
                # after one row, 19% after two).
                #
                # Each row is judged against the last ACCEPTED score. Two vectorized passes
                # judged it against the feed's previous row, so the row after a reverted
                # glitch looked like an unconfirmed rise and was reverted to the glitch:
                # 401762835 shows 14-21 on the kickoff after BGSU ties it 21-21, and the dip
                # walked two rows forward onto McMillian's go-ahead touchdown (WPA +0.54).
                # And a rise on a non-scoring row that the feed takes back later is not
                # kept however long it persists: ESPN books a field goal's or a safety's
                # points again on the next kickoff and carries them to the next score, where
                # it restates the real board (401752684: USF 15 -> 17 on the free kick after
                # Florida's safety, back to 15 eleven rows later on Florida's touchdown).
                homeScore=pl.Series(home, dtype=play_df.schema["homeScore"]),
                awayScore=pl.Series(away, dtype=play_df.schema["awayScore"]),
            )
            .with_columns(
                is_home=pl.col("pos_team") == pl.col("homeTeamId"),
                # --- Team Score variables ------
                lag_homeScore=pl.col("homeScore").shift(1),
                lag_awayScore=pl.col("awayScore").shift(1),
            )
            .with_columns(
                lag_HA_score_diff=pl.col("lag_homeScore") - pl.col("lag_awayScore"),
                HA_score_diff=pl.col("homeScore") - pl.col("awayScore"),
            )
            .with_columns(
                net_HA_score_pts=pl.col("HA_score_diff") - pl.col("lag_HA_score_diff"),
                H_score_diff=pl.col("homeScore") - pl.col("lag_homeScore"),
                A_score_diff=pl.col("awayScore") - pl.col("lag_awayScore"),
            )
            .drop(["lag_homeScore", "lag_awayScore"])
            .with_columns(
                lag_homeScore=pl.col("homeScore").shift(1),
                lag_awayScore=pl.col("awayScore").shift(1),
            )
            .with_columns(
                lag_homeScore=pl.when(pl.col("lag_homeScore").is_null()).then(0).otherwise(pl.col("lag_homeScore")),
                lag_awayScore=pl.when(pl.col("lag_awayScore").is_null()).then(0).otherwise(pl.col("lag_awayScore")),
            )
            .pipe(self.__possession_scores)
            .pipe(self.__score_transitions)
        )

    @staticmethod
    def __possession_scores(play_df: pl.DataFrame) -> pl.DataFrame:
        """Express both ends of a play from the starting team's perspective."""
        return (
            play_df.with_columns(
                pl.when(pl.col("game_play_number") == 1)
                .then(0)
                .otherwise(pl.col("lag_homeScore"))
                .alias("start.homeScore"),
                pl.when(pl.col("game_play_number") == 1)
                .then(0)
                .otherwise(pl.col("lag_awayScore"))
                .alias("start.awayScore"),
                pl.col("homeScore").alias("end.homeScore"),
                pl.col("awayScore").alias("end.awayScore"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("homeScore"))
                .otherwise(pl.col("awayScore"))
                .alias("pos_team_score"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("awayScore"))
                .otherwise(pl.col("homeScore"))
                .alias("def_pos_team_score"),
            )
            .with_columns(
                pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("start.homeScore"))
                .otherwise(pl.col("start.awayScore"))
                .alias("start.pos_team_score"),
                pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("start.awayScore"))
                .otherwise(pl.col("start.homeScore"))
                .alias("start.def_pos_team_score"),
            )
            .with_columns(
                (pl.col("start.pos_team_score") - pl.col("start.def_pos_team_score")).alias("start.pos_score_diff"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("end.homeScore"))
                .otherwise(pl.col("end.awayScore"))
                .alias("end.pos_team_score"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("end.awayScore"))
                .otherwise(pl.col("end.homeScore"))
                .alias("end.def_pos_team_score"),
            )
            .with_columns(
                (pl.col("end.pos_team_score") - pl.col("end.def_pos_team_score")).alias("end.pos_score_diff"),
                pl.col("pos_team").shift(1).alias("lag_pos_team"),
            )
        )

    @staticmethod
    def __score_transitions(play_df: pl.DataFrame) -> pl.DataFrame:
        """Track possession across rows and orient the previous margin for kickoffs and turnovers."""
        return (
            play_df.with_columns(
                pl.when(pl.col("lag_pos_team").is_null())
                .then(pl.col("pos_team"))
                .otherwise(pl.col("lag_pos_team"))
                .alias("lag_pos_team"),
                pl.col("pos_team").shift(-1).alias("lead_pos_team"),
                pl.col("pos_team").shift(-2).alias("lead_pos_team2"),
                (pl.col("pos_team_score") - pl.col("def_pos_team_score")).alias("pos_score_diff"),
            )
            .with_columns(
                pl.col("pos_score_diff").shift(1).alias("lag_pos_score_diff"),
            )
            .with_columns(
                pl.when(pl.col("lag_pos_score_diff").is_null())
                .then(0)
                .otherwise(pl.col("lag_pos_score_diff"))
                .alias("lag_pos_score_diff"),
            )
            .with_columns(
                # The points scored on the play, signed for the possessing team (sportsdataverse-py#1089).
                # The running margin's move (_RUNNING_MARGIN_MOVE) was this column before and read -70
                # when ESPN's score fell to 0 for a few rows and came back; each team's points are
                # instead what its running-best score gained on the row, so a drop never counts.
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(_points_on_row("homeScore") - _points_on_row("awayScore"))
                .otherwise(_points_on_row("awayScore") - _points_on_row("homeScore"))
                .alias("pos_score_pts"),
                pl.when((pl.col("kickoff_play") == True).and_(pl.col("lag_pos_team") == pl.col("pos_team")))
                .then(pl.col("lag_pos_score_diff"))
                .when((pl.col("kickoff_play") == True).or_(pl.col("lag_pos_team") != pl.col("pos_team")))
                .then(-1 * pl.col("lag_pos_score_diff"))
                .otherwise(pl.col("lag_pos_score_diff"))
                .alias("pos_score_diff_start"),
            )
            .with_columns(
                pl.when(pl.col("pos_score_diff_start").is_null() == True)
                .then(pl.col("pos_score_diff"))
                .otherwise(pl.col("pos_score_diff_start"))
                .alias("pos_score_diff_start"),
                # nflfastR's receive_2h_ko: only a first-half row can still be waiting for that kickoff
                pl.when((pl.col("period") <= 2).and_(pl.col("start.pos_team.id") == pl.col("firstHalfKickoffTeamId")))
                .then(True)
                .otherwise(False)
                .alias("start.pos_team_receives_2H_kickoff"),
                pl.when((pl.col("period") <= 2).and_(pl.col("end.pos_team.id") == pl.col("firstHalfKickoffTeamId")))
                .then(True)
                .otherwise(False)
                .alias("end.pos_team_receives_2H_kickoff"),
                pl.when(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
                .then(False)
                .otherwise(True)
                .alias("change_of_poss"),
            )
            .with_columns(
                pl.when(pl.col("change_of_poss").is_null() == True)
                .then(False)
                .otherwise(pl.col("change_of_poss"))
                .alias("change_of_poss"),
            )
        )

    def __add_new_play_types(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Resolve labels before finalizing the provider score and touchdown flags."""
        play_df = _classify_plays(play_df, ruling=_ruling_text())
        play_df = _type_espn_scored_rows(play_df)

        # The touchdown flag was read off the feed's type before the retyping above; a row
        # that is a touchdown only by its new type (an own fumble taken in, a field goal or
        # kickoff returned for the score) carries it too. td_play follows: 2014+ summary text
        # ("Joseph Ajeigbe 12 Yd Interception Return (Ross Martin Kick)") never says "touchdown".
        _td_type = pl.col("type.text").str.contains("(?i)touchdown") & ~_touchdown_negated()
        play_df = play_df.with_columns(
            touchdown=_td_type,
            td_play=(pl.col("td_play") == True) | _td_type,  # noqa: E712
        )
        return play_df.drop("_own_fumble_td", strict=False)

    def __setup_penalty_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Penalty flag
            * Penalty declined
            * Penalty no play
            * Penalty off-set
            * Penalty 1st down conversion
            * Penalty in text
            * Yds Penalty
        """
        ##-- 'Penalty' in play text ----
        play_df = (
            _penalty_ruling_flags(play_df)
            .with_columns(penalty_detail=_penalty_detail())
            .with_columns(
                penalty_text=pl.when(pl.col("penalty_flag") == True)
                .then(pl.col("text").str.extract(r"(?i)Penalty(.+)", 1))
                .otherwise(None),
            )
            .with_columns(
                # Direct signed-integer capture. The prior fragment capture
                # (".{0,3} yards") produced garbage on 40% of rows measured
                # against 2004-2025 ('U (', 'k 8'); a numeric grab cannot.
                yds_penalty=pl.when(pl.col("penalty_flag") == True)
                # Int64 like the other yardages (it was a String through 2026: the extract was never cast)
                # Fox states yards on every foul, declined ones too, and the nominal "(15 Yards)" before a
                # half-distance face mask's "4 yards, accepted": its accepted foul's yards first (no ESPN season writes
                # ", accepted"). CBS writes it without the comma. A longer number is ESPN's garbage and none of its
                # digits are the foul's ("tripping ... 1035 yards" read 35): the chain in __add_yardage_cols then
                # takes the play's repaired yardage.
                .then(
                    pl.coalesce(
                        pl.col("penalty_text").str.extract(r"(?i)\b(\d{1,3}) yards?,? accepted\b", 1),
                        pl.col("penalty_text").str.extract(r"(?:^|\D)(-?\d{1,3})\)?\s*(?i:yards?|yds?)\b", 1),
                    ).cast(pl.Int64)
                )
                .otherwise(None),
            )
            .with_columns(
                yds_penalty=pl.when(
                    (pl.col("penalty_flag") == True).and_(
                        pl.col("yds_penalty").is_null(),
                        pl.col("text").str.contains(r"(?i)ards\)"),
                    ),
                )
                .then(
                    # The parenthesized form, "(15 Yards)". The prior expression here
                    # was the same ".{0,4} before yards" fragment capture the comment
                    # above records as producing garbage, and its alternation was
                    # mis-grouped besides -- group 1 exists only in the first branch, so
                    # the other three always returned null. Grab the number directly.
                    pl.col("text").str.extract(r"\((-?\d{1,3})\s*(?i:yards?|yds?)\)", 1).cast(pl.Int64)
                )
                .otherwise(pl.col("yds_penalty")),
            )
        )

        return play_df

    def __add_play_category_flags(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            # A completion on a Penalty-typed play that stood counts below (``completion``), and so
            # does a touchdown ``_type_espn_scored_rows`` retyped "Passing Touchdown" after the rush /
            # pass flags were set: the play is a pass too, else it was a completion without a pass or
            # an attempt (NM-0293: 102 rows 2008-26, 72 of them 2026). A row flagged rush stays a rush.
            # With the flags final, a run or pass filed with an impossible down or spot is repaired before
            # anything below reads them (``downs_turnover``, ``pos_score_diff_end``; NM-0319).
            _repair_snap_spot_and_down(
                play_df.with_columns(
                    pl.when(
                        (
                            pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Passing Touchdown"])
                            | (
                                (pl.col("type.text") == "Penalty")
                                & pl.col("text").str.contains(r"(?i)pass complete").fill_null(False)
                                & (pl.col("penalty_no_play") == False)
                            )
                        ).fill_null(False)
                        & (pl.col("rush") == False)
                    )
                    .then(True)
                    .otherwise(pl.col("pass"))
                    .alias("pass"),
                )
            )
            .with_columns(
                **_sacks_and_interceptions(),
                # --- Pass Completions, Attempts and Targets -------
                completion=_pass_completion(),
                **_pass_attempts_and_targets(),
                **_touchdown_flags(),
                # --- Pass depth/direction + rush direction (Game on Paper matrix fields) ---
                # Read from the phrase ESPN writes for a charted pass, "pass [complete|incomplete]
                # short|deep left|middle|right" (football/espn_text.py PASS_DEPTH_RE /
                # PASS_DIRECTION_RE); null when the phrase is absent (sacks, screens, and almost
                # every play before 2025 Week 9, whose text omits it; the older "pass up the
                # middle" and the 2004 feed's "pass incomplete to the left side." / "pass across
                # the middle" still give a direction).
                # Depth: ESPN's "short" | "deep" -- deep is 20+ air yards, short anything under
                # Direction: "left" | "middle" | "right"
                pass_depth=pl.when(pl.col("pass") == True)
                .then(pl.col("text").str.extract(_espn_text.PASS_DEPTH_RE, 1))
                .otherwise(None),
                pass_direction=pl.when(pl.col("pass") == True)
                .then(pl.col("text").str.extract(_espn_text.PASS_DIRECTION_RE, 1))
                .otherwise(None),
                # Rush direction from the rush clause's gap phrase ("rush left", "left end",
                # "up the middle", 2003-04's "rushed right side"), not from a later clause
                # (football/espn_text.py RUSH_DIRECTION_RE / rush_direction).
                rush_direction=pl.when(pl.col("rush") == True).then(_espn_text.rush_direction("text")).otherwise(None),
                # QB pressured into a hurried throw -- ESPN appends "QB hurried by
                # #NN X.Name" to the play text. A whitespace-bounded flag (null text
                # -> False) so it stays a clean boolean for downstream filters/models.
                # It records hurried incompletions far more than pressures: on 2026 FBS
                # Weeks 1-12 it is on 21.8% of incompletions, 1.0% of completions and 2.8%
                # of sacks, and 236 of 1,517 FBS defense-games have none.
                qb_hurry=pl.col("text").str.contains(r"(?i)\shurried by\s").fill_null(False),
                **_turnovers_and_kicks(),
            )
            # who hurried the throw: name + jersey from the text, the id later from the defense's roster
            .with_columns(_qb_hurrier_cols())
            .with_columns(
                pl.when(pl.col("fg_attempt") == True)
                .then(pl.col("yds_fg") - 17)
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone"),
            )
            .with_columns(_categories.fill_start_distance(kickoff_vec))
        )
        play_df = self.__scrimmage_flags(play_df)
        return self.__scoring_results(play_df)

    @staticmethod
    def __snap_and_kneel_flags(play_df: pl.DataFrame) -> pl.DataFrame:
        """Classify eligible plays and kneels from the ruling text, preserving the original text for direction."""
        return (
            play_df.with_columns(
                **_categories.units_and_special_teams(),
                play=pl.when(
                    (pl.col("type.text").is_in(["Timeout", "End Period", "End of Half", "Penalty"]) == False)
                    | _yardage.penalty_typed_carry_or_pass()
                )
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                # Presentational-token-stripped play text (leading game clock, the
                # No-Huddle/Shotgun formation tags, and the depth/direction modifiers
                # short|deep|left|middle|right) so verb-anchored parsers match modern
                # ESPN phrasing -- e.g. "rush middle for 5 yards" -> "rush for 5 yards".
                # Without this, main's `rush for`/`complete to` extractors miss every
                # play that carries a direction word. Ported from cfbfastR-cfb-data
                # 0.36-live. pass_direction/rush_direction still read raw `text`. A replay
                # review's account of the reversed call is no part of it: "pass incomplete
                # ... (Original Play: ... pass complete ... for 29 yards ...)" read 29
                # receiving yards on an incompletion.
                cleaned_text=(
                    _ruling_text()
                    .str.replace(r"^\(\d{1,2}:\d{2}\)\s*", "")
                    .str.replace_all(r"(?i)\s*No Huddle-Shotgun\s+", " ")
                    .str.replace_all(r"(?i)No Huddle-", "")
                    .str.replace_all(r"(?i)\s*Shotgun\s+", " ")
                    # Two passes: depth ("short"/"deep") then direction. ESPN stacks
                    # them ("complete short right to"); a single combined pass would
                    # consume the shared space and strip only the first modifier.
                    .str.replace_all(r"(?i) (short|deep) ", " ")
                    .str.replace_all(r"(?i) (left|middle|right) ", " ")
                    .str.replace_all(r"\s+", " ")
                    .str.strip_chars()
                ),
            )
            .with_columns(
                # Kneel-down detection (ported 0.36-live). Guards first (special
                # teams, non-scrimmage type, pass) so the text matches only apply to
                # genuine offensive kneels; then explicit "kneel"/"takes a knee", and
                # finally an end-of-half/-game TEAM-rush-for-(-1/-2) heuristic for
                # plays ESPN anonymizes without the word "kneel".
                kneel_down=pl.when(pl.col("sp") == True)
                .then(False)
                .when(
                    pl.col("type.text").is_in(
                        [
                            "Timeout",
                            "Extra Point Good",
                            "Extra Point Missed",
                            "Two-Point Pass",
                            "Two-Point Rush",
                            "Penalty",
                        ],
                    ),
                )
                .then(False)
                .when(pl.col("pass") == True)
                .then(False)
                .when(
                    pl.col("cleaned_text").str.contains(r"(?i)\bkneel(?:s|ed|ing|downs?)?\b")
                )  # not "Mckneely-Harris" or "Kneeland" (NM-0293)
                .then(True)
                .when(pl.col("cleaned_text").str.contains(r"(?i)takes a knee"))
                .then(True)
                .when(
                    (
                        ((pl.col("start.adj_TimeSecsRem") <= 1860).and_(pl.col("start.adj_TimeSecsRem") >= 1800)).or_(
                            (pl.col("start.adj_TimeSecsRem") <= 60).and_(pl.col("start.adj_TimeSecsRem") >= 0),
                        )
                    ).and_(
                        pl.col("cleaned_text").str.contains(r"(?i)^team run for a loss of (?:1 yard|2 yards)"),
                    ),
                )
                .then(True)
                .otherwise(False),
            )
        )

    @staticmethod
    def __scrimmage_flags(play_df: pl.DataFrame) -> pl.DataFrame:
        """Derive scrimmage and possession after the repaired snap and turnover flags."""
        return (
            CFBPlayProcess.__snap_and_kneel_flags(play_df)
            .with_columns(
                scrimmage_play=pl.when(
                    (pl.col("sp") == False)
                    .and_(pl.col("kneel_down") == False)
                    .and_(
                        # a run or pass that stands is a snap, whatever label ESPN gave its foul (NM-0469)
                        _yardage.penalty_typed_carry_or_pass()
                        | pl.col("type.text")
                        .is_in(
                            [
                                "Timeout",
                                "Extra Point Good",
                                "Extra Point Missed",
                                "Two-Point Pass",
                                "Two-Point Rush",
                                "Penalty",
                            ],
                        )
                        .not_(),
                    )
                    # a field goal a penalty wiped out (No Play): no attempt (fg_attempt), and no snap either
                    .and_((_no_play_kick() & pl.col("text").str.contains(r"(?i)field goal").fill_null(False)) == False),
                )
                .then(True)
                .otherwise(False),
                # --- Change of pos_team by lead('pos_team', 1)----
                # EX-3.4-b: ESPN files a Timeout row under the team that CALLED it, so a
                # defensive timeout is no change of possession. A Timeout row never carries
                # one, and a play followed by stoppage rows (Timeout, End Period, End of Half,
                # in any number) is compared with the next row that is none of them.
                # (401864518: NDSU's sack-fumble, UNLV's timeout, NDSU's punt read as two
                # turnovers; the old lead2 rule also misread Timeout + Timeout and
                # Timeout + End Period.) A play followed by a real row keeps the old rule.
                change_of_pos_team=pl.when(pl.col("type.text") == "Timeout")
                .then(False)
                .when(pl.col("lead_play_type").is_in(_STOPPAGE_TYPES))
                .then(
                    (
                        pl.col("pos_team") != _next(pl.col("pos_team"), pl.col("type.text").is_in(_STOPPAGE_TYPES))
                    ).fill_null(True)
                )
                .when(pl.col("pos_team") == pl.col("lead_pos_team"))
                .then(False)
                .when((pl.col("lead_play_type").is_null()).and_(pl.col("pos_team") == pl.col("lead_pos_team2")))
                .then(False)
                .otherwise(True),
            )
            .with_columns(**_categories.possession_margin(end_change_vec))
            .with_columns(
                pos_score_diff_end=pl.when(
                    (_RUNNING_MARGIN_MOVE.abs() >= 8)
                    .and_(_SCORED_OR_TWO_POINT_RUSH.not_())
                    .and_(pl.col("change_of_pos_team") == False),
                )
                .then(pl.col("pos_score_diff_start"))
                .when(
                    (_RUNNING_MARGIN_MOVE.abs() >= 8)
                    .and_(_SCORED_OR_TWO_POINT_RUSH.not_())
                    .and_(pl.col("change_of_pos_team") == True),
                )
                .then(-1 * pl.col("pos_score_diff_start"))
                .otherwise(pl.col("pos_score_diff_end")),
                **_categories.fumble_outcomes(),
            )
        )

    @staticmethod
    def __scoring_results(play_df: pl.DataFrame) -> pl.DataFrame:
        """Resolve kicks and tries using this league's ruling and scoring conventions."""
        # field_goal_result is always derivable; extra_point_result and
        # two_point_conv_result require pointAfterAttempt.* from the ESPN API
        # (present on TD plays in modern data; absent for very old seasons).
        scoring_exprs: list = [
            # a kick a penalty wiped out (NO PLAY) has no result, as in nflverse
            pl.when((pl.col("fg_attempt") == True) & (pl.col("penalty_no_play") == False).fill_null(True))
            .then(
                pl.when(pl.col("fg_made") == True)
                .then(pl.lit("made"))
                .when(
                    pl.col("type.text").str.contains(r"(?i)blocked")
                    # ESPN types some blocks "Field Goal Missed" ("... field goal BLOCKED.")
                    | (
                        # the ruling that stood: a reversed review reprints the call it overturned
                        _ruling_text().str.contains(_FG_BLOCKED_TEXT).fill_null(False)
                    )
                )
                .then(pl.lit("blocked"))
                .otherwise(pl.lit("missed"))
            )
            .otherwise(None)
            .alias("field_goal_result"),
        ]
        if "pointAfterAttempt.abbreviation" in play_df.columns and "pointAfterAttempt.value" in play_df.columns:
            scoring_exprs += [
                # extra_point_result: "good" | "blocked" | "failed" | null (non-TD plays)
                pl.when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)extra point"))
                .then(
                    pl.when(pl.col("pointAfterAttempt.value") == 1.0)
                    .then(pl.lit("good"))
                    .when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)block"))
                    .then(pl.lit("blocked"))
                    .otherwise(pl.lit("failed"))
                )
                .otherwise(None)
                .alias("extra_point_result"),
                # two_point_conv_result: "success" | "failure" | null (non-TD plays). The
                # offense's result, as in nflfastR: when the defense returns the try the value
                # can be ITS two (401525860: "Two Point Rush", value 2, score +6, and a
                # "Defensive 2pt Conversion" row next). Where the row's net points settle it -- 8
                # (touchdown and two) or 6, either sign -- the scoreboard wins. The 2004-26 corpus has
                # 24 such rows where the two disagree, all 2019-26 and none followed by a try row of
                # its own; on 23 the scoring team's running score is consistent with ESPN's official
                # final, the 24th is one point off (sportsdataverse-py#1636; 401282256: value 2, +6;
                # 401858241: value 0, +8 after a pass-interference re-try "rush attempt Successful").
                pl.when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)two.?point"))
                .then(
                    pl.when(pl.col("pos_score_pts").abs() == 8)
                    .then(pl.lit("success"))
                    .when(pl.col("pos_score_pts").abs() == 6)
                    .then(pl.lit("failure"))
                    .when(
                        (pl.col("pointAfterAttempt.value") == 2.0).and_(
                            pl.col("type.text").shift(-1).ne_missing("Defensive 2pt Conversion")
                        )
                    )
                    .then(pl.lit("success"))
                    .otherwise(pl.lit("failure"))
                )
                .otherwise(None)
                .alias("two_point_conv_result"),
            ]
        play_df = play_df.with_columns(scoring_exprs)

        # The defense's return of a try for two, flagged (as nflverse and the NFL processor do)
        # on the one row that carries its -2: the "Defensive 2pt Conversion" row, else a
        # touchdown row whose text folds the return in with no such row after it -- 2010's
        # "... for a TOUCHDOWN. Cam Miller extra point blocked returned by Kenny Okoro for two
        # point conversion" (302450154), the one such row 2004-26. 2016's "(X PAT BLOCKED)
        # Shaun Crawford return for defensive PAT" is followed by its own D2C row. A CFB
        # return is always a made two, so the two flags agree.
        _next_play_type = (
            pl.when(pl.col("type.text").is_in(_CLOCK_STOPPAGES))
            .then(None)
            .otherwise(pl.col("type.text"))
            .backward_fill()
            .shift(-1)
        )
        _def_two = (
            (pl.col("type.text") == "Defensive 2pt Conversion")
            | (
                (pl.col("td_play") == True)  # noqa: E712
                & ~pl.col("type.text").is_in(_TRY_TYPES)
                & pl.col("text").str.contains(_DEFENSIVE_TRY_RETURN)
                & _next_play_type.ne_missing("Defensive 2pt Conversion")
            )
        ).fill_null(False)
        play_df = play_df.with_columns(
            _def_two.alias("defensive_two_point_attempt"),
            _def_two.alias("defensive_two_point_conv"),
        )

        return play_df

    def __add_yardage_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = _add_yardage(play_df, _penalty_enforced())
        return _unmirror_kick_landings(_derive_special_teams_from_field_position(play_df))

    def __add_air_yards_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Derive air yards / yards-after-catch from the ESPN play text.

        ESPN annotates pass plays with the on-field catch/target point as
        ``"caught at OU35"`` (completions) or ``"thrown to TEX42"`` (targets).
        The stated yardline is relative to whichever team owns that side of the
        field, not the offense, so the abbreviation in the text has to be sided
        as possessing-vs-defending. The 2025+ vendor text uses each school's OWN
        abbreviation (``UHM``, ``GSO``, ``USC`` for South Carolina, ``Sac St``,
        ``BC.``) which frequently is not ESPN's ``homeTeamAbbrev`` /
        ``awayTeamAbbrev`` (``HAW``, ``GASO``, ``SC``) -- in 2025 that dropped
        one whole team's plays in a quarter of new-template games. So the side
        is resolved in this order:

        1. the game's own text: every ``"... to the ABC nn"`` end spot is
           compared with ESPN's numeric ``end.yardsToEndzone`` and votes for
           ``ABC`` being the possessing or the defending team
           (:func:`_spot_side_map`); the majority per abbreviation wins;
        2. ESPN's abbreviations through the prefix-tolerant :func:`_abbr_compat`
           (BUF/BUFF still resolves);
        3. otherwise null -- never a guess.

        Then converted to yards-to-endzone:

        * catch abbrev on the possessing team's side -> ``100 - yardline``
        * catch abbrev on the defending team's side  -> ``yardline``
        * a spot at the 50 -> ``50`` (no abbreviation needed)
        * no air-yards text / unresolved abbreviation -> null

        ``air_yards = start.yardsToEndzone - air_yardsToEndzone`` and
        ``yards_after_catch = statYardage - air_yards`` (completed passes only;
        ``statYardage`` is ESPN's reliable net-yardage field == ``air_yards +
        YAC``). Ported from the cfbfastR-cfb-data air-yards derivation
        (R/pandas ``0.36-live``); the original character-count cosine-similarity
        disambiguation is replaced by the codebase's abbreviation matcher, and
        the R's ``yds_receiving`` (same quantity, but its sdv-py text extractor
        is empty on modern ESPN text) by ``statYardage``.

        Args:
            play_df: the in-flight plays frame; must already carry ``text``,
                ``start.yardsToEndzone``, ``pos_team`` / ``def_pos_team`` (team
                ids), ``homeTeamId`` / ``awayTeamId``, ``homeTeamAbbrev`` /
                ``awayTeamAbbrev``, ``statYardage`` and ``completion``.

        Returns:
            polars.DataFrame: the frame with ``air_yardsToEndzone``,
            ``air_yards`` and ``yards_after_catch`` (all nullable ``Int64``)
            appended.
        """
        home_u = pl.col("homeTeamAbbrev").str.to_uppercase()
        away_u = pl.col("awayTeamAbbrev").str.to_uppercase()
        # pos_team / def_pos_team are team ids; map each back to its abbreviation
        # for THIS play so the catch-point abbrev can be sided against them.
        pos_abbr = pl.when(pl.col("pos_team") == pl.col("homeTeamId")).then(home_u).otherwise(away_u)
        def_abbr = pl.when(pl.col("def_pos_team") == pl.col("homeTeamId")).then(home_u).otherwise(away_u)

        play_df = _with_catch_spot(play_df)
        play_df = play_df.with_columns(
            air_yardsToEndzone=pl.when(pl.col("_catch_yardline").is_null())
            .then(pl.lit(None, dtype=pl.Int64))
            # midfield is 50 from either endzone; the text often carries no abbreviation there
            .when(pl.col("_catch_yardline") == 50)
            .then(pl.lit(50, dtype=pl.Int64))
            .when(pl.col("_catch_abbr").is_null())
            .then(pl.lit(None, dtype=pl.Int64))
            # game-learned side of the field
            .when(pl.col("_catch_team") == pl.col("pos_team"))
            .then(100 - pl.col("_catch_yardline"))
            .when(pl.col("_catch_team") == pl.col("def_pos_team"))
            .then(pl.col("_catch_yardline"))
            # possessing-team side of the field: yards still to go from the catch point
            .when(_abbr_compat(pl.col("_catch_abbr"), pos_abbr))
            .then(100 - pl.col("_catch_yardline"))
            # defending-team side: the stated yardline IS the distance to the endzone
            .when(_abbr_compat(pl.col("_catch_abbr"), def_abbr))
            .then(pl.col("_catch_yardline"))
            .otherwise(pl.lit(None, dtype=pl.Int64)),
        )
        play_df = play_df.with_columns(
            air_yards=(pl.col("start.yardsToEndzone").cast(pl.Int64) - pl.col("air_yardsToEndzone")),
        ).with_columns(
            # YAC = total play yardage - air yards. statYardage is ESPN's reliable
            # net-yards field (== air_yards + YAC for a completion); the R source's
            # yds_receiving is the same quantity but its sdv-py text extractor is
            # empty on modern ESPN text ("complete short middle to ...") so it can't
            # be used here.
            yards_after_catch=pl.when(pl.col("completion") == True)
            .then(_yardage.ball_yards(play_df.columns).cast(pl.Int64) - pl.col("air_yards"))
            .otherwise(pl.lit(None, dtype=pl.Int64)),
        )
        return play_df.drop("_catch_abbr", "_catch_yardline", "_catch_team")

    def __add_player_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        return (
            play_df.pipe(_credit_pass_and_rush)
            .pipe(_credit_defenders_and_punts)
            .pipe(_credit_kick_returns)
            .pipe(_credit_fumbles)
            .pipe(_publish_player_names)
            .pipe(_credit_laterals)
        )

    def __add_text_features(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Formation, out of bounds, spots, review, kick crew and text tacklers (``cfb_text_features``)."""
        from sportsdataverse.cfb.cfb_text_features import _add_text_features  # it imports this module

        return _add_text_features(play_df)

    def __add_xp_suffix_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Extra points 2014+ -- parsed from the TD play's parenthetical suffix.

        Through 2013 an extra point is its own row (``Extra Point Good/Missed``,
        ~6/game); from 2014 there is NO XP row -- the try lives as a suffix on
        the touchdown play text: ``(Nick Rice KICK)`` / ``(... PAT MISSED)`` /
        ``(... PAT BLOCKED)``, plus a title-case ``(Name Kick)`` form in
        summary-only games and a 2025 stats.ncaa inline form
        ``#49 G.Meadors kick attempt good|failed``. Validated against the ESPN
        kicking box per (game, kicker): xpm 94.6-97.3% / xpa 93.0-95.1% exact
        for every season 2014-2025, from a 9% baseline. Through 2013 the XP row
        itself carries the flags and the kicker (the paren patterns fire zero
        times there; the NCAA inline pattern is season-gated because 2010-2013
        old-NCAA texts contain it for XPs that already have their own rows).
        """
        if "text" not in play_df.columns or "season" not in play_df.columns:
            return play_df

        xp_made_re = r"(?i)\(\s*([^()]*?)\s+kick\s*\)"
        xp_miss_kw_re = r"(?i)\(\s*([^()]*?)\s*\b(?:pat|kick)\s+(?:missed|blocked|failed)\s*\)"
        xp_miss_bare_re = r"(?i)\(\s*([^()]+?)\s+(?:missed|blocked)\s*\)"
        xp_ncaa_re = r"(?i)(?:#\d+\s+)?([A-Z][\w'\.\-]*(?:\s[A-Z][\w'\.\-]+)*)\s+kick attempt\s+(good|failed)"
        xp_old_re = r"(?i)[.,]\s+([A-Z][\w'\.\-]*(?:\s[A-Z][\w'\.\-]+)*)\s+extra point\s+(good|missed|blocked|no good)"

        is_td_row = (pl.col("td_play") == True) | pl.col("type.text").str.contains("(?i)touchdown")  # noqa: E712
        folded_kick_row = _folded_kick_row(play_df, is_td_row, xp_old_re, xp_ncaa_re)
        gated = (
            ((pl.col("season") >= CFB_ESPN_TRY_ON_TD_ROW_FROM) | folded_kick_row)
            & is_td_row
            & pl.col("text").is_not_null()
        )

        made_name = pl.col("text").str.extract(xp_made_re, 1)
        miss_kw_name = pl.col("text").str.extract(xp_miss_kw_re, 1)
        miss_bare_name = pl.col("text").str.extract(xp_miss_bare_re, 1)
        ncaa_name = pl.col("text").str.extract(xp_ncaa_re, 1)
        # lower-cased: 2007-13 writes "kick attempt GOOD" (2014+ always "good")
        ncaa_result = pl.col("text").str.extract(xp_ncaa_re, 2).str.to_lowercase()
        vendor_name = pl.coalesce(
            pl.col("text").str.extract(_VENDOR_XP_RE, 1), pl.col("text").str.extract(_VENDOR_PAT_RE, 1)
        )
        vendor_result = pl.coalesce(
            pl.col("text").str.extract(_VENDOR_XP_RE, 2), pl.col("text").str.extract(_VENDOR_PAT_RE, 2)
        ).str.to_lowercase()

        def _guard(e: pl.Expr) -> pl.Expr:
            # a captured "name" that is really a 2pt phrase is nulled
            return pl.when(e.str.contains("(?i)two|conversion")).then(pl.lit(None, dtype=pl.Utf8)).otherwise(e)

        # fill_null(False) is load-bearing: Kleene logic makes `False | null` null,
        # and (ncaa_result == "good") is null wherever the pattern did not match.
        old_name = pl.when(folded_kick_row).then(pl.col("text").str.extract(xp_old_re, 1))
        old_result = pl.when(folded_kick_row).then(pl.col("text").str.extract(xp_old_re, 2).str.to_lowercase())

        made = (
            made_name.is_not_null()
            | (ncaa_result == pl.lit("good"))
            | (old_result == pl.lit("good"))
            | vendor_result.is_in(["good", "made"])
        ).fill_null(False)
        missed = (
            miss_kw_name.is_not_null()
            | _guard(miss_bare_name).is_not_null()
            | (ncaa_result == pl.lit("failed"))
            | old_result.is_in(["missed", "blocked", "no good"])
            | vendor_result.is_in(["missed", "blocked", "no good"])
        ).fill_null(False)
        kicker = pl.coalesce(
            made_name, miss_kw_name, _guard(miss_bare_name), ncaa_name, old_name, vendor_name
        ).str.strip_chars()

        standalone, sa_good, sa_kicker = _standalone_kick(is_td_row)

        return play_df.with_columns(
            pl.when(standalone).then(True).when(gated).then(made | missed).otherwise(False).alias("xp_attempt"),
            pl.when(standalone).then(sa_good).when(gated).then(made).otherwise(False).alias("xp_made"),
            pl.when(standalone)
            .then(pl.when(sa_kicker.str.len_chars() > 0).then(sa_kicker))
            .when(gated & (made | missed))
            .then(pl.when(kicker.str.len_chars() > 0).then(kicker))
            .otherwise(pl.lit(None, dtype=pl.Utf8))
            .alias("xp_kicker_player_name"),
        )

    def __add_attribution_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Resolve the credited team per play (shared football attribution, CFB text parsers)."""
        play_df = _add_attribution_cols(
            play_df,
            parse_recovery_abbrevs=_parse_recovery_abbrevs,
            parse_recovery_sides=_recovery_sides_by_recoverer(self.__box_sides(play_df)),
            parse_penalty_team_side=_parse_penalty_team_side,
            parse_penalty_spot=_parse_penalty_spot,
            penalty_team_text=_penalty_team_text(),
            penalty_side=_side_named_by_nickname(),
            sign_penalty_yards=True,
            # out of bounds is no recovery: the ball went over on downs, not on the fumble
            void_fumble=pl.col("text").str.contains(_FUMBLED_OUT_ON_DOWNS_RE)
            & ~pl.col("text").str.contains(r"(?i)recovered by"),
        )
        if {"pos_fumble_lost", "def_fumble_lost"} <= set(play_df.columns):
            # fumble_lost was "a fumble and the ball changed hands", which calls a punt returner who
            # recovers his own fumble a loss and misses a muffed punt the kicking team recovers. The
            # recovering team read from the text matches ESPN's box: 2014-20 team fumbles lost
            # 79.5% -> 97.9% exact.
            lost = (pl.col("pos_fumble_lost") == True) | (pl.col("def_fumble_lost") == True)  # noqa: E712
            play_df = play_df.with_columns(
                fumble_lost=lost,
                fumble_recovered=(pl.col("fumble_vec") == True) & ~lost,  # noqa: E712
            )
        return play_df

    def __add_two_point_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """nflfastR's ``two_point_attempt`` / ``two_point_pass`` / ``two_point_rush`` (Boolean), one row per try.

        The offense's try is on its own row (a ``_TWO_POINT_TRY_TYPES`` row: 2004-13, 2020+, overtime) or folded
        into its touchdown row (2014+): "(X pass to Y for Two-Point Conversion)", "(Two-Point Run Conversion
        Failed)", the 2025+ "... TOUCHDOWN, clock 01:34 #98 R.Harris rush attempt failed", or ESPN's
        ``pointAfterAttempt`` alone. A touchdown row whose try has its own row after it leaves the try to that
        row (282432641 writes it on both). A try the defense returned counts once: on the touchdown row when it
        names the try ("Two Point Rush" / failure, 401525860), else on the "Defensive 2pt Conversion" row that
        does ("Evans, D. pass attempt failed (intercepted), returned by Hamlin, M for defensive PAT.",
        272650152). A kick returned for two is no two-point try, nor is a try a penalty wiped out (the re-try
        is its own row). Pass or rush is ESPN's (the row type, then ``pointAfterAttempt.text``), else the try's
        own words, never the touchdown's; a try that names neither ("(Two-Point Conversion failed)") is False
        in both.
        """
        if "text" not in play_df.columns:
            return play_df
        t = pl.col("type.text")
        text = pl.col("text").fill_null("")
        has = set(play_df.columns)
        paa = (
            pl.col("pointAfterAttempt.text").cast(pl.Utf8) if "pointAfterAttempt.text" in has else pl.lit(None, pl.Utf8)
        )
        result = pl.col("two_point_conv_result") if "two_point_conv_result" in has else pl.lit(None, pl.Utf8)
        # the offense's words: the defense's return of a kick ("... returned by Kenny Okoro for two point
        # conversion", 302450154) and a review's "(Original Play: ...)" are not the try
        words = (
            text.str.replace_all(_DEFENSIVE_TRY_RETURN, "")
            .str.to_lowercase()
            .str.replace_all(r"\(original play:[^)]*\)", "")
        )
        try_words = pl.coalesce(
            # the 2025+ vendor form; the last attempt is the one that stood
            words.str.extract_all(r"(?:pass|rush) attempt (?:failed|successful)").list.last(),
            # not a bare "2 pt": "(Kyle Brindza PAT blocked, returned by defense for 2 pt conv)" is a kick
            words.str.extract(r"\(([^()]*(?:conversion|(?:two|2) pt (?:pass|rush))[^()]*)\)", 1),
            # a kick cannot be intercepted: "... for a TD, (Phil Jurkovec intercepted )" (401234597, no
            # pointAfterAttempt; the defense's row reads only "Trey Morrison return for defensive PAT")
            words.str.extract(r"\(([^()]*\bintercepted\b[^()]*)\)", 1),
            # the whole sentence, so a 2004-13 passer written before the words is read: "... for a
            # TOUCHDOWN. Graham Harrell pass to Detron Lewis two-point conversion GOOD."
            words.str.extract(r"([^.]*(?:two|2)[- ]point (?:conversion|pass|rush).*)$", 1),
        )
        stop = t.is_in(_CLOCK_STOPPAGES)
        # 2004-13 types many tries as the kick ("Aaron Murray pass attempt failed .", Extra Point Missed; ~280
        # rows), the rule __add_xp_suffix_cols uses to leave them out of xp_attempt
        own_row = t.is_in(_TWO_POINT_TRY_TYPES) | (
            t.is_in(["Extra Point Good", "Extra Point Missed"])
            & text.str.contains(r"(?i)(?:pass|rush) attempt")
            & (pl.col("td_play") == False).fill_null(True)
        )
        own_try = _distinct_two_point_try(own_row, text, play_df.columns)
        # the try has its own row right after, in the same period: an overtime touchdown's try is not the
        # shootout attempt that opens the next period (401524025), and the last row has no next row
        try_row_next = (
            _next(own_row, stop) & (_next(pl.col("period.number"), stop) == pl.col("period.number"))
        ).fill_null(False)
        folded = (
            (pl.col("td_play") == True)
            & ~t.is_in(_TRY_TYPES)
            & (try_words.is_not_null() | paa.str.contains("(?i)two point") | result.is_not_null())
            & (try_row_next == False)
        ).fill_null(False)
        play_df = play_df.with_columns(folded.alias("_two_folded"))
        returned = (
            (t == "Defensive 2pt Conversion")
            # "pass attempt failed (intercepted)"; 2008-09 "Two-point conversion attempt, Ricky Dobbs pass FAILED."
            & text.str.contains(r"(?i)(?:pass|rush) attempt|two-point conversion attempt")
            & (pl.when(stop).then(None).otherwise(pl.col("_two_folded")).forward_fill().shift(1) == False)
        ).fill_null(False)
        attempt = own_try | (pl.col("_two_folded") == True) | returned
        said = pl.when(own_try | returned).then(words).otherwise(try_words)
        kind = (
            pl.when((t == "Two Point Pass") | (paa == "Two Point Pass"))
            .then(pl.lit("pass"))
            .when((t == "Two Point Rush") | (paa == "Two Point Rush"))
            .then(pl.lit("rush"))
            .when(said.str.contains(r"\bpass|\bintercepted\b"))
            .then(pl.lit("pass"))
            .when(said.str.contains(r"\b(?:rush|run|ran|scramble|sneak|keeper)"))
            .then(pl.lit("rush"))
        )
        return play_df.with_columns(
            attempt.alias("two_point_attempt"),
            (attempt & (kind == "pass")).fill_null(False).alias("two_point_pass"),
            (attempt & (kind == "rush")).fill_null(False).alias("two_point_rush"),
        ).drop("_two_folded")

    def __refine_play_types_post_attribution(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Correct two play-type labels that need the post-attribution turnover signal."""
        # read again here: ``statYardage`` has its final value only now (252530142159 was 0, then 16)
        on_downs = _ball_lost_on_downs()
        whole = set(on_downs.meta.root_names()) <= set(play_df.columns)
        return _refine_play_types_post_attribution(
            play_df,
            normalplay=normalplay,
            end_change_vec=end_change_vec,
            lost_on_downs=on_downs if whole else None,
        )

    def __add_series_data(self, play_df: pl.DataFrame, series_start: str | None = None) -> pl.DataFrame:
        """cfbfastR's series / first-down decomposition (shared football series module)."""
        # like the fourth-down rule above, read only on a whole play frame, not a caller's slice of its columns
        awards = _foul_gave_a_first_down()
        whole = set(awards.meta.root_names()) <= set(play_df.columns)
        return _add_series_data(
            play_df,
            penalty=penalty,
            normalplay=normalplay,
            series_start=series_start,
            wiped_can_convert=False,
            penalty_awards=awards if whole else None,
        )

    def __after_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        return _play_metrics.after_columns(play_df)

    def __add_spread_time(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            play_df.with_columns(
                pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("homeTeamSpread"))
                .otherwise(-1 * pl.col("homeTeamSpread"))
                .alias("start.pos_team_spread"),
                ((3600 - pl.col("start.adj_TimeSecsRem")) / 3600).clip(0, 3600).alias("start.elapsed_share"),
            )
            .with_columns(
                (pl.col("start.pos_team_spread") * np.exp(-4 * pl.col("start.elapsed_share"))).alias(
                    "start.spread_time",
                ),
                pl.when(pl.col("end.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("homeTeamSpread"))
                .otherwise(-1 * pl.col("homeTeamSpread"))
                .alias("end.pos_team_spread"),
                ((3600 - pl.col("end.adj_TimeSecsRem")) / 3600).clip(0, 3600).alias("end.elapsed_share"),
            )
            .with_columns(
                (pl.col("end.pos_team_spread") * np.exp(-4 * pl.col("end.elapsed_share"))).alias("end.spread_time"),
            )
        )
        return play_df

    def __calculate_ep_exp_val(self, matrix: np.ndarray) -> np.ndarray:
        return _play_array(
            (
                matrix[:, 0] * ep_class_to_score_mapping[0]
                + matrix[:, 1] * ep_class_to_score_mapping[1]
                + matrix[:, 2] * ep_class_to_score_mapping[2]
                + matrix[:, 3] * ep_class_to_score_mapping[3]
                + matrix[:, 4] * ep_class_to_score_mapping[4]
                + matrix[:, 5] * ep_class_to_score_mapping[5]
                + matrix[:, 6] * ep_class_to_score_mapping[6]
            )
        )

    def __score_ep(self, features: pl.DataFrame) -> np.ndarray:
        """Score a fresh projection in trained feature order without changing the play frame."""
        features.columns = ep_final_names
        probabilities = ep_model.predict(DMatrix(features))
        return self.__calculate_ep_exp_val(probabilities)

    def __process_epa(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Score one ordered game, preserving the exact input rows through all four EP states."""
        play_df = _epa.prepare_start(play_df)
        touchback = self.__score_ep(play_df[ep_start_touchback_columns])
        start = self.__score_ep(play_df[ep_start_columns])

        play_df = _normalize_ep_end(_repair_ep_end(_epa.turn_lost_fumble_margin(play_df)))
        end = self.__score_ep(play_df[ep_end_columns])

        play_df = _epa.prepare_penalty(play_df)
        penalty = self.__score_ep(_epa.penalty_features(play_df))

        scored = _attach_ep(play_df, touchback=touchback, start=start, end=end, penalty=penalty)
        return _epa.adjust_epa(scored, _ot_drive_rows(pl.col("period"), pl.col("season")))

    @staticmethod
    def __cp_air_features(play_df: pl.DataFrame, base: pd.DataFrame) -> pd.DataFrame:
        """Extend the game-state matrix with throw distance, direction and pressure."""
        air_feat = base.copy()
        extra = play_df.select(
            pl.col("air_yards").cast(pl.Float64),
            # null direction stays null: "not middle" is a different
            # claim from "we don't know", and xgboost reads NaN as
            # missing rather than as a zero.
            pl.when(pl.col("pass_direction").is_null())
            .then(None)
            .otherwise(pl.col("pass_direction") == "middle")
            .cast(pl.Float64)
            .alias("pass_is_middle"),
            pl.col("qb_hurry").cast(pl.Float64),
        ).to_pandas()
        for c in ("air_yards", "pass_is_middle", "qb_hurry"):
            air_feat[c] = extra[c]
        return air_feat[CP_AIR_YARDS_FEATURES]

    @staticmethod
    def __null_completion_probabilities(play_df: pl.DataFrame) -> pl.DataFrame:
        return play_df.with_columns(
            pl.lit(None, dtype=pl.Float64).alias("cp"),
            pl.lit(None, dtype=pl.Float64).alias("cpoe"),
            pl.lit(None, dtype=pl.Float64).alias("cp_game_state"),
            pl.lit(None, dtype=pl.Utf8).alias("cp_model"),
        )

    def __process_cpoe(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Completion probability + CPOE (nflfastR ``cp`` / ``cpoe`` analogue).

        Scores ``cp`` = P(complete pass) on pass plays, then
        ``cpoe = 100 * (completion - cp)`` (percentage-point scale). ``cp`` /
        ``cpoe`` are null on non-pass plays. Degrades to null columns if any
        source column is missing.

        Two boosters back this, and which one scored a play is recorded in
        ``cp_model``:

        * ``air_yards`` -- the 11-feature booster, used where ESPN's play text
          gave up a catch/target spot. Far stronger: on those rows the
          game-state model is close to a coin flip (AUC 0.567) while this one
          reaches 0.764.
        * ``game_state`` -- the original 8-feature booster, used everywhere
          else. ESPN only emits those spots from 2025 (38.9% of 2025, 90.2% of
          2026 to date, ~none before), so this remains the only thing that can
          score the overwhelming majority of the historical corpus.

        ``cp`` from the two is NOT on a comparable scale, so anything
        aggregating ``cpoe`` across plays must group by ``cp_model`` or
        restrict to one of them -- coverage rises steeply season over season,
        so a blended average would read that composition change as a trend.

        For exactly that reason a third column, ``cp_game_state``, carries the
        game-state prediction on every pass play regardless of which model won.
        It is the series to aggregate: the box score's ``xComp`` / ``CPOE`` sum
        it rather than ``cp``, so a passer whose plays are partly air-yards
        scored is not compared against one whose plays are not. Use ``cp`` for a
        single play, ``cp_game_state`` for anything summed or averaged.
        """
        cp_sources = {
            "down": "start.down",
            "distance": "start.distance",
            "yards_to_goal": "start.yardsToEndzone",
            "score_diff": "pos_score_diff_start",
            "seconds_remaining": "start.TimeSecsRem",
            "is_home": "start.is_home",
            "period": "period",
            "passing_down": "passing_down",
        }
        required = list(cp_sources.values()) + ["pass", "completion"]
        if any(c not in play_df.columns for c in required):
            return self.__null_completion_probabilities(play_df)
        try:
            feat = play_df.select(
                [pl.col(src).cast(pl.Float64).alias(name) for name, src in cp_sources.items()],
            ).to_pandas()[CP_FEATURES]
            cp_raw = cp_model.predict(DMatrix(feat, feature_names=CP_FEATURES))

            # Air-yards arm. Only rows carrying air_yards can use it, so the
            # booster is scored over the whole frame (cheap) and selected per
            # row below -- it is never extrapolated onto plays whose throw
            # distance is unknown.
            air_ok = all(c in play_df.columns for c in ("air_yards", "pass_direction", "qb_hurry"))
            if air_ok:
                air_feat = self.__cp_air_features(play_df, feat)
                air_raw = cp_air_yards_model.predict(
                    DMatrix(air_feat, feature_names=CP_AIR_YARDS_FEATURES),
                )
                has_air = pl.col("air_yards").is_not_null()
                cp_expr = (
                    pl.when(has_air)
                    .then(pl.Series("_cp_air", air_raw, dtype=pl.Float64))
                    .otherwise(pl.Series("_cp_base", cp_raw, dtype=pl.Float64))
                )
                model_expr = pl.when(has_air).then(pl.lit("air_yards")).otherwise(pl.lit("game_state"))
            else:
                cp_expr = pl.Series("_cp_base", cp_raw, dtype=pl.Float64)
                model_expr = pl.lit("game_state")

            play_df = play_df.with_columns(
                pl.when(pl.col("pass") == True).then(cp_expr).otherwise(None).alias("cp"),
                # The game-state prediction on EVERY pass play, kept alongside the
                # hybrid `cp`. Aggregates need one consistent scale: summing the
                # hybrid across a passer whose plays are partly air-yards-scored
                # and partly not adds two different quantities, and because
                # coverage varies by game it would also make passers
                # non-comparable to each other. `cp` is the better per-play
                # number; `cp_game_state` is the one that can be averaged.
                pl.when(pl.col("pass") == True)
                .then(pl.Series("_cp_gs", cp_raw, dtype=pl.Float64))
                .otherwise(None)
                .alias("cp_game_state"),
                pl.when(pl.col("pass") == True).then(model_expr).otherwise(None).cast(pl.Utf8).alias("cp_model"),
            ).with_columns(
                pl.when(pl.col("cp").is_not_null())
                .then(100.0 * (pl.col("completion").cast(pl.Float64) - pl.col("cp")))
                .otherwise(None)
                .alias("cpoe"),
            )
        except Exception as err:  # noqa: BLE001 — degrade to null columns, never raise
            logger.warning("%s: __process_cpoe failed (%s); emitting null cp/cpoe", self.gameId, err)
            return self.__null_completion_probabilities(play_df)
        return play_df

    def __process_xpass(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Expected pass + pass-over-expected (nflfastR ``xpass`` / ``pass_oe``).

        Scores ``xpass`` = P(pass) on scrimmage rush-or-pass plays via the bundled
        7-feature expected-pass booster, then ``pass_oe = 100 * (pass - xpass)``
        (percentage-point scale). ``xpass`` / ``pass_oe`` are null elsewhere.
        Degrades to null columns if any source column is missing.
        """
        xpass_sources = {
            "down": "start.down",
            "distance": "start.distance",
            "yards_to_goal": "start.yardsToEndzone",
            "pos_score_diff": "pos_score_diff_start",
            "TimeSecsRem": "start.TimeSecsRem",
            "period": "period",
        }
        required = list(xpass_sources.values()) + ["pass", "rush", "season"]
        if any(c not in play_df.columns for c in required):
            return play_df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("xpass"),
                pl.lit(None, dtype=pl.Float64).alias("pass_oe"),
            )
        try:
            # Ordinal era from season, cuts FD_ERA_BOUNDS (<=2006->0, <=2013->1,
            # <=2020->2, else 3). These MUST match the training construction in
            # cfbfastR-cfb-data (`model_training/features.py::_era`, which reads
            # the same `ERA_BOUNDS = (2006, 2013, 2020)` the one-hot dummies use).
            # This was hard-coded to <=2017, so 2018-2020 scored as era 3 against
            # a model that trained them as era 2 -- see cfbfastR-cfb-data#70.
            # function-local: cfb_fourth_down imports the EP/WP boosters from
            # this module, so a top-level import here would be circular
            from sportsdataverse.cfb.cfb_fourth_down import FD_ERA_BOUNDS

            _lo, _mid, _hi = FD_ERA_BOUNDS
            play_df = play_df.with_columns(
                pl.when(pl.col("season") <= _lo)
                .then(0)
                .when(pl.col("season") <= _mid)
                .then(1)
                .when(pl.col("season") <= _hi)
                .then(2)
                .otherwise(3)
                .alias("era"),
            )
            feat = play_df.select(
                [pl.col(src).cast(pl.Float64).alias(name) for name, src in xpass_sources.items()]
                + [pl.col("era").cast(pl.Float64).alias("era")],
            ).to_pandas()[XPASS_FEATURES]
            xpass_raw = xpass_model.predict(DMatrix(feat, feature_names=XPASS_FEATURES))
            scrimmage = (pl.col("pass") == True).or_(pl.col("rush") == True)
            play_df = play_df.with_columns(
                pl.when(scrimmage).then(pl.Series("xpass", xpass_raw, dtype=pl.Float64)).otherwise(None).alias("xpass"),
            ).with_columns(
                pl.when(pl.col("xpass").is_not_null())
                .then(100.0 * (pl.col("pass").cast(pl.Float64) - pl.col("xpass")))
                .otherwise(None)
                .alias("pass_oe"),
            )
        except Exception as err:  # noqa: BLE001 — degrade to null columns, never raise
            logger.warning("%s: __process_xpass failed (%s); emitting null xpass/pass_oe", self.gameId, err)
            play_df = play_df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("xpass"),
                pl.lit(None, dtype=pl.Float64).alias("pass_oe"),
            )
        return play_df

    def __process_qb_epa(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """nflfastR's ``qb_epa`` (``add_qb_epa``): EPA without the receiver's lost fumble after a catch.

        Equal to ``EPA`` except on a completion the receiver then fumbled away (``fumble_lost``): that play is
        re-spotted as if he had been tackled at the fumble spot, the ball kept, and ``qb_epa`` is the bundled EP
        model's value of that state minus ``EP_start`` (negated when the re-spot is a turnover on downs), as
        the NFL processor does. The spot is the catch's gain (``yds_receiving``, "for 16 yards to the AUB43
        fumbled ...", where ESPN's ``statYardage`` is 23 in 401752746); ``statYardage``, which can carry the
        return, only where the text names no gain. The clock is run 6 seconds, as nflfastR does. Float64, null
        wherever ``EPA`` is.
        """
        required = (
            "completion",
            "fumble_lost",
            "EPA",
            "EP_start",
            "start.down",
            "start.distance",
            "start.yardsToEndzone",
            "start.TimeSecsRem",
            "pos_score_diff_start",
            "penalty_no_play",
        )
        if any(c not in play_df.columns for c in required):
            return play_df.with_columns(pl.col("EPA").cast(pl.Float64).alias("qb_epa"))
        gain = pl.coalesce(
            pl.col("yds_receiving") if "yds_receiving" in play_df.columns else pl.lit(None), pl.col("statYardage")
        ).cast(pl.Float64)
        lost_catch = (
            (pl.col("completion") == True)
            # completion can be set on a fumble-recovery row whose pass was intercepted or incomplete
            & pl.col("text").str.contains("(?i)pass complete").fill_null(False)
            & (pl.col("fumble_lost") == True)
            # a catch a penalty wiped out (NO PLAY) did not happen: qb_epa stays EPA
            & (pl.col("penalty_no_play") == False)
            & pl.col("EPA").is_not_null()
            & pl.col("start.down").is_between(1, 4)
            & gain.is_not_null()
        ).fill_null(False)
        play_df = play_df.with_row_index("_qb_row")
        spot = play_df.filter(lost_catch).with_columns(gain.alias("_gain"))
        if spot.is_empty():
            return play_df.drop("_qb_row").with_columns(pl.col("EPA").cast(pl.Float64).alias("qb_epa"))
        made = pl.col("_gain") >= pl.col("start.distance")
        on_downs = (made == False) & (pl.col("start.down") == 4)
        # ponytail: a re-spot is held inside the field (1-99); nflfastR does not special-case a gain to the goal
        ytg = (pl.col("start.yardsToEndzone") - pl.col("_gain")).clip(1, 99)
        spot = spot.with_columns(
            on_downs.alias("_on_downs"),
            (pl.col("start.TimeSecsRem").cast(pl.Float64) - 6).clip(lower_bound=0).alias("_secs"),
            pl.when(on_downs).then(100 - ytg).otherwise(ytg).alias("_ytg"),
            pl.when(made | on_downs).then(1).otherwise(pl.col("start.down") + 1).alias("_down"),
            pl.when(on_downs)
            .then(-pl.col("pos_score_diff_start"))
            .otherwise(pl.col("pos_score_diff_start"))
            .alias("_diff"),
        ).with_columns(
            pl.when(made | on_downs)
            .then(pl.min_horizontal(pl.lit(10.0), pl.col("_ytg")))
            .otherwise(pl.min_horizontal(pl.col("start.distance") - pl.col("_gain"), pl.col("_ytg")))
            .alias("_dist"),
        )
        features = spot.select(
            "_secs",
            "_ytg",
            "_dist",
            *[(pl.col("_down") == d).alias(f"_d{d}") for d in (1, 2, 3, 4)],
            "_diff",
        )
        ep = pl.Series("_ep", self.__score_ep(features), dtype=pl.Float64)
        fixed = spot.with_columns(ep).select(
            "_qb_row",
            (pl.when(pl.col("_on_downs")).then(-pl.col("_ep")).otherwise(pl.col("_ep")) - pl.col("EP_start")).alias(
                "_qb_epa"
            ),
        )
        return (
            play_df.join(fixed, on="_qb_row", how="left", maintain_order="left")
            .with_columns(pl.coalesce("_qb_epa", pl.col("EPA")).cast(pl.Float64).alias("qb_epa"))
            .drop("_qb_row", "_qb_epa")
        )

    @staticmethod
    def _wp_before_state(play_df: pl.DataFrame) -> pl.DataFrame:
        # ---- prepare variables for wp_before calculations ----
        return play_df.with_columns(
            # B5: the penalty-assessed-on-kickoff play takes the touchback wp_before
            # (see _apply_wp_derivation); its touchback ExpScoreDiff must reflect the
            # real score state (like a kickoff), not the neutral 0.0 default, or the
            # substituted wp_before would imply an even game on a non-even one.
            pl.when((pl.col("type.text").is_in(kickoff_vec)).or_(pl.col("penalty_assessed_on_kickoff") == True))
            .then(pl.col("pos_score_diff_start") + pl.col("EP_start_touchback"))
            .otherwise(0.000)
            .alias("start.ExpScoreDiff_touchback"),
            pl.when((pl.col("penalty_in_text") == True).and_(pl.col("type.text").is_in(["Penalty"]) == False))
            .then(pl.col("pos_score_diff_start") + pl.col("EP_start") - pl.col("EP_between"))
            .when((pl.col("type.text") == "Timeout").and_(pl.col("lag_scoringPlay") == True))
            .then(pl.col("pos_score_diff_start") + 0.92)
            .otherwise(pl.col("pos_score_diff_start") + pl.col("EP_start"))
            .alias("start.ExpScoreDiff"),
        )

    @staticmethod
    def _wp_after_state(play_df: pl.DataFrame) -> pl.DataFrame:
        """Project the after-state margin and normalize both margins by remaining time."""
        return play_df.with_columns(
            (pl.col("start.ExpScoreDiff_touchback") / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                "start.ExpScoreDiff_Time_Ratio_touchback",
            ),
            (pl.col("start.ExpScoreDiff") / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                "start.ExpScoreDiff_Time_Ratio",
            ),
            # ---- prepare variables for wp_after calculations ----
            pl.when(
                ((pl.col("type.text").is_in(end_change_vec)).or_(pl.col("downs_turnover") == True))
                .or_(_epa.lost_scrimmage_fumble())
                .and_(pl.col("kickoff_play") == False)
                .and_(pl.col("scoringPlay") == False),
            )
            .then(pl.col("pos_score_diff_end") - pl.col("EP_end"))
            .when(pl.col("type.text").is_in(kickoff_turnovers).and_(pl.col("scoringPlay") == False))
            .then(pl.col("pos_score_diff_end") + pl.col("EP_end"))
            .when((pl.col("scoringPlay") == False).and_(pl.col("type.text") != "Timeout"))
            .then(pl.col("pos_score_diff_end") + pl.col("EP_end"))
            .when((pl.col("scoringPlay") == False).and_(pl.col("type.text") == "Timeout"))
            .then(pl.col("pos_score_diff_end") + pl.col("EP_end"))
            .when(
                (pl.col("scoringPlay") == True)
                .and_(pl.col("td_play") == True)
                .and_(pl.col("type.text").is_in(defense_score_vec))
                .and_(pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM),
            )
            .then(pl.col("pos_score_diff_end") - 0.92)
            .when(
                (pl.col("scoringPlay") == True)
                .and_(pl.col("td_play") == True)
                .and_(pl.col("type.text").is_in(offense_score_vec))
                .and_(pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM),
            )
            .then(pl.col("pos_score_diff_end") + 0.92)
            .when(
                (pl.col("type.text") == "Timeout")
                .and_(pl.col("lag_scoringPlay") == True)
                .and_(pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM),
            )
            .then(pl.col("pos_score_diff_end") + 0.92)
            .otherwise(pl.col("pos_score_diff_end"))
            .alias("end.ExpScoreDiff"),
        ).with_columns(
            (pl.col("end.ExpScoreDiff") / (pl.col("end.adj_TimeSecsRem") + 1)).alias("end.ExpScoreDiff_Time_Ratio"),
        )

    def __process_wpa(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = self._wp_after_state(self._wp_before_state(play_df))
        # ---- raw model predictions: spread (13-feat) + naive / spread-free (12-feat) ----
        WP_start_touchback, WP_start, WP_end = _wp_predict(
            play_df,
            wp_model,
            wp_final_names,
            wp_start_touchback_columns,
            wp_start_columns,
            wp_end_columns,
        )
        WP_tb_naive, WP_start_naive, WP_end_naive = _wp_predict(
            play_df,
            wp_naive_model,
            wp_naive_final_names,
            wp_naive_start_touchback_columns,
            wp_naive_start_columns,
            wp_naive_end_columns,
        )

        # Overtime end states that are not a live snap (a touchdown, a made kick, a try):
        # the booster scored them as a regulation snap with no clock left.
        # Two-point shootout attempts are valued by the shootout rule, start and end.
        for naive, start, end in ((False, WP_start, WP_end), (True, WP_start_naive, WP_end_naive)):
            ot_mask, ot_wp = _ot_end_state_wp(play_df, naive=naive)
            end[ot_mask] = ot_wp[ot_mask]
            shootout = _ot_shootout_state_wp(play_df, naive=naive)
            if shootout is not None:
                so_mask, so_before, so_after = shootout
                start[so_mask] = so_before[so_mask]
                end[so_mask] = so_after[so_mask]

        WP_end_flip, WP_end_flip_naive = _flipped_wp(play_df)
        _apply_try_boards(_before_try_kickoff(play_df), WP_end, WP_end_flip, WP_end_naive, WP_end_flip_naive)

        # ---- derive wp_before / wp_after / wpa (+ home/away/def) for each model ----
        # The spread surface keeps the canonical un-suffixed column names; the
        # spread-free surface mirrors it under the ``_naive`` suffix.
        play_df = _apply_wp_derivation(
            play_df, WP_start, WP_start_touchback, WP_end, suffix="", wp_after_flip_raw=WP_end_flip
        )
        play_df = _apply_wp_derivation(
            play_df,
            WP_start_naive,
            WP_tb_naive,
            WP_end_naive,
            suffix="_naive",
            wp_after_flip_raw=WP_end_flip_naive,
        )
        return play_df

    def __add_drive_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            play_df.with_columns(
                (
                    pl.when(pl.col("drive.result").is_null())
                    .then(pl.lit("Not provided"))
                    .otherwise(pl.col("drive.result"))
                )
                .cast(pl.Utf8)
                .alias("drive.result"),
            )
            .with_columns(
                drive_start=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(100 - pl.col("drive.start.yardLine"))
                .otherwise(pl.col("drive.start.yardLine")),
                drive_stopped=pl.when(pl.col("drive.result").is_null())
                .then(False)
                .otherwise(
                    # ESPN writes an interception drive as "INT" / "INT TD", never "interception"
                    pl.col("drive.result")
                    .str.to_lowercase()
                    .str.contains(r"(?i)punt|fumble|\bint\b|interception|downs"),
                ),
            )
            .with_columns(
                drive_start=pl.col("drive_start").cast(pl.Float32),
            )
            .with_columns(
                drive_play_index=pl.col("scrimmage_play").cum_sum().over("drive.id"),
            )
            .with_columns(
                drive_offense_plays=pl.when((pl.col("sp") == False).and_(pl.col("scrimmage_play") == True))
                .then(pl.col("play").cast(pl.Int32))
                .otherwise(0),
                prog_drive_EPA=pl.col("EPA_scrimmage").cum_sum().over("drive.id"),
                prog_drive_WPA=pl.col("wpa").cum_sum().over("drive.id"),
                # A3 (0.36-live): exclude interception plays -- a pick-six's RETURN
                # yardage rides in statYardage on the offensive INT play, so without
                # this it inflates the drive's offensive total.
                drive_offense_yards=pl.when(
                    (pl.col("sp") == False).and_(pl.col("scrimmage_play") == True).and_(pl.col("int") == False),
                )
                .then(pl.col("statYardage"))
                .otherwise(0),
            )
            .with_columns(
                drive_total_yards=pl.col("drive_offense_yards").cum_sum().over("drive.id"),
            )
        )
        return play_df

    def __documented_dtypes(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Widen the Float32 columns the XGBoost scorers leave (the WP family, ``first_down_prob``,
        ``prob_2pt``, ``drive_start``) to their documented Float64, after every consumer has run.

        Twin of ``NFLPlayProcess.__documented_dtypes`` (the CFB-vs-NFL shared-column dtype test binds
        the two processors). float32 -> float64 is exact, so no value changes. The widened names are
        kept so :meth:`create_box_score` narrows them back when re-run on ``plays_frame``.
        """
        widened = [c for c, dtype in play_df.schema.items() if dtype == pl.Float32]
        self._widened_float32 = tuple(dict.fromkeys((*getattr(self, "_widened_float32", ()), *widened)))
        return _stable_play_metadata(play_df).with_columns(pl.col(pl.Float32).cast(pl.Float64))

    def _box_score_sections(self, play_df: pl.DataFrame) -> tuple[dict, pl.DataFrame]:
        """Build the core box and retain its normalized play columns for the usage splits."""
        pass_box = play_df.filter((pl.col("pass") == True) & (pl.col("scrimmage_play") == True))
        # a rush on a scrimmage play, one ESPN typed "Penalty" for the foul after it included (its yardage is the
        # credited yds_rushed): the rushers' lines and the team's rushes, as in ESPN's box
        _ran = (pl.col("rush") == True) & (pl.col("scrimmage_play") == True)
        # QBR setup predates the participant join. Refresh the name so _passing_table
        # matches cleaned passers (e.g. Eddie Buehler) instead of raw play text.
        # See tests/cfb/test_create_box_score.py.
        play_df = play_df.with_columns(
            athlete_name=pl.coalesce([pl.col("passer_player_name"), pl.col("rusher_player_name")])
        )
        passer_box = _passing_table(play_df, pass_box)
        rusher_box, rush_count_box = _cfb_box.rushing_tables(play_df, _ran)
        receiver_box = _receiver_box(pass_box, yards=pl.col("yds_receiving"), fill=_fill_missing).sort(
            "Tar", descending=True
        )

        team_box = _cfb_box.team_table(play_df, rush_count_box, _ran, _penalty_accepted())
        # CFB averages the success flag only over eligible late-down plays.
        situation_box = _build_situation_box(
            play_df,
            late_pass_rate=pl.col("EPA_success_late_down_pass").filter(pl.col("late_down_pass") == True).mean(),
            late_rush_rate=pl.col("EPA_success_late_down_rush").filter(pl.col("late_down_rush") == True).mean(),
        )

        play_df = play_df.with_columns(
            drive_stopped=pl.col("drive_stopped").cast(pl.Float32),
            drive_start=pl.col("drive_start").cast(pl.Float32),
        )

        per_drive = _cfb_box.drive_rows(play_df)
        def_box = _cfb_box.defensive_table(play_df, per_drive)
        def_box_json = json.loads(_home_first(def_box, "def_pos_team", int(self.homeTeamId)).write_json())

        team_ids = [int(self.homeTeamId), int(self.awayTeamId)]
        espn_box = self.json.get("boxscore", {}) if isinstance(self.json, dict) else {}
        espn_team_box = _parse_espn_team_box(espn_box)
        turnover_box_json = _cfb_box.turnover_rows(play_df, team_ids, espn_box, espn_team_box)
        drives_data = _cfb_box.drives_table(play_df, per_drive, getattr(self, "plays_frame", None))

        # --- defensive players (0.0.53): per-defender havoc events, attributed by player ---
        defensive_players_json = _build_defensive_players_box(play_df)
        specialists_json = _build_specialists_box(play_df)

        espn_players = _parse_espn_player_box(espn_box)

        box = {
            "pass": json.loads(_ordered_rows(passer_box, "pos_team", "passer_player_name", "Att").write_json()),
            "rush": json.loads(_ordered_rows(rusher_box, "pos_team", "rusher_player_name", "Car").write_json()),
            "receiver": json.loads(_ordered_rows(receiver_box, "pos_team", "receiver_player_name", "Tar").write_json()),
            "team": json.loads(_home_first(team_box, "pos_team", team_ids[0]).write_json()),
            "situational": json.loads(_home_first(situation_box, "pos_team", team_ids[0]).write_json()),
            "defensive": def_box_json,
            "defensive_players": defensive_players_json,
            "specialists": specialists_json,
            "turnover": turnover_box_json,
            "drives": json.loads(_home_first(drives_data, "pos_team", team_ids[0]).write_json()),
            "espn_team": list(espn_team_box.values()),
            "espn_players": espn_players,
        }
        return box, play_df

    def create_box_score(self, play_df: pl.DataFrame) -> dict:
        """Build a per-team and per-player advanced box score from a processed
        plays frame.

        Triggers :meth:`run_processing_pipeline` first if it hasn't already run,
        so the input ``play_df`` is expected to be the post-pipeline plays frame.

        Args:
            play_df (pl.DataFrame): The plays frame produced by
                :meth:`run_processing_pipeline` (with EPA, WPA and play-type
                flags already populated).
                A row subset is supported. Keep the columns used by the
                aggregates and their original types. Missing required inputs
                raise a Polars column error. Unused columns may be omitted.

        Returns:
            dict: Box-score sections, each a list of records — ``"pass"`` /
            ``"rush"`` / ``"receiver"`` (per-player advanced + EPA lines; the
            pass and receiver lines carry ``AirYds`` / ``aDOT`` / ``CompAirYds``
            / ``YAC`` / ``AirYdsPct``, null when ESPN's text has no catch spot),
            ``"team"`` (per-team; ``first_downs`` and its ``passing_`` / ``rushing_`` / ``penalty_`` parts count
            touchdowns unless goal-to-go, over every play; ``first_downs_created`` and the usage sections'
            ``first_downs`` count the same plays on scrimmage plays only), ``"situational"`` (per-team), ``"defensive"`` and
            ``"defensive_players"`` (team- and player-level havoc),
            ``"specialists"`` (kicking / punting / return players),
            ``"turnover"``, ``"drives"``, and the ESPN-sourced ``"espn_team"`` /
            ``"espn_players"`` totals.

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                processed = game.run_processing_pipeline()
                box = game.create_box_score(game.plays_json)
                print(list(box.keys()))

            See Also:
                * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package
        """
        # have to run the pipeline before pulling this in
        if self.ran_pipeline == False:
            self.run_processing_pipeline()
        # The box aggregates and rounds (``pl.col(pl.Float32).round(2)``) at the precision the
        # scorers emit, but plays_frame publishes those columns Float64 (__documented_dtypes).
        # Narrowing them back here lets a caller re-run the box on plays_frame (Game on Paper's
        # ?span= boxes) and get advBoxScore's values; they are widened float32, so this is exact.
        play_df = play_df.with_columns(
            pl.col(c).cast(pl.Float32) for c in getattr(self, "_widened_float32", ()) if c in play_df.columns
        )
        # one spelling per player id, or "Noah Kim" and "N. Kim" are two passers with two xQBRs (#623)
        play_df = _one_name_per_player(play_df)

        box, play_df = self._box_score_sections(play_df)
        # usage / situational splits (player, position group, tackles, team,
        # drive scripting) -- shared across the football processors; the box
        # must never cost the game, so a failure leaves the six sections empty
        try:
            box.update(
                _create_usage_box(
                    # the scripts' yards are the ball's, as the team totals' are, not net of a foul after the play
                    play_df.with_columns(statYardage=_yardage.ball_yards()),
                    getattr(self, "participants", None),
                    league="cfb",
                    rosters=getattr(self, "game_roster", None),
                )
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"{self.gameId}: usage box failed, its sections are empty -- {exc}")
            box.update({k: [] for k in _USAGE_SECTIONS})
        return box

    def create_drive_summary(
        self, play_df: pl.DataFrame, drives: dict, periods: set[int] | str | None = None
    ) -> dict | None:
        """Build the StatBroadcast-style drive summary for this game.

        Thin delegate to
        :func:`sportsdataverse.cfb.cfb_drive_summary.create_drive_summary`,
        with the team ids read from the plays frame -- the drive-level
        sibling of :meth:`create_box_score`.

        Args:
            play_df (pl.DataFrame): the post-pipeline plays frame
                (``plays_frame``).
            drives (list[dict]): the ESPN drives grouping in game order.
            periods: optional window (a set of quarter numbers, or ``"ot"``).

        Returns:
            dict: the drive summary, or ``None`` when inputs are unusable.
        """
        from sportsdataverse.cfb.cfb_drive_summary import create_drive_summary

        if (
            not isinstance(play_df, pl.DataFrame)
            or play_df.height == 0
            or not {"homeTeamId", "awayTeamId"}.issubset(play_df.columns)
        ):
            return None
        return _summary_block(
            create_drive_summary(drives, play_df, play_df["homeTeamId"][0], play_df["awayTeamId"][0], periods=periods)
        )

    def create_situational_stats(self, play_df: pl.DataFrame, window_expr: pl.Expr | None = None) -> dict | None:
        """Build the situational team-stats block for this game.

        Thin delegate to
        :func:`sportsdataverse.cfb.cfb_situational_stats.create_situational_stats`,
        with the team ids read from the plays frame.

        Args:
            play_df (pl.DataFrame): the post-pipeline plays frame
                (``plays_frame``).
            window_expr: optional polars filter windowing the windowable
                sections (e.g. ``pl.col("period") == 3``).

        Returns:
            dict: the situational stats, or ``None`` when the frame is
            unusable or the window is empty.
        """
        from sportsdataverse.cfb.cfb_situational_stats import create_situational_stats

        if (
            not isinstance(play_df, pl.DataFrame)
            or play_df.height == 0
            or not {"homeTeamId", "awayTeamId"}.issubset(play_df.columns)
        ):
            return None
        return _summary_block(
            create_situational_stats(
                play_df, play_df["homeTeamId"][0], play_df["awayTeamId"][0], window_expr=window_expr
            )
        )

    def __join_participants(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Join ESPN play participants to overwrite regex-extracted player names with clean display names.

        Fetches participant data from :func:`~sportsdataverse.cfb.cfb_play_participants.espn_cfb_play_participants`
        and coalesces the ESPN-provided display names over the regex-extracted names wherever the participant
        name is non-null. Falls back to the original ``play_df`` on any failure (network error, parse error,
        empty result, missing join key) so offline/test paths are unaffected.

        Mapping (pbp_regex_col <- participant_col):
            - ``passer_player_name``           <- ``passer_player_name``
            - ``rusher_player_name``           <- ``rusher_player_name``
            - ``receiver_player_name``         <- ``receiver_player_name``
            - ``punter_player_name``           <- ``punter_player_name``
            - ``fg_kicker_player_name``        <- ``kicker_player_name``
            - ``sack_player_name``             <- ``sacked_by_player_name``
            - ``fumble_forced_player_name``    <- ``forced_by_player_name``
            - ``fumble_recovered_player_name`` <- ``recoverer_player_name`` (skipped if absent; not when it is the
              fumbler, a 2025-26 copy -- ``cfb_player_slots._trusted_fumble_parts``)
            - ``fumble_player_name`` / ``_id`` <- ``fumbler_player_name`` / ``_id`` (2025 on, where the ruling that
              stands has a fumble -- ``cfb_player_slots._add_cfb_fumbler``)
            - ``pass_breakup_player_name``     <- ``pass_defender_player_name`` (non-interception plays only)
            - ``interception_player_name``     <- ``pass_defender_player_name`` (interception plays — ESPN files the interceptor as the pass defender)
            - ``punt_return_player_name``      <- ``returner_player_name``
            - ``kickoff_return_player_name``   <- ``returner_player_name``

        Note: ``recoverer_player_name`` was not present in the verified participant frame for game 401135269;
        the mapping silently skips any participant column not found in the joined frame.

        Set the instance attribute ``join_participants = False`` to skip the (network) fetch
        entirely -- used by offline/disk reprocessing and the offline test suite so neither
        hits ESPN. Defaults to enabled for the normal live path.
        """
        passed = getattr(self, "participants", None)
        if passed is None and not getattr(self, "join_participants", True):
            return play_df
        original_play_df = play_df
        try:
            if passed is not None:
                # Caller-supplied participants (offline reprocess) -- avoids the
                # network fetch AND keeps 2014+ clean names when join_participants
                # is off. Accepts a polars frame, {"data": [...]}, or a row list.
                parts = (
                    passed
                    if hasattr(passed, "height")
                    else pl.from_dicts(
                        passed.get("data") if isinstance(passed, dict) else (passed or []),
                        infer_schema_length=None,
                    )
                )
                self.participants = parts  # the usage box reads it from the instance, as a frame
            else:
                from sportsdataverse.cfb.cfb_play_participants import espn_cfb_play_participants

                parts = espn_cfb_play_participants(self.gameId, resolve_missing=getattr(self, "resolve_missing", True))
                self.participants = parts  # the usage box reads it from the instance
            self._slot_parts = parts  # __add_player_slots reads the frame form

            # Graceful fallback conditions
            if parts is None or parts.height == 0 or "id" not in play_df.columns:
                logger.debug(
                    f"{self.gameId}: __join_participants skipped -- "
                    f"parts={None if parts is None else parts.height} rows, id_in_df={'id' in play_df.columns}",
                )
                return play_df
            # prefer_ids: ESPN's participant athlete ids win, so __attach_player_ids (null-fill only) needs a roster
            # just for the names participants lack, and a roster 404 no longer nulls real ids (audit #27). The
            # coalesce hands ids back as Utf8; the boundary dtype is Int64.
            # the fumble roles ESPN files wrong are dropped first, so the text's recoverer stands (2025-26)
            trusted = _trusted_fumble_parts(parts, play_df)
            joined = _add_cfb_fumbler(_coalesce_participants(play_df, trusted, prefer_ids=True), trusted, parts)
            return joined.with_columns(
                pl.col(c).cast(pl.Int64, strict=False)
                for c in joined.columns
                if c.endswith(("_player_id", "_player_id2")) and joined.schema[c] == pl.Utf8
            )
        except Exception as exc:
            # none published (a 404) is the answer, as for the roster; only a failed fetch or join warns
            log = logger.debug if isinstance(exc, _NoDataError) else logger.warning
            log(f"{self.gameId}: participants unavailable, names fall back to the play text -- {exc}")
            return original_play_df

    def __add_player_slots(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """The nflverse-named tackle, penalty, touchdown, two-point and XP-kicker slots from ESPN participants.

        See :func:`~sportsdataverse.cfb.cfb_player_slots._add_cfb_player_slots`; it reads the participants frame
        ``__join_participants`` resolved, so a game without one gets null slots (and the text's penalized name).
        """
        parts = getattr(self, "_slot_parts", None)
        try:
            return _add_cfb_player_slots(play_df, parts)
        except Exception as exc:  # a caller's participants frame in a shape we can't read: keep the columns
            logger.warning(f"{self.gameId}: player slots left null -- {exc!r}")
            return _add_cfb_player_slots(play_df, None)

    #: (name_col, id_col, team_col) for every extractable player type. ``team_col``
    #: is the play column holding that player's team id, used for team-aware roster
    #: matching (offense pos_team / defense def_pos_team / special-teams kicking,
    #: return, recovery columns from __add_attribution_cols).
    _PLAYER_ID_TEAM_MAP = [
        ("rusher_player_name", "rusher_player_id", "pos_team"),
        ("passer_player_name", "passer_player_id", "pos_team"),
        ("receiver_player_name", "receiver_player_id", "pos_team"),
        # the returner's side on a kick or interception return, else the offense (__attach_player_ids)
        ("fumble_player_name", "fumble_player_id", "__fumbler_team"),
        ("sack_player_name", "sack_player_id", "def_pos_team"),
        ("sack_player_name2", "sack_player_id2", "def_pos_team"),
        ("interception_player_name", "interception_player_id", "def_pos_team"),
        ("pass_breakup_player_name", "pass_breakup_player_id", "def_pos_team"),
        ("fumble_forced_player_name", "fumble_forced_player_id", "def_pos_team"),
        ("fumble_recovered_player_name", "fumble_recovered_player_id", "fumble_recovery_team"),
        ("fg_kicker_player_name", "fg_kicker_player_id", "kicking_team"),
        ("punter_player_name", "punter_player_id", "kicking_team"),
        ("kickoff_player_name", "kickoff_player_id", "kicking_team"),
        ("kickoff_return_player_name", "kickoff_return_player_id", "return_team"),
        ("punt_return_player_name", "punt_return_player_id", "punt_return_team"),
        ("fg_block_player_name", "fg_block_player_id", "return_team"),
        ("punt_block_player_name", "punt_block_player_id", "return_team"),
        ("fg_return_player_name", "fg_return_player_id", "return_team"),
        ("punt_block_return_player_name", "punt_block_return_player_id", "return_team"),
        # ponytail: the offense's roster, so a lateral on an interception or fumble return falls back
        # to the globally unique name. A lateral_team column if those need their side.
        ("lateral_player_name", "lateral_player_id", "pos_team"),
        # the name tiers are the hurrier's fallback: __attach_player_ids tries jersey + surname first
        ("qb_hurry_player_name", "qb_hurry_player_id", "def_pos_team"),
        ("qb_hurry_player_name2", "qb_hurry_player_id2", "def_pos_team"),
    ]

    #: (name_col, jersey_col, id_col) of the players the text names by jersey ("#94 B.Mohr"), matched to
    #: the defense's roster and box score on jersey + surname before the name tiers.
    _JERSEY_ID_COLS = (
        ("qb_hurry_player_name", "qb_hurry_player_jersey", "qb_hurry_player_id"),
        ("qb_hurry_player_name2", "qb_hurry_player_jersey2", "qb_hurry_player_id2"),
    )

    @staticmethod
    def __roster_rows(roster: dict | list | pl.DataFrame | None) -> list[dict]:
        """A roster (list / ``{"data": [...]}`` / DataFrame) as a list of dicts."""
        if roster is None:
            return []
        if hasattr(roster, "to_dicts"):  # polars DataFrame
            rows = roster.to_dicts()
        elif hasattr(roster, "to_dict"):  # pandas DataFrame
            rows = roster.to_dict("records")
        elif isinstance(roster, dict):
            rows = roster.get("data") or []
        else:
            rows = roster
        return [a for a in rows if isinstance(a, dict)]

    @classmethod
    def __roster_records(cls, roster: dict | list | pl.DataFrame | None) -> list[tuple[str, int, str]]:
        """Normalize a roster (list / ``{"data": [...]}`` / DataFrame) into a list
        of ``(normalized_full_name, athlete_id:int, team_id:str)`` tuples."""
        out = []
        for a in cls.__roster_rows(roster):
            aid = a.get("athlete_id") if a.get("athlete_id") is not None else a.get("id")
            name = a.get("full_name") or a.get("athlete_display_name") or a.get("displayName")
            tid = a.get("team_id") if a.get("team_id") is not None else a.get("teamId")
            nn = _norm_player_name(name)
            if aid is None or not nn:
                continue
            try:
                out.append((nn, int(aid), str(tid)))
            except (TypeError, ValueError):
                continue
        return out

    def __jersey_ids(self, roster: dict | list | pl.DataFrame | None) -> dict:
        """``(jersey + surname key, team_id) -> athlete_id`` from the roster and the box score.

        The key is ``_jersey_key(..., initial=False)``. The roster's surname is ``last_name`` when it has one,
        else its name less the first word ("B. Glenn"); the box score gives ``jersey`` and ``lastName``. A key
        two athletes share on one team is left out.
        """
        from collections import defaultdict

        keys = defaultdict(set)

        def add(
            jersey: str | int | None, last: str | None, team_id: str | int | None, athlete_id: str | int | None
        ) -> None:
            key = _jersey_key(jersey, None, last, initial=False)
            try:
                if key and athlete_id is not None:
                    keys[(key, str(team_id))].add(int(athlete_id))
            except (TypeError, ValueError):
                pass

        for a in self.__roster_rows(roster):
            name = a.get("full_name") or a.get("athlete_display_name") or a.get("displayName") or ""
            add(
                a.get("jersey"),
                a.get("last_name") or " ".join(str(name).split()[1:]),
                a.get("team_id") if a.get("team_id") is not None else a.get("teamId"),
                a.get("athlete_id") if a.get("athlete_id") is not None else a.get("id"),
            )
        box = (getattr(self, "json", None) or {}).get("boxscore") or {}
        for team in box.get("players") or []:
            team_id = (team.get("team") or {}).get("id")
            for stat in team.get("statistics") or []:
                for entry in stat.get("athletes") or []:
                    a = entry.get("athlete") or {}
                    add(a.get("jersey"), a.get("lastName"), team_id, a.get("id"))
        return {k: next(iter(v)) for k, v in keys.items() if len(v) == 1}

    def __boxscore_records(self) -> list[tuple[str, int, str]]:
        """Secondary id source: ESPN's per-player box score, same tuple shape as
        ``__roster_records``.

        ``game_rosters`` is the primary source, but ESPN 404s its roster resource
        for a non-trivial share of games -- 376 of 898 in 2018, 142 of 706 in
        2020 -- and on those games the roster join has nothing to match against.
        The box score ships the SAME ESPN athlete-id namespace (measured: 0 id
        conflicts on the roster/box overlap across 2004-2025) and already lives
        in the summary payload, so this costs no extra request.

        Coverage effect, measured on the committed cfbfastR-cfb-raw tree:
        pre-2014 the box is a strict subset of the roster (~27 names vs ~60) and
        adds nothing; 2014+ it adds +0.4 to +6.4pp normally and +32.4pp on 2018,
        where it recovers almost the entire empty-roster hole.
        """
        box = (getattr(self, "json", None) or {}).get("boxscore") or {}
        out = []
        for r in _parse_espn_player_box(box):
            aid = r.get("athlete_id")
            nn = _norm_player_name(r.get("athlete"))
            if aid is None or not nn:
                continue
            try:
                out.append((nn, int(aid), str(r.get("team_id"))))
            except (TypeError, ValueError):
                continue
        return out

    def __box_sides(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Box-score player -> ``"home"`` / ``"away"``, for players on exactly one side.

        Keyed by the normalized full name and by the jersey key (``_jersey_key``), the two ways
        play text names a recoverer. Feeds the recovering-team resolution in
        ``__add_attribution_cols``. A key the box score lists on both teams is left out, so its
        clause keeps the text token.
        """
        if play_df.height == 0 or not {"homeTeamId", "awayTeamId"} <= set(play_df.columns):
            return {}
        side_of = {str(play_df["homeTeamId"][0]): "home", str(play_df["awayTeamId"][0]): "away"}
        sides: dict[str, set[str | None]] = {}
        box = (getattr(self, "json", None) or {}).get("boxscore") or {}
        for team in box.get("players") or []:
            side = side_of.get(str((team.get("team") or {}).get("id")))
            for stat in team.get("statistics") or []:
                for entry in stat.get("athletes") or []:
                    a = entry.get("athlete") or {}
                    keys = (
                        _norm_player_name(a.get("displayName")),
                        _jersey_key(a.get("jersey"), a.get("firstName"), a.get("lastName")),
                    )
                    for key in filter(None, keys):
                        sides.setdefault(key, set()).add(side)
        return {k: s.pop() for k, s in sides.items() if len(s) == 1 and None not in s}

    def __clean_player_names(self, play_df: pl.DataFrame) -> pl.DataFrame:
        present_names = [nc for nc, _, _ in self._PLAYER_ID_TEAM_MAP if nc in play_df.columns]
        if present_names:
            # 1a) shed a trailing "(TEAM)". This one is unconditional: a trailing
            #     parenthesized team code is never part of a person's name, so
            #     stripping it can't destroy information.
            #
            #     The narrative-tail strip is NOT done here -- it is applied in
            #     step 4, and only when the roster confirms the trimmed form.
            #     Blanket-stripping it would turn a real surname into a wrong one
            #     ("John Middle" -> "John"), which the surname fallback could then
            #     resolve to the wrong athlete.
            play_df = play_df.with_columns(
                [
                    pl.col(nc).str.replace(_PLAYER_NAME_TEAM_SUFFIX.pattern, "").str.strip_chars().alias(nc)
                    for nc in present_names
                ],
            )
            # 1b) cut a clause the capture ran into (unconditional, like the "(TEAM)" strip: no
            #     piece of the cut can be part of a name), then null what is left if it is
            #     not a name. Only a name the cut fires on is rewritten.
            play_df = play_df.with_columns(
                [
                    pl.when(
                        pl.col(nc).str.contains(_PLAYER_NAME_CLAUSE_CUT)
                        | pl.col(nc).str.contains(_PLAYER_NAME_CLAUSE_LEAD)
                    )
                    .then(
                        pl.col(nc)
                        .str.replace(_PLAYER_NAME_CLAUSE_LEAD, "")
                        .str.replace(_PLAYER_NAME_CLAUSE_CUT, "")
                        .str.strip_chars(" ,.-")
                    )
                    .otherwise(pl.col(nc))
                    .alias(nc)
                    for nc in present_names
                ],
            )
            play_df = play_df.with_columns(
                [
                    pl.when(
                        pl.col(nc).str.contains(_PLAYER_NAME_GARBAGE.pattern)
                        | pl.col(nc).str.contains(_PLAYER_NAME_NOT_A_NAME)
                        | (pl.col(nc).str.len_chars() == 0),
                    )
                    .then(None)
                    .otherwise(pl.col(nc))
                    .alias(nc)
                    for nc in present_names
                ],
            )
        return play_df

    def __player_roster(self) -> dict | list | pl.DataFrame | None:
        roster = self.game_roster
        if roster is None and getattr(self, "join_participants", True):
            try:
                from sportsdataverse.cfb.cfb_game_rosters import _game_roster_entries

                # team-roster pages, not espn_cfb_game_rosters' one request per athlete (~230); kept
                # for the usage box, which reads positions and tacklers' teams from it
                roster = self.game_roster = _game_roster_entries(self.gameId)
            except Exception as exc:  # pragma: no cover - network dependent; NoDataError = none published (pre-2014)
                (logger.debug if isinstance(exc, _NoDataError) else logger.warning)(f"{self.gameId} no roster: {exc}")
                roster = None
        return roster

    def __fill_player_ids(self, play_df: pl.DataFrame, names: _PlayerNames) -> pl.DataFrame:
        # Fill nulls only, preserving every existing participant ID.
        _RESOLVED = pl.Struct([pl.Field("name", pl.Utf8), pl.Field("id", pl.Int64)])
        exprs = []
        for name_col, id_col, team_col in self._PLAYER_ID_TEAM_MAP:
            if name_col not in play_df.columns or team_col not in play_df.columns:
                continue
            local = name_col != "fumble_player_name"  # pos_team only guesses a fumbler's (a punt returner's differs)
            resolved = (
                pl.struct([pl.col(name_col).alias("_n"), pl.col(team_col).cast(pl.Utf8).alias("_t")])
                .map_elements(lambda s, p=local: names.resolve(s["_n"], s["_t"], p), return_dtype=_RESOLVED)
                .alias(f"__res_{name_col}")
            )
            play_df = play_df.with_columns(resolved)
            exprs.append(pl.col(f"__res_{name_col}").struct.field("name").alias(name_col))
            roster_id = pl.col(f"__res_{name_col}").struct.field("id")
            if id_col in play_df.columns:
                exprs.append(
                    pl.when(pl.col(id_col).is_null()).then(roster_id).otherwise(pl.col(id_col)).alias(id_col),
                )
            else:
                exprs.append(roster_id.alias(id_col))
        if exprs:
            play_df = play_df.with_columns(exprs).drop(
                [c for c in play_df.columns if c.startswith("__res_")],
            )
        return play_df

    def __attach_player_ids(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Null garbage names, then attach a roster-resolved ``{type}_player_id``
        for each extracted ``{type}_player_name``.

        Games without a structured ``participants[]`` array (pre-2014) carry names
        parsed from the play text but no ids. This matches each name against the
        game roster (``self.game_roster`` if supplied, else read once from the two
        team-roster pages on the live path) to recover the ESPN ``athlete_id``. Matching is **team-aware**
        (each player type maps to the team that fielded it), then a globally-unique name, an initial, a surname; a
        first name that contradicts the athlete's needs the box counts behind it (``cfb_player_ids``). An athlete id
        from participants (2014+) is preserved; a TEAM throw can take the box's only passer. No roster or box ->
        only the garbage-name cleanup is applied.
        """
        play_df = self.__clean_player_names(play_df)
        roster = self.__player_roster()
        # Roster first, box score second. Both feed the same set-valued lookups
        # below, so order only affects which source seeds a name -- and since the
        # two agree on ids, a name present in both stays unambiguous. A name that
        # genuinely maps to two different ids becomes ambiguous and is dropped,
        # which is the intended conservative behavior.
        records = self.__roster_records(roster) + self.__boxscore_records()
        if not records:
            return play_df

        given = _with_fumbler_team(play_df)
        play_df = self.__fill_player_ids(given, _PlayerNames(records))
        box = (getattr(self, "json", None) or {}).get("boxscore")  # step 5: it settles a first name that contradicts
        play_df = _drop_contradicted_ids(play_df, given, self._PLAYER_ID_TEAM_MAP, records, box, _norm_player_name)
        return _fill_sole_passer(
            self.__attach_jersey_ids(play_df.drop("__fumbler_team", strict=False), roster),
            box,
            self.__roster_rows(roster),
        )

    def __attach_jersey_ids(self, play_df: pl.DataFrame, roster: dict | list | pl.DataFrame | None) -> pl.DataFrame:
        """Step 6 of ``__attach_player_ids``: a player the text names by jersey ("#94 B.Mohr") gets the
        defense's athlete with that jersey and surname, ahead of the name tiers of step 4 (which stay the
        fallback, and the only match for a pre-2014 full name)."""
        jersey_lu = self.__jersey_ids(roster)
        for name_col, jersey_col, id_col in self._JERSEY_ID_COLS:
            if not jersey_lu or not {name_col, jersey_col, id_col, "def_pos_team"} <= set(play_df.columns):
                continue
            by_jersey = pl.struct(
                pl.col(jersey_col).alias("_j"),
                pl.col(name_col).alias("_n"),
                pl.col("def_pos_team").cast(pl.Utf8).alias("_t"),
            ).map_elements(
                lambda s: (
                    None
                    if s["_j"] is None or not s["_n"]
                    else jersey_lu.get((_jersey_key(s["_j"], None, s["_n"].split(".", 1)[-1], initial=False), s["_t"]))
                ),
                return_dtype=pl.Int64,
            )
            play_df = play_df.with_columns(pl.coalesce(by_jersey, pl.col(id_col)).alias(id_col))
        return play_df

    def __add_actor_jersey_position(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """``{role}_player_jersey`` / ``_position`` for every actor slot, and the ids a jersey recovers.

        Text jersey first, then the game roster and box score by athlete id; positions from the play
        participants' ``position.$ref``, then the roster (``cfb_actor_details``).
        """
        parts = getattr(self, "participants", None)  # __join_participants leaves the frame it joined here
        athletes = _game_athletes(
            roster=getattr(self, "game_roster", None),
            box=(getattr(self, "json", None) or {}).get("boxscore"),
            participants=parts if isinstance(parts, pl.DataFrame) else None,
        )
        return _add_actor_jersey_position(play_df, _ACTOR_ROLES, athletes)

    # cfb4th decision-surface columns appended to 4th-down plays when
    # ``run_processing_pipeline(fourth_down_probs=True)``.
    _FOURTH_DOWN_DECISION_COLS = [
        "go_wp",
        "first_down_prob",
        "wp_succeed",
        "wp_fail",
        "fg_make_prob",
        "make_fg_wp",
        "miss_fg_wp",
        "fg_wp",
        "punt_wp",
        "go_boost",
        "go_wp_diff",
        "fg_wp_diff",
        "punt_wp_diff",
        "fourth_down_recommendation",
    ]

    def __add_fourth_down_probs(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Append the cfb4th 4th-down decision columns to 4th-down plays.

        Runs the decision surface (:func:`sportsdataverse.cfb.cfb_fourth_down.get_4th_down_probs`
        — go / field-goal / punt WP + the max-WP recommendation) on the 4th-down
        subset of the already-enriched frame, then left-joins the decision columns
        back onto every play (non-4th-down rows are null). Imported lazily because
        ``cfb_fourth_down`` imports the EP/WP boosters from this module.
        """
        from sportsdataverse.cfb.cfb_fourth_down import get_4th_down_probs

        cols = self._FOURTH_DOWN_DECISION_COLS
        str_cols = {"fourth_down_recommendation"}
        if "start.down" not in play_df.columns:
            return play_df
        fourth = _with_ot_second(play_df).filter(pl.col("start.down") == 4)
        if fourth.height == 0:
            # stable schema: emit the decision columns as nulls
            return play_df.with_columns(
                [pl.lit(None).cast(pl.Utf8 if c in str_cols else pl.Float64).alias(c) for c in cols]
            )
        scored = get_4th_down_probs(fourth)  # pandas; preserves input cols incl. ``id``
        keep = ["id"] + [c for c in cols if c in scored.columns]
        dec = pl.from_pandas(scored[keep]).with_columns(pl.col("id").cast(play_df.schema["id"]))
        return play_df.join(dec, on="id", how="left")

    def __add_two_pt_probs(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Append the cfb4th two-point (XP vs go-for-2) decision columns to PAT rows.

        Runs :func:`sportsdataverse.cfb.cfb_two_point.get_2pt_probs` on the
        point-after / two-point attempt rows (an actual try label, or
        ``extra_point_result`` / ``two_point_conv_result`` non-null) and left-joins the
        decision columns back; every other row is null. Idempotent (returns unchanged
        if the columns already exist). Lazy import -- ``cfb_two_point`` imports the
        EP/WP boosters from this module.
        """
        if "two_pt_recommendation" in play_df.columns:
            return play_df
        from sportsdataverse.cfb.cfb_two_point import get_2pt_probs

        decision_cols = ["two_pt_wp", "xp_wp", "prob_2pt", "two_pt_recommendation", "two_pt_wp_diff"]
        summary = (getattr(self, "json", None) or {}).get("scoringPlays") or []
        pat_mask = _point_after_mask(play_df, summary)
        plays = play_df.with_row_index("__twopt_row_idx")
        pat = _with_ot_second(plays).filter(pat_mask)
        # A defensive overtime TD ends the game. Keep an actual try when the
        # feed mislabels the offense's own recovery as a return (400869820).
        pat = pat.with_columns(_try_scorer(pat).alias("__try_by_start"))
        start_td = pl.col("__try_by_start")
        flip = (~start_td).fill_null(False)
        period = next((c for c in ("period.number", "period") if c in pat.columns), None)
        if period is not None:
            ot = (pl.col(period).cast(pl.Float64) > 4).fill_null(False)
            pat = pat.filter(~(ot & flip & ~_try_evidence(pat, summary)))
        if pat.height == 0:
            for c in decision_cols:
                dtype = pl.Utf8 if c == "two_pt_recommendation" else pl.Float64
                plays = plays.with_columns(pl.lit(None, dtype=dtype).alias(c))
            return plays.drop("__twopt_row_idx")
        # Only bundled tries start at the pre-TD score. For the opponent the
        # frame change already adds six. A standalone PAT needs no adjustment.
        pat = pat.with_columns(_scoring_team_frame(pat, flip))
        if "pos_score_diff_start" in pat.columns:
            pat = pat.with_columns(
                pl.when(start_td)
                .then(pl.col("pos_score_diff_start") + 6)
                .otherwise(pl.col("pos_score_diff_start"))
                .alias("pos_score_diff_start")
            )
        scored = get_2pt_probs(pat)  # pandas
        scored_pl = pl.from_pandas(scored[["__twopt_row_idx", *decision_cols]]).with_columns(
            pl.col("__twopt_row_idx").cast(pl.UInt32)
        )
        return plays.join(scored_pl, on="__twopt_row_idx", how="left").drop("__twopt_row_idx")

    def run_processing_pipeline(
        self, fourth_down_probs: bool = True, two_pt_probs: bool = True, validate: bool = False
    ) -> dict:
        """Run the full play-by-play processing pipeline.

        Applies every scoring/feature step in order: down detection, play type
        flags, rush/pass flags, team score variables, new play types, penalty
        setup, play category flags, yardage cols, player cols, after cols,
        spread time, EPA, WPA, drive data, and QBR. Also produces an advanced
        box score and stores it under ``advBoxScore`` on the returned dict.

        Idempotent -- subsequent calls return the cached ``self.json``.

        Args:
            fourth_down_probs: when True (default), run the cfb4th decision surface
                (:func:`sportsdataverse.cfb.cfb_fourth_down.get_4th_down_probs`) on the
                enriched frame and append the go/field-goal/punt WP columns plus the
                ``fourth_down_recommendation`` to 4th-down plays (null elsewhere). Pass
                False to skip it (e.g. to avoid loading the fourth-down model).
            two_pt_probs: when True (default), run the cfb4th two-point decision surface
                (:func:`sportsdataverse.cfb.cfb_two_point.get_2pt_probs`) and append
                ``two_pt_wp`` / ``xp_wp`` / ``prob_2pt`` / ``two_pt_recommendation`` /
                ``two_pt_wp_diff`` to point-after / two-point rows (null elsewhere).
            validate: when True, score the processed frame with the packaged
                per-game gate (:mod:`sportsdataverse.validation`) and attach its
                report dict under the ``"validation"`` key of the processed game
                (``{}`` when the pipeline produced no plays). Name ``"validation"``
                in ``return_keys`` to get it back when a subset was requested. Off
                by default -- the gate costs a few milliseconds and most callers do
                not read it.

        Returns:
            dict: The fully-processed game payload. If the constructor was
            given ``return_keys``, only those keys are returned. Its ``plays`` are
            the feed's plays without the administrative rows (coin toss, period and
            game markers, drive banners) and ESPN's duplicate copies, so there are
            fewer of them than the summary's drive plays. Key a play on ``id`` (``play_id``,
            right after it, is the same value as an Int64): before 2005 ``sequenceNumber`` restarts
            with every drive.

            ``qb_hurry`` and the hurrier columns (``qb_hurry_player_name`` / ``_jersey`` /
            ``_id``, and ``...2`` for a second hurrier) come from ESPN's "hurried by" phrase,
            which records hurried incompletions, not every pressure: on 2026 FBS Weeks 1-12 it
            is on 8.6% of dropbacks (7.7-9.7% by conference), 21.8% of incompletions, 1.0% of
            completions and 2.8% of sacks, and 236 of 1,517 FBS defense-games have none. A
            count of hurries is a floor, not a pressure rate. The hurrier's id is the defense's
            athlete with that jersey and surname in the game roster or box score (98.5% of the
            2026 names), else a name match on the defense.

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                processed = game.run_processing_pipeline()
                print(processed["advBoxScore"].keys())

            Pipeline next step (return only selected keys)::

                game = CFBPlayProcess(gameId=401628334, return_keys=["plays", "advBoxScore"])
                game.espn_cfb_pbp()
                trimmed = game.run_processing_pipeline()

            See Also:
                * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package for CFB PBP
        """
        if self.ran_pipeline == False:
            # work on a copy: the summary may be the caller's dict (espn_cfb_pbp(summary=...))
            pbp_txt = self.__helper_cfb_pbp_drives(copy.deepcopy(self.json))
            self.plays_json = pbp_txt["plays"]

            pbp_json = _pipeline_payload(self.gameId, pbp_txt, self.plays_json.to_dicts())
            self.json = pbp_json
            self.plays_json = pbp_txt["plays"]

            confirmed_corrupt = self.corrupt_pbp_check()

            if confirmed_corrupt:
                self.ran_pipeline = True
                return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

            if (_summary_header(pbp_json).get("competitions")[0].get("playByPlaySource") != "none") and (
                len(pbp_txt["drives"]) > 0
            ):
                self.__enrich_plays(fourth_down_probs=fourth_down_probs, two_pt_probs=two_pt_probs)
                self.ran_pipeline = True
                self.__finalize_plays(pbp_txt)
            self.ran_pipeline = True
        if validate:
            self.json["validation"] = self._validation_report("cfb")
        return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

    def __build_play_features(self, plays: pl.DataFrame) -> pl.DataFrame:
        """Derive and attribute plays before any scoring models consume the flags."""
        return (
            plays.pipe(self.__add_downs_data)
            .pipe(self.__add_play_type_flags)
            .pipe(self.__add_rush_pass_flags)
            .pipe(self.__add_team_score_variables)
            .pipe(self.__add_new_play_types)
            .pipe(self.__setup_penalty_data)
            .pipe(self.__add_play_category_flags)
            .pipe(self.__add_yardage_cols)
            .pipe(_credit_to_spot_of_foul)
            .pipe(_net_yards_of_penalty_typed_snap)
            .pipe(self.__add_air_yards_cols)
            .pipe(self.__add_player_cols)
            .pipe(self.__add_text_features)
            .pipe(self.__add_xp_suffix_cols)
            .pipe(self.__add_attribution_cols)
            .pipe(self.__refine_play_types_post_attribution)
            .pipe(self.__add_two_point_cols)
            .pipe(self.__after_cols)
            .pipe(self.__add_series_data, series_start="_series_start")
            .pipe(self.__add_spread_time)
        )

    def __score_plays(self, plays: pl.DataFrame) -> pl.DataFrame:
        """Score plays, then use that same series boundary for drive and QBR features."""
        return (
            plays.pipe(self.__process_epa)
            .pipe(self.__process_qb_epa)
            .pipe(self.__process_wpa)
            .pipe(self.__process_cpoe)
            .pipe(self.__process_xpass)
            .pipe(self.__add_drive_data)
            .pipe(_add_possession_flags, league="cfb")
            .pipe(_add_fixed_drives_series, ot_drive_ids=True, series_from="_series_start")
            .drop("_series_start")
            .pipe(_add_qbr_features)
        )

    def __enrich_plays(self, *, fourth_down_probs: bool, two_pt_probs: bool) -> None:
        """Attach participants and decisions after the scored frame is available."""
        features = self.__build_play_features(self.plays_json)
        self.plays_json = self.__score_plays(features)
        self.plays_json = self.plays_json.pipe(self.__join_participants)
        self.plays_json = self.plays_json.pipe(self.__attach_player_ids)
        self.plays_json = self.plays_json.pipe(self.__add_player_slots)
        if getattr(self, "ncaa_plays", None) is not None:
            self.plays_json = _supplement_tackles(
                self.plays_json,
                self.ncaa_plays,
                self.__roster_records(self.game_roster) + self.__boxscore_records(),
                _norm_player_name,
            )
        self.plays_json = self.plays_json.pipe(self.__add_actor_jersey_position)
        # after the actor positions: CFB's fake punt / field goal reads the passer's or rusher's position
        self.plays_json = self.plays_json.pipe(_add_play_flags)
        if fourth_down_probs:
            self.plays_json = self.__add_fourth_down_probs(self.plays_json)
        if two_pt_probs:
            self.plays_json = self.__add_two_pt_probs(self.plays_json)

    def __finalize_plays(self, pbp_txt: dict) -> None:
        """Build the box before converting play types, then expose both the frame and the payload."""
        box_score = self.plays_json.pipe(self.create_box_score)
        # play_id: the play id under the name the game-story / win-probability frames use
        self.plays_json = self.plays_json.pipe(self.__documented_dtypes).pipe(_with_play_id)
        # Keep the enriched polars frame: plays_json becomes a list of
        # dicts below (and callers mutate it), so consumers that need
        # to re-aggregate windows (Game on Paper's ?span= boxes filter
        # the frame and re-run create_box_score) read plays_frame.
        self.plays_frame = self.plays_json
        self.plays_json = self.plays_json.to_dicts()
        self.json = _pipeline_payload(self.gameId, pbp_txt, self.plays_json, adv_box_score=box_score)

    def _validation_report(self, league: str) -> dict:
        """Score ``self.plays_frame`` with the packaged per-game gate (``validate=True``).

        Returns an empty dict when the pipeline produced no frame (corrupt feed,
        ``playByPlaySource == "none"``), so the caller never has to guard.
        """
        from sportsdataverse.validation import validate_game

        frame = getattr(self, "plays_frame", None)
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            return {}
        report = validate_game(
            frame,
            league,
            header=self.json.get("header"),
            source=getattr(self, "source", "espn"),
            summary=self.json,
            box=self.json.get("advBoxScore"),
        ).to_dict()
        if not isinstance(report, dict):
            raise TypeError("expected a validation report dictionary")
        return report

    def add_fourth_down_probs(self) -> pl.DataFrame:
        """Add the cfb4th 4th-down decision surface to the processed plays.

        Runs :meth:`run_processing_pipeline` first if it hasn't already, then
        computes the go / punt / field-goal win-probability options plus the
        max-WP ``fourth_down_recommendation`` (and per-option ``*_wp_diff`` and
        ``go_boost``) on every 4th-down row via
        :func:`sportsdataverse.cfb.cfb_fourth_down.get_4th_down_probs`. The new
        columns are written back onto ``self.plays_json`` (and ``self.json``'s
        ``plays``); non-4th-down rows carry nulls for the decision columns.

        Field-goal columns (``fg_make_prob`` / ``make_fg_wp`` / ``miss_fg_wp`` /
        ``fg_wp``) are null when the cfb4th FG model isn't bundled
        (``cfb_fourth_down.FG_MODEL_AVAILABLE`` is False) -- the go + punt surface
        and the recommendation over the available options are still computed.

        Returns:
            polars.DataFrame: ``self.plays_json`` as a frame with the decision
            columns appended (also persisted back onto the instance).

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                game.run_processing_pipeline()
                fourth = game.add_fourth_down_probs()
                print(fourth.filter(pl.col("start.down") == 4)
                            .select(["go_wp", "punt_wp", "fg_wp", "fourth_down_recommendation"])
                            .head())

            See Also:
                * `cfb4th <https://github.com/sportsdataverse/cfb4th>`_ -- R 4th-down decision model
        """
        from sportsdataverse.cfb.cfb_fourth_down import get_4th_down_probs

        if self.ran_pipeline == False:
            self.run_processing_pipeline()

        plays = pl.DataFrame(self.plays_json, infer_schema_length=None)
        decision_cols = self._FOURTH_DOWN_DECISION_COLS
        # run_processing_pipeline() appends these by default, so the documented
        # run_processing_pipeline(); add_fourth_down_probs() flow starts with them
        # already present. Drop any existing copies first so the re-score is a clean
        # overwrite instead of producing suffixed duplicate columns on the join.
        existing = [c for c in decision_cols if c in plays.columns]
        if existing:
            plays = plays.drop(existing)
        plays = plays.with_row_index("__fourth_row_idx")
        fourth = _with_ot_second(plays).filter(pl.col("start.down") == 4)

        if fourth.height == 0:
            for c in decision_cols:
                dtype = pl.Utf8 if c == "fourth_down_recommendation" else pl.Float64
                plays = plays.with_columns(pl.lit(None, dtype=dtype).alias(c))
            plays = plays.drop("__fourth_row_idx")
            self.plays_frame = plays
            self.plays_json = plays.to_dicts()
            self.json["plays"] = self.plays_json
            return plays

        scored = get_4th_down_probs(fourth)  # pandas
        keep = ["__fourth_row_idx"] + [c for c in decision_cols if c in scored.columns]
        scored_pl = pl.from_pandas(scored[keep]).with_columns(pl.col("__fourth_row_idx").cast(pl.UInt32))

        plays = self.__documented_dtypes(
            plays.join(scored_pl, on="__fourth_row_idx", how="left").drop("__fourth_row_idx")
        )
        # keep the retained frame in sync -- consumers re-aggregating windows
        # (see run_processing_pipeline) must see the added columns too
        self.plays_frame = plays
        self.plays_json = plays.to_dicts()
        self.json["plays"] = self.plays_json
        return plays

    def add_2pt_probs(self) -> pl.DataFrame:
        """Add the cfb4th two-point-conversion decision surface to the processed plays.

        Runs :meth:`run_processing_pipeline` first if it hasn't already, then
        computes the extra-point vs go-for-2 win-probability options on every
        **point-after / two-point conversion** row via
        :func:`sportsdataverse.cfb.cfb_two_point.get_2pt_probs`. A row is treated
        as a PAT / two-point attempt when ``pointAfterAttempt.text`` is present
        (or the derived ``extra_point_result`` / ``two_point_conv_result`` is
        non-null). The new columns -- ``two_pt_wp``, ``xp_wp``, ``prob_2pt``,
        ``two_pt_recommendation`` (``"go_for_2"`` / ``"kick_xp"``) and
        ``two_pt_wp_diff`` (``two_pt_wp - xp_wp``, positive => go for 2) -- are
        written back onto ``self.plays_json`` (and ``self.json``'s ``plays``);
        every other row carries nulls.

        Returns:
            polars.DataFrame: ``self.plays_json`` as a frame with the decision
            columns appended (also persisted back onto the instance).

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                game.run_processing_pipeline()
                out = game.add_2pt_probs()
                print(out.filter(pl.col("two_pt_recommendation").is_not_null())
                         .select(["two_pt_wp", "xp_wp", "two_pt_recommendation"])
                         .head())

            See Also:
                * `cfb4th <https://github.com/sportsdataverse/cfb4th>`_ -- R 4th-down / 2pt decision model
        """
        if self.ran_pipeline == False:
            # run_processing_pipeline applies the two-point surface by default, so a
            # plain run already carries the columns; recompute here for explicit calls.
            self.run_processing_pipeline()

        plays = self.__documented_dtypes(
            self.__add_two_pt_probs(pl.DataFrame(self.plays_json, infer_schema_length=None))
        )
        # keep the retained frame in sync -- consumers re-aggregating windows
        # (see run_processing_pipeline) must see the added columns too
        self.plays_frame = plays
        self.plays_json = plays.to_dicts()
        self.json["plays"] = self.plays_json
        return plays

    def run_cleaning_pipeline(self) -> dict:
        """Run the lighter cleaning pipeline (no EPA/WPA/QBR/box-score).

        Same per-play feature engineering as :meth:`run_processing_pipeline`
        through ``__add_spread_time``, but stops short of the modeling steps.
        Use this when you only need cleaned plays and don't need expected
        points or win probability columns.

        Returns:
            dict: Cleaned game payload (no ``advBoxScore`` key).

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                cleaned = game.run_cleaning_pipeline()
                print(len(cleaned["plays"]))

            See Also:
                * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package for CFB PBP
        """
        if self.ran_cleaning_pipeline == False:
            # work on a copy: the summary may be the caller's dict (espn_cfb_pbp(summary=...))
            pbp_txt = self.__helper_cfb_pbp_drives(copy.deepcopy(self.json))
            self.plays_json = pbp_txt["plays"]

            pbp_json = _pipeline_payload(self.gameId, pbp_txt, self.plays_json.to_dicts())
            self.json = pbp_json
            self.plays_json = pbp_txt["plays"]

            confirmed_corrupt = self.corrupt_pbp_check()

            if confirmed_corrupt:
                self.ran_cleaning_pipeline = True
                return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

            if (
                _summary_header(pbp_json).get("competitions")[0].get("playByPlaySource") != "none"
                and len(pbp_txt["drives"]) > 0
            ):
                self.plays_json = (
                    self.plays_json.pipe(self.__add_downs_data)
                    .pipe(self.__add_play_type_flags)
                    .pipe(self.__add_rush_pass_flags)
                    .pipe(self.__add_team_score_variables)
                    .pipe(self.__add_new_play_types)
                    .pipe(self.__setup_penalty_data)
                    .pipe(self.__add_play_category_flags)
                    .pipe(self.__add_yardage_cols)
                    .pipe(_credit_to_spot_of_foul)
                    .pipe(_net_yards_of_penalty_typed_snap)
                    .pipe(self.__add_air_yards_cols)
                    .pipe(self.__add_player_cols)
                    .pipe(self.__add_text_features)
                    .pipe(self.__add_xp_suffix_cols)
                    .pipe(self.__after_cols)
                    .pipe(self.__add_series_data)
                    .pipe(self.__add_spread_time)
                    # __process_epa drops these in the full pipeline; the cleaning run never reaches it
                    .drop("_yds_rushed_play", "_yds_receiving_play", strict=False)
                )
                self.plays_json = self.plays_json.to_dicts()
                pbp_json = _pipeline_payload(self.gameId, pbp_txt, self.plays_json)
                self.json = pbp_json
            self.ran_cleaning_pipeline = True
        return self.json

    def corrupt_pbp_check(self) -> bool:
        """Heuristic check for corrupt or incomplete play-by-play.

        Flags games with zero plays, fewer than 50 plays for a completed game,
        or more than 500 plays for a completed game -- all of which historically
        indicate ESPN delivered a malformed PBP payload that should not be
        processed downstream.

        Returns:
            bool: True if PBP looks corrupt and the processing pipeline should
            be skipped, False otherwise.

        Example:
            Quick start::

                from sportsdataverse.cfb import CFBPlayProcess
                game = CFBPlayProcess(gameId=401628334)
                game.espn_cfb_pbp()
                if not game.corrupt_pbp_check():
                    game.run_processing_pipeline()
        """
        if len(self.json["plays"]) == 0:
            logger.debug(
                f"{self.gameId}: appear to be too no plays available ({len(self.json['plays'])}). run_processing_pipeline did not run",
            )
            return True
        if (len(self.json["plays"]) < 50) and (
            _summary_header(self.json).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logger.debug(
                f"{self.gameId}: appear to be too few plays ({len(self.json['plays'])}) for a completed game. run_processing_pipeline did not run",
            )
            return True
        if (len(self.json["plays"]) > 500) and (
            _summary_header(self.json).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logger.debug(
                f"{self.gameId}: appear to be too many plays ({len(self.json['plays'])}) for a completed game. run_processing_pipeline did not run",
            )
            return True
        return False
