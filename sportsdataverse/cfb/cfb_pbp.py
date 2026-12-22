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
from collections import Counter as _Counter
from collections.abc import Callable
from collections.abc import Collection as _Collection
from collections.abc import Mapping as _Mapping
from functools import reduce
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

_FUMBLER_NAME = r"(?-i:[A-Z][\w'.\-]*(?:\s[A-Z][\w'.\-]*){0,2})"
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
      fumbled" is B's, which ``legacy`` keeps) or a 2011 "reviewed and overturned" note.
    * "for a SAFETY TEAM fumbled", "for a TD Ladevin Fair fumbled": the score tag is no part of the name.
    * stats.ncaa's replay text keeps the overturned call after the ruling ("... CALL OVERTURNED.
      (Original Play: ... fumbled by #0 C.Bell ...)", 2023's "(OVERTURNED PLAY: ...)"): only the
      ruling is read, and the legacy fallback is off, so an overturned fumble names nobody.
    """
    review = _REVIEW_TAIL_RE
    ruling = text.str.replace(review, "")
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
                    & named.is_null()
                ).then(
                    pl.coalesce(
                        # a lateral hands the ball on, and a 2011 "reviewed and overturned" note voids the fumble: no carrier
                        # and neither does a hand-on chain ("A rush for 20 yards, B for 11 yards, fumbled": B's)
                        pl.when(
                            (ruling.str.contains(r"(?i)\blateral|\boverturned") == False)  # noqa: E712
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


#: A stated yardage: "no gain", "12 yds", "a loss of 9 yards", "-2 yards", "a 25 yard touchdown".
#: The unit is required, so a spot ("to the Bayl 24") is never read as yardage, and a spot that
#: does carry one ("to the 50 yard line") is recognized and refused.
_STATED_YARDS_RE = r"(?i)(no gain)|(loss of )?(-)?(\d+)[\s-]*(?:yds?|yards?)\b(\s+line)?"

#: A loss stated after the number -- ESPN's 2021+ vendor text, "rush middle for 3 yards loss", "caught
#: at ARK23, for 1 yard loss", "for a 2 yard loss" -- which the "for N" readers take as a gain.
_FOR_N_YARDS_LOSS_RE = r"(?i)for (?:a )?(\d+) y(?:ar)?ds? loss"
# A completion's text up to a lateral that follows the catch (group 1); the lateral's own
# yards belong to the ball carrier it reached, not the receiver. ESPN also writes "lat. to"
# (2014+: "for 7 yds to the ND 40 lat. to Jordan Faison for a loss of 1 yard"); the word forms
# follow ``football.espn_text``'s rush-clause cut.
_LATERAL_AFTER_CATCH_RE = r"(?is)(complete\b.*?)\s*,?\s*\b(?:lateral(?:s|l?ed)?\b|lat\.).*"
#: The returner clause with no "for": "Shaun Carney return -2 yards to the AFA10" (2005-2007) and
#: the vendor template's "#16 M.Beltran, Jr. return 18 yards", whatever the name's shape.
_RETURN_N_YARDS_RE = r"(?i)\breturn (-?\d+ yards?)\b"


#: Play types whose touchdown belongs to a returner, a recovering defender or a kick, never to
#: the passer or rusher (the "Fumble Recovery (Own) Touchdown" is the recovering player's too).
_NOT_OFFENSE_TD_TYPE_RE = r"(?i)interception|fumble|punt|kickoff|blocked|safety|defensive"


#: A return clause before the out-of-bounds token: the returner went out, the kick did not.
_RETURNER_STEPPED_OUT_RE = r"(?i)\breturn\w*\b.*out[- ]of[- ]bounds"
#: Penalties named for out of bounds that say nothing about where the kick went: "PENALTY ... Blocking Out Of
#: Bounds" on a fair catch (401856802), "PENALTY UCLA Return From Out Of Bounds" after a punt that did go out
#: (401752900). "Kickoff Out of Bounds" stays: that penalty is the kick going out.
_KICK_OOB_PENALTY_NAMES_RE = r"(?i)blocking out[- ]of[- ]bounds|return from out[- ]of[- ]bounds"

#: The yard-line number of a fair catch's spot: "fair catch by Kennedy McKoy at the WVirg 3",
#: "fair catch by #16 C.Cobb at ASU01". Side-free on purpose: a free kick must travel 10 yards from
#: the kicker's 35 (20 after a safety), so a number of 25 or less is the receiver's own side.
_FAIR_CATCH_SPOT_RE = r"(?i)fair (?:catch|caught)(?: by .{0,40}?)? at (?:the )?[A-Za-z&.' ()-]*?(\d+)"


def _is_fair_catch() -> pl.Expr:
    """The text says the kick was fair-caught. "Illegal fair catch signal" names a foul, not a catch:
    401012318103849901 ("return for no gain to the Tenn 35 ... Illegal Fair Catch Signal ... to the Tenn 3")
    snaps at 97, and none of the five such 2018+ kickoffs snaps at the 25."""
    return pl.col("text").str.replace_all(r"(?i)fair catch signal", "").str.contains(r"(?i)fair catch|fair caught")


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


def _repair_scores(scores: list, scoring: list, final) -> list:
    """One team's per-row score with ESPN's feed errors replaced by the last accepted score (see the call site).

    A change is confirmed when the next two rows repeat it; past the last row the header's final
    score stands in, and a missing value on either side does not count against it. An unconfirmed
    drop is reverted, and so is a rise on a non-scoring row that is unconfirmed or that the feed
    takes back later (its next change is a drop below it). Each row is judged against the last
    accepted score, not the feed's previous row, so a reverted row never re-seeds the error.

    When the feed ends off the final, the final also counts as the change after the last row, so
    a rise that lasts to the end of the game above it is taken back (401752730: a field goal booked
    again on the next kickoff, 34-9 on every later row of a 31-9 game). That repair is kept only
    when it ends on the final: a feed that missed a scoring flag as well would otherwise lose a
    real score too (400934543 ends 35-49 in a 35-42 game and would end 35-35).
    """
    if scores and final is not None and scores[-1] is not None and scores[-1] != final:
        out = _repair_pass(scores, scoring, final, final)
        if out[-1] == final:
            return out
    return _repair_pass(scores, scoring, final, None)


def _repair_pass(scores: list, scoring: list, final, after_last) -> list:
    """One pass of :func:`_repair_scores`; ``after_last`` is the feed's change after its last row, if any."""
    n = len(scores)
    # the feed's next value that differs from each row's (None when it never changes again)
    next_change = [None] * n
    if n:
        next_change[-1] = after_last
    for i in range(n - 2, -1, -1):
        next_change[i] = scores[i + 1] if scores[i + 1] != scores[i] else next_change[i + 1]
    ahead = [*scores[1:], final, final]
    out, prev = [], None
    for i, (cur, is_scoring) in enumerate(zip(scores, scoring)):
        if cur is not None and prev is not None:
            confirmed = all(a is None or a == cur for a in ahead[i : i + 2])
            taken_back = next_change[i] is not None and next_change[i] < cur
            if (cur < prev and not confirmed) or (cur > prev and is_scoring is False and (not confirmed or taken_back)):
                cur = prev
        out.append(cur)
        if cur is not None:
            prev = cur
    return out


_SCORE_POINTS = {"FG": 3, "SF": 2, "D2P": 2}


def _try_points(value, text: str) -> int:
    """A touchdown's try: ESPN's pointAfterAttempt value, else the scoring summary's "(... Kick)" note."""
    if value is not None:
        return int(value)
    note = text[text.rfind("(") :] if "(" in text else ""
    if not note or re.search(r"(?i)\b(?:fail(?:ed)?|block(?:ed)?|miss(?:ed)?|no good)\b", note):
        return 0
    return 2 if re.search(r"(?i)\b(?:two|2-?p(?:oin)?t|conversion)\b", note) else 1


def _score_dropped(scores: list) -> bool:
    """Detect a rollback left by the short-glitch repair, ignoring missing rows."""
    previous = None
    for value in scores:
        if value is not None:
            if previous is not None and value < previous:
                return True
            previous = value
    return False


def _summary_gain(play: dict, previous: tuple, side: int, points: int, touchdown: bool) -> int | None:
    """Validate one cumulative scoring transition against its credited team and play type."""
    current = (play.get("homeScore"), play.get("awayScore"))
    if not all(type(score) is int for score in current) or current[1 - side] != previous[1 - side]:
        return None
    gain = current[side] - previous[side]
    return gain if gain in ((6, 7, 8) if touchdown else (points,)) else None


def _misplaced_scores(home: list, away: list, scoring: list) -> set[int]:
    """Find persistent FG/TD-sized changes booked on non-scoring rows."""
    return {
        i
        for scores in (home, away)
        for i, (before, after) in enumerate(zip([0, *scores[:-1]], scores, strict=True))
        if scoring[i] is False and before is not None and after is not None and after - before in (3, 6, 7, 8)
    }


def _same_events(home: list, away: list, rebuilt: tuple, misplaced: set[int], scoring: list) -> bool:
    """Only change timing. Both timelines must visit exactly the same boards in order."""

    def events(h, a):
        boards = [(0, 0), *zip(h, a, strict=True)]
        return [(i, board) for i, board in enumerate(boards[1:]) if board != boards[i]]

    old, new = events(home, away), events(*rebuilt)
    return len(old) == len(new) and all(
        before == after and (i == j or (i in misplaced and scoring[j] is True))
        for (i, before), (j, after) in zip(old, new, strict=True)
    )


def _scores_from_scoring_plays(
    ids: list, pat_values: list, scoring_plays: list, home_id, away_id, finals: tuple, *, rulings: list | None = None
):
    """Rebuild the running scores only when the summary accounts for both header totals.

    For a midgame drop (rulings supplied), require one-to-one events in play order. Prefer
    the cumulative summary if every transition is legal. Otherwise rely on the event points
    for the whole game, as in the existing off-final repair. Never mix the two timelines.
    """
    if not scoring_plays or home_id is None or away_id is None or str(home_id) == str(away_id):
        return None
    pos = {str(i): k for k, i in enumerate(ids)}
    teams = {str(home_id): 0, str(away_id): 1}
    events = []
    previous = (0, 0)
    valid_board = rulings is not None
    for sp in scoring_plays:
        k, side = pos.get(str(sp.get("id"))), teams.get(str((sp.get("team") or {}).get("id")))
        if k is None or side is None:
            return None
        kind = (sp.get("scoringType") or {}).get("abbreviation")
        text = sp.get("text") or ""
        points = 6 + _try_points(pat_values[k], text) if kind == "TD" else _SCORE_POINTS.get(kind)
        if rulings is not None:
            if len(pos) != len(ids) or (events and k <= events[-1][0]):
                return None
            if kind == "TD" and re.search(r"(?i)touchdown nullified\b.*\bno play\b", rulings[k] or ""):
                points = 0  # overturned TD still listed in the summary (401866447638)
                valid_board = False
            elif kind == "TD" and re.search(r"(?i)\bconversion failed\)", text):
                points = 6  # pointAfterAttempt.value can be the attempted two (401858308397)
            elif kind is None and (sp.get("type") or {}).get("text") in ("Two Point Rush", "Two Point Pass"):
                points = 2  # standalone overtime try (401866418877)
        if points is None:
            return None
        gain = _summary_gain(sp, previous, side, points, kind == "TD") if valid_board else None
        valid_board = gain is not None
        previous = (sp.get("homeScore"), sp.get("awayScore"))
        events.append((k, side, points, gain))
    return _score_timeline(ids, events, finals, use_board=valid_board and previous == finals)


def _score_timeline(
    ids: list, events: list[tuple[int, int, int, int | None]], finals: tuple, *, use_board: bool
) -> tuple[list[int], list[int]] | None:
    """Apply one scoring source to every event and verify both final totals."""
    gains = [[0, 0] for _ in ids]
    for k, side, points, gain in events:
        if use_board:
            assert gain is not None  # Every transition was validated by _summary_gain.
            points = gain
        gains[k][side] += points
    home, away, h, a = [], [], 0, 0
    for gh, ga in gains:
        h, a = h + gh, a + ga
        home.append(h)
        away.append(a)
    return (home, away) if ids and (h, a) == finals else None


def _needs_score_attribution(df, home, away, scoring):
    """Flag delayed credits and scoring rows without any score change."""
    if "period.number" not in df.columns or df["period.number"].max() is None:
        return False
    return any(
        (flag is True and (h, a) == (prev_h, prev_a)) or (flag is False and (h, a) != (prev_h, prev_a))
        for flag, h, a, prev_h, prev_a in zip(scoring, home, away, [0, *home[:-1]], [0, *away[:-1]], strict=True)
    )


def _verified_event_scores(df, summary, finals):
    """Recompute a complete ledger when off-event credits split or combine scores.

    Require every scoring row exactly once in summary order. Use event
    values throughout, never a mixture of points and cumulative boards.
    """
    if not summary or "pointAfterAttempt.value" not in df.columns:
        return None
    ids = df["id"].to_list()
    rows = [i for i, flag in enumerate(df["scoringPlay"]) if flag]
    if len(set(ids)) != len(ids) or [str(ids[i]) for i in rows] != [str(e.get("id")) for e in summary]:
        return None
    if df["period.number"].max() > 4 and not _single_ot_field_goal(df, rows, summary, finals):
        return None
    teams = [str(df[key][0]) for key in ("homeTeamId", "awayTeamId")]
    events = []
    for i, event in zip(rows, summary, strict=True):
        team = str((event.get("team") or {}).get("id"))
        points = _confirmed_score_value(df, i, event)
        if team not in teams or points is None:
            return None
        events.append((i, teams.index(team), points, None))
    return _score_timeline(ids, events, finals, use_board=False)


def _single_ot_field_goal(df, rows, summary, finals):
    """Allow regulation credit repairs if a lone OT field goal breaks a verified tie (401866454)."""
    periods = df["period.number"]
    if len(rows) < 2 or periods.max() != 5 or [i for i in rows if periods[i] == 5] != rows[-1:]:
        return False
    previous = summary[-2]
    winner = "homeTeamId" if finals[0] > finals[1] else "awayTeamId"
    return (
        str((summary[-1].get("team") or {}).get("id")) == str(df[winner][0])
        and (summary[-1].get("homeScore"), summary[-1].get("awayScore")) == finals
        and (summary[-1].get("scoringType") or {}).get("abbreviation") == "FG"
        and abs(finals[0] - finals[1]) == 3
        and previous.get("homeScore") == previous.get("awayScore") == min(finals)
        and df["type.text"][rows[-1]] == "Field Goal Good"
    )


def _confirmed_score_value(df, i, event):
    kind = (event.get("scoringType") or {}).get("abbreviation")
    text = df["text"][i] or ""
    if re.search(r"(?i)\b(nullified|no play|overturned)\b", text):
        return None
    if kind != "TD":
        return _SCORE_POINTS.get(kind)
    # SMU at Syracuse (401858278499): a later pass conversion was
    # appended to a made kick. Only count the kick when the play text
    # explicitly records it and the complete ledger balances.
    pat = df["pointAfterAttempt.value"][i]
    # A failed conversion can carry the attempted value in the PAT field.
    if pat == 2 and re.search(r"(?i)\bconversion failed\)", text):
        return 6
    if pat == 2 and re.search(r"(?i)\bkick attempt good\b.*\bpass attempt successful\b", text):
        return 7
    if pat not in (0, 1, 2):
        return None
    return 6 + int(pat)


def _credit_bundled_conversion(df: pl.DataFrame, home: list, away: list) -> None:
    """Move a delayed two from kickoff onto an explicitly successful bundled TD.

    UAB-ECU (401862800748) carries six through a timeout, then eight on the kick.
    Attempt value alone is insufficient: ESPN also records two on failed tries.
    """
    if "pointAfterAttempt.value" not in df.columns:
        return
    made = (
        (pl.col("pointAfterAttempt.value") == 2)
        & pl.col("scoringPlay")
        & pl.col("type.text").is_in(["Passing Touchdown", "Rushing Touchdown"])
        & pl.col("text").str.contains(r"(?i)for two-point conversion\)\s*$")
        & ~pl.col("text").str.contains(r"(?i)failed|no good|no play|nullified")
    )
    for i in df.select(made.arg_true()).to_series():
        team = df["start.team.id"][i]
        if team is None:
            continue
        j = i + 1
        while j < df.height and df["type.text"][j] == "Timeout":
            j += 1
        if (
            j == df.height
            or df["type.text"][j] != "Kickoff"
            or df["scoringPlay"][j] is not False
            or df["period.number"][j] != df["period.number"][i]
            or str(df["start.team.id"][j]) != str(team)
        ):
            continue
        for side, scores, other in (("home", home, away), ("away", away, home)):
            previous = scores[i - 1] if i else 0
            opponent = other[i - 1] if i else 0
            if (
                str(team) == str(df[side + "TeamId"][i])
                and previous is not None
                and opponent is not None
                and scores[j] == previous + 8
                and all(x == previous + 6 for x in scores[i:j])
                and all(x == opponent for x in other[i : j + 1])
            ):
                scores[i:j] = [scores[j]] * (j - i)


def _signed_yards(tail: pl.Expr, *, before_fumble: bool = False) -> pl.Expr:
    """The first stated yardage in *tail*, before any penalty clause; 0 for "no gain", negative for "-N" / "a loss of N".

    The return-yardage chains used to read "the first number after the clause", unsigned: "return
    for -55 yds" stored 55, and a return with no stated yardage stored its spot -- "return for no gain
    to the Bayl 24" stored 24. ``before_fumble`` also stops at a fumble, for kick, punt and interception
    returns: in "returned by Montel Harris, fumbled, recovered by BC Montel Harris at the BC 7, Montel
    Harris for 18 yards" the 18 yards is the recovery's advance, not the return.
    """
    if before_fumble:
        tail = tail.str.replace(r"(?i)\bfumble.*$", "")
    g = tail.str.replace(r"(?i)\bpenalty\b.*$", "").str.extract_groups(_STATED_YARDS_RE)
    n = g.struct.field("4").cast(pl.Int32)
    return (
        pl.when(g.struct.field("1").is_not_null())
        .then(pl.lit(0, dtype=pl.Int32))
        .when(g.struct.field("5").is_not_null())
        .then(pl.lit(None, dtype=pl.Int32))
        .when(g.struct.field("2").is_not_null() | g.struct.field("3").is_not_null())
        .then(-n)
        .otherwise(n)
    )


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
    disposed = ((pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)).fill_null(False)  # noqa: E712
    flagged = (pl.col("penalty_flag") == True).fill_null(False)  # noqa: E712
    spot = _penalty_team_text().str.extract(r"(?i)\b(\d{1,3} yards? from [^,;]*?\d{1,2} to [^,;]*?\d{1,2})\b", 1)
    text = pl.col("text").fill_null("").str.replace_all(r"\s+", " ").str.strip_chars()
    ruling = text.str.replace_all(_OVERTURNED_NOTE_RE, "").str.replace_all(r' - "[^"]*"', "")
    note_only = text.str.contains("(?i)penalty") & ~ruling.str.contains("(?i)penalty")
    plain = flagged & ~disposed & ~note_only
    one = ruling.str.count_matches("PENALTY") == 1
    clause = ruling.str.extract(r".*PENALTY (.*)$", 1).str.extract(
        r"^(.*?\d{1,3} yards? from [^,;]*?\d{1,2} to [^,;]*?\d{1,2})\b", 1
    )
    bare = text.str.contains(r"^(?:\(\d{1,2}:\d\d\) )?PENALTY\b")
    repeated = plain.shift(-1) & (clause == clause.shift(-1)) & (one & one.shift(-1)) & (bare | bare.shift(-1))
    foul = pl.col("text").str.extract(r"PENALTY ([A-Z][^()]*\([^)]+\))", 1)
    same_foul = pl.col("text").str.contains(foul.shift(-1), literal=True)
    mixed = flagged & disposed & _penalty_enforced()
    both = r"PENALTY ([A-Z][^()#,;]* declined [A-Z][^()#,;\d]*(?:\([^)]*\))?)"
    lead = text.str.extract(both, 1).str.strip_chars()
    listed_again = (
        (plain.shift(-1) & ((spot == spot.shift(-1)) | same_foul)) | (mixed.shift(-1) & (lead == lead.shift(-1)))
    ).fill_null(False)
    return (plain & ~repeated.fill_null(False)) | (mixed & ~listed_again)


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


def _norm_player_name(name) -> str:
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
    int_vec,
    cfb_kickoff_out_of_bounds_spot_expr,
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


def _ot_drive_ep_on(play_df: pl.DataFrame, state: tuple[str, str, str], ep: np.ndarray) -> np.ndarray:
    """``ep`` with each overtime drive row (:func:`ot_drive_rows`) replaced by the drive model at the
    ``state`` columns (yards to goal, down, distance); a row with no yards to goal (the drive model's
    NaN) keeps ``ep``."""
    is_ot = play_df.select(_ot_drive_rows(pl.col("period"), pl.col("season"))).to_series().to_numpy()
    ot_ep = _ot_drive_ep(*(play_df[c].cast(pl.Float64).to_numpy() for c in state))
    # keep ep's dtype (float32) so a game's regulation rows match a run without the override
    return np.where(is_ot & ~np.isnan(ot_ep), ot_ep, ep).astype(ep.dtype)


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


def _pipeline_payload(game_id, pbp_txt: dict, plays: list, adv_box_score=None) -> dict:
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
            "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
            "scoringPlays": np.array(pbp_txt["scoringPlays"]).tolist(),
            "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
            "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
            "videos": np.array(pbp_txt["videos"]).tolist(),
        }
    )
    return payload


def _warn_default_odds(game_id, odds_source, spread, total) -> None:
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


def _warn_default_total(game_id, odds_source, total) -> None:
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


def _warn_period_steps_back(play_df: pl.DataFrame, game_id) -> None:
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


def _reconcile_play_scores(play_df: pl.DataFrame) -> pl.DataFrame:
    """Repair ``homeScore`` / ``awayScore`` before the end markers are dropped and any margin is derived."""
    # An "End of Game" / "End of OT" marker is dropped after this, but it is often the only row
    # that carries the final score: ESPN drops the winning touchdown row from overtime feeds
    # (2021 401301042 ends 23-30 on its last play and 29-30 on the marker; 2024 401628428
    # 38-38 against a 43-41 marker). Carry a marker's higher score back onto the play before
    # it, so the game still ends at its final; a lower score on a marker is a glitch and is
    # ignored.
    marker = pl.col("type.text").str.contains("(?i)end of|(?i)end period")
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


def _ot_second(play_df, team_col: str):
    """Per row: is ``team_col`` second in its overtime period? Null where unknown."""
    if not {"period", "start.pos_team.id", team_col}.issubset(play_df.columns):
        return None
    first = _ot_first_team(play_df.columns)
    return play_df.select(
        pl.when((pl.col("period") >= 5) & first.is_not_null()).then(pl.col(team_col) != first).alias("s")
    )["s"].to_numpy()


def _ot_first_scored(play_df, inclusive: bool = False):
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
    return flags.select(pl.col("s") | (pl.col("any").any().over(keys) & pl.col("second")))["s"].to_numpy()


def _ot_forced(play_df):
    """Per row: must a touchdown in this period be followed by a two-point try? None when unknown."""
    if not {"season", "period"}.issubset(play_df.columns):
        return None
    return _ot_forced_two_point(
        play_df["season"].cast(pl.Float64, strict=False).to_numpy(),
        play_df["period"].cast(pl.Float64, strict=False).to_numpy(),
    )


def _with_ot_second(play_df):
    """``play_df`` plus ``ot_second_possession`` and ``ot_first_scored`` (the fourth-down and two-point surfaces read them)."""
    second = _ot_second(play_df, "start.pos_team.id")
    if second is None:
        return play_df
    # Nullable booleans round-trip through NumPy as objects. Keep them flippable on try rows.
    out = play_df.with_columns(pl.Series("ot_second_possession", second.tolist(), dtype=pl.Boolean))
    first_scored = _ot_first_scored(play_df)
    return out if first_scored is None else out.with_columns(pl.Series("ot_first_scored", first_scored))


def _wp_predict(play_df, model, names, tb_cols, start_cols, end_cols):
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


def _ot_end_state_wp(play_df, naive: bool):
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


#: Standalone try rows. Their start state is a placeholder -- the touchdown's own snap
#: (2nd and 3 at the 3) or down 0 at the 0 or the 100 -- which neither model can score:
#: EP_start is pinned to 0.92 and wp_before is handed over from the touchdown.
_TRY_TYPES = (
    "Extra Point Good",
    "Extra Point Missed",
    "Two-Point Conversion Good",
    "Two-Point Conversion Missed",
    "Two Point Pass",
    "Two Point Rush",
    "Blocked PAT",
    # the defense returning the try for two is still a try: without this the model scored
    # the kicking team's snap from the 3 as first-and-goal (EP ~5.7) and the -2 EP_end made
    # it EPA ~-7.7
    "Defensive 2pt Conversion",
)
#: Clock-stoppage rows: not plays, and they carry no game state of their own. The markers
#: ESPN files ("End Period", "End of Half", "End of Game", "End of Regulation", "Coin Toss")
#: are dropped in __add_downs_data, the untyped ones (_UNTYPED_ADMIN_RE) before the plays
#: are ordered; the EP chain treats the two as stoppages wherever one is left.
_CLOCK_STOPPAGES = ("Timeout", "End Period")
#: A two-point try on its own row, once the processor has typed it (the 2004-13 "2pt Conversion" and the
#: kick-typed or untyped tries are retyped to the first two).
_TWO_POINT_TRY_TYPES = ("Two-Point Conversion Good", "Two-Point Conversion Missed", "Two Point Pass", "Two Point Rush")


def _next(col: pl.Expr, skip: pl.Expr) -> pl.Expr:
    """``col`` on the first row after this one that is not ``skip``."""
    return pl.when(skip).then(None).otherwise(col).backward_fill().shift(-1)


def _penalty_before_try() -> pl.Expr:
    """A penalty walked off between a touchdown and its try: the next row that is not a clock
    stoppage is a try. 2004-13, where the try is its own row ("TD, Penalty, Extra Point
    Good": ~130 rows 2004-06, ~725 2007-13, 2 since); with the clock stoppages, the only
    rows ESPN files there. It is dead-ball: the try's value is pinned whatever the spot.
    """
    t = pl.col("type.text")
    nxt = pl.when(t.is_in(_CLOCK_STOPPAGES)).then(None).otherwise(t).backward_fill().shift(-1)
    return ((t == "Penalty") & nxt.is_in(_TRY_TYPES)).fill_null(False)


#: The text of a try's attempt: "pass attempt failed", "kick attempt good", "two-point conversion pass attempt".
#: "kick attempt good" is the fixtures' penalty-typed PAT (401112489); no fixture words one "extra point" or "PAT",
#: so those are left out.
_TRY_ATTEMPT_TEXT = (
    r"(?i)\b(?:(?:pass|rush|run|kick) attempt (?:failed|successful|good)|two[- ]point (?:\w+ )?conversion)"
)


def _penalty_typed_try() -> pl.Expr:
    """A try ESPN typed "Penalty": the row right after a touchdown (clock stoppages skipped) whose
    text names the attempt (400869817, overtime 2017: "Fourcade, Chase pass attempt failed
    (intercepted), PENALTY USA offside defense ..."). Its state is the try's spot (1st and 3 at the 3),
    so without the pin it read as a snap and counted the try a second time. Every overtime
    period, the two-point shootout included; regulation is left as it was.
    """
    t = pl.col("type.text")
    prev = pl.when(t.is_in(_CLOCK_STOPPAGES)).then(None).otherwise(t).forward_fill().shift(1)
    attempt = pl.col("text").str.contains(_TRY_ATTEMPT_TEXT)
    return ((pl.col("period") >= 5) & (t == "Penalty") & prev.str.contains("Touchdown") & attempt).fill_null(False)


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


def _first_shootout_period() -> pl.Expr:
    """Season-specific first shootout period, null before the rule existed."""
    shootout_from = pl.lit(None, dtype=pl.Int64)
    for first_season, first_period in OT_SHOOTOUT_FROM_PERIOD:
        shootout_from = pl.when(pl.col("season") >= first_season).then(first_period).otherwise(shootout_from)
    return shootout_from


def _ot_no_touchdown_before(columns) -> pl.Expr:
    """Overtime rows where a try row is a two-point shootout attempt, not a touchdown's try.

    The season's rule set (:data:`~sportsdataverse.cfb.model_vars.OT_SHOOTOUT_FROM_PERIOD`)
    decides: none before 2019; in 2019-20 every period from the fifth overtime (period 9) on,
    from 2021 every period from the third (period 7) on. ESPN's period label is not reliable
    in overtime, so a shootout-era row labeled earlier also counts when its last play
    (dead-ball rows skipped) was not a touchdown: 401628439 (2024) files its attempts as
    period 5. And a row labeled inside the shootout counts even after a touchdown, which
    ESPN files out of order (401112489's winning try, period 10, follows the two
    second-overtime touchdowns). A touchdown ESPN typed as the play ("... fumbled, recovered
    by Navy Jake Zuzek in the end zone for a TD", typed "Rush", 322802005 in overtime)
    counts by its text.
    """
    dead = pl.col("type.text").is_in(_CLOCK_STOPPAGES) | _penalty_before_try()

    def last(col: str) -> pl.Expr:
        return pl.when(dead).then(None).otherwise(pl.col(col)).forward_fill().shift(1)

    last_td = last("type.text").str.contains("(?i)touchdown").fill_null(False)
    if "td_play" in columns:
        last_td = last_td | (last("td_play") == True).fill_null(False)  # noqa: E712
    shootout_from = _first_shootout_period()
    period = pl.col("period.number")
    in_shootout = (period >= 5) & ((period >= shootout_from) | ~last_td)
    return shootout_from.is_not_null() & in_shootout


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


def _ot_shootout_state_wp(play_df, naive: bool):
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


def _tied_ot_handoff(df: pl.DataFrame) -> pl.Expr:
    """Require consecutive overtime rounds and a confirmed tie on the next snap (401862694805)."""
    required = {"period.number", "start.homeScore", "start.awayScore", "end.homeScore", "end.awayScore"}
    # A period assigned to the score alone can split a drive (401404157).
    # Keep the existing order diagnostic and never bridge a reversing feed.
    if not required <= set(df.columns) or not df["period.number"].is_sorted():
        return pl.lit(False)
    timeout = pl.col("type.text") == "Timeout"
    period = pl.col("period.number")
    return (
        (period >= 5)
        & (_next(period, timeout) == period + 1)
        & (pl.col("end.homeScore") == pl.col("end.awayScore"))
        & (_next(pl.col("start.homeScore"), timeout) == pl.col("end.homeScore"))
        & (_next(pl.col("start.awayScore"), timeout) == pl.col("end.awayScore"))
    ).fill_null(False)


def _apply_wp_derivation(play_df, wp_before_raw, wp_touchback_raw, wp_after_raw, suffix="", wp_after_flip_raw=None):
    """Apply the win-probability game-logic derivation to a set of raw model
    predictions, writing suffixed output columns. With ``suffix=""`` this emits
    the canonical ``wp_before`` / ``wp_after`` / ``wpa`` (+ home/away/def) columns;
    with ``suffix="_naive"`` it emits the spread-free analogues. The adjustment
    chain (kickoff touchback, end-of-half, change-of-possession, end-of-game) is
    model-independent, so spread and naive share it verbatim.
    """
    wb = f"wp_before{suffix}"
    wt = f"wp_touchback{suffix}"
    wa = f"wp_after{suffix}"
    dwb = f"def_wp_before{suffix}"
    hwb = f"home_wp_before{suffix}"
    awb = f"away_wp_before{suffix}"
    lwb = f"lead_wp_before{suffix}"
    lwb2 = f"lead_wp_before2{suffix}"
    dwa = f"def_wp_after{suffix}"
    hwa = f"home_wp_after{suffix}"
    awa = f"away_wp_after{suffix}"
    wpa = f"wpa{suffix}"
    # B5: the penalty-assessed-on-kickoff play takes the touchback wp_before too
    # (0.36-live L5095), alongside the existing kickoff_vec substitution. The flag is
    # only present on the full-pipeline frame; guard on its presence so the helper
    # stays callable on a minimal synthetic frame (kickoff-only fallback).
    touchback_mask = pl.col("type.text").is_in(kickoff_vec)
    if "penalty_assessed_on_kickoff" in play_df.columns:
        touchback_mask = touchback_mask.or_(pl.col("penalty_assessed_on_kickoff") == True)
    # Game-ender win-prob (the two status_type_completed branches below) must reflect
    # the END-possession team's actual final score, not pos_score_diff_end. On a
    # possession-flipping final play whose type is absent from end_change_vec (notably
    # a SAFETY), pos_score_diff_end stays in the pos_team perspective while the
    # home/away mapping keys off end.pos_team.id -> the losing team wrongly gets 1.0.
    # Deriving the winner from the absolute end score relative to end.pos_team.id is
    # perspective-consistent with that mapping and changes no model feature.
    # Guard: synthetic test frames omit end.homeScore/end.awayScore; fall back to
    # pos_score_diff_end so those tests remain valid (status_type_completed=False
    # means the game-ender branches never fire on synthetic data anyway).
    if "end.homeScore" in play_df.columns and "end.awayScore" in play_df.columns:
        # B7: stated from the START-possession team's point of view, because that is
        # the perspective wp_after carries everywhere else (see the mapping below).
        # The game-ender branches are the only ones that would otherwise be written in
        # the END team's terms, and on a possession-flipping final play -- a safety, a
        # pick six -- the two differ.
        end_team_score_diff = (
            pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("end.homeScore").cast(pl.Int64) - pl.col("end.awayScore").cast(pl.Int64))
            .otherwise(pl.col("end.awayScore").cast(pl.Int64) - pl.col("end.homeScore").cast(pl.Int64))
        )
    else:
        end_team_score_diff = pl.col("pos_score_diff_end")

    # The game's last play: a game that ends on a Timeout row ends on the play before it (C-NF-12),
    # which ends the game whatever WP the trailing Timeout row was scored at.
    real_play = pl.col("type.text").fill_null("") != "Timeout"
    last_play_number = pl.when(real_play).then(pl.col("game_play_number")).max()

    # Dead-ball rows between a touchdown and its try: the clock stoppages and a penalty
    # walked off before the try. The penalty inherits the touchdown's end state like a
    # timeout, instead of the model's placeholder (282710130: the touchdown ends at 0.081,
    # the penalty started at 0.799).
    t = pl.col("type.text")
    dead_ball = t.is_in(_CLOCK_STOPPAGES) | _penalty_before_try()

    def _last_play(col: str) -> pl.Expr:
        # ``col`` on the last row before this one that is not a dead-ball row
        return pl.when(dead_ball).then(None).otherwise(pl.col(col)).forward_fill().shift(1)

    # The touchdown before a try row is the last play before it that is not a dead-ball
    # row. What it hands over is its end state scored for its END team: the model's
    # own end prediction when it kept its frame, and the end view restated with the end
    # team's margin (``_wa_flip``, as B14 uses it) when ESPN flipped a scoring play's
    # end.team to the scorer -- a pick-six, a punt or fumble return. The plain end view of
    # such a row is the scorer at its own 1 trailing by the lead it just took.
    td_start, td_end = _last_play("start.pos_team.id"), _last_play("end.pos_team.id")
    td_kept_frame = td_start == td_end
    td_flipped_score = (
        (td_start != td_end)
        & (_last_play("scoringPlay") == True)  # noqa: E712
        # a two-point try of an overtime shootout is a scoring play whose end team is the
        # next team to try; it is not a touchdown to hand over from
        & ~_last_play("type.text").is_in(_TRY_TYPES)
    )
    td_wp_after = pl.when(td_kept_frame).then(_last_play(wa)).otherwise(_last_play(f"_wa_flip{suffix}"))
    # The row takes it when it is a try of the touchdown's end team, or a clock stoppage
    # just before a try when either the stoppage or the try is that team's. ESPN credits a
    # stoppage to either team, so the value is restated for the stoppage's own team.
    team = pl.col("start.pos_team.id")
    before_try = dead_ball & _next(t, dead_ball).is_in(_TRY_TYPES)
    takes_over = (t.is_in(_TRY_TYPES) & (td_end == team)) | (
        before_try & ((td_end == team) | (td_end == _next(team, dead_ball)))
    )
    # A try ESPN typed as a snap or a penalty (400548445: a two-point "pass incomplete" after the
    # touchdown; 401636876: a "Penalty" two-point attempt) takes over too. Unpinned, its board was the
    # model's placeholder, and once wp_after chained the touchdown and its try traded about 0.6 of WPA.
    # It follows a scoring touchdown in its period and is neither a typed try nor a kickoff: a "Penalty"
    # whose text names the attempt, or a row of the touchdown's end team snapped from the try spot or
    # named as an attempt. The spot keeps out the next possession's first snap, which ESPN files under
    # the same overtime period (401643724: Hankerson's run from the 25).
    if {"text", "period.number", "start.yardsToEndzone"} <= set(play_df.columns):
        at_try = pl.col("start.yardsToEndzone").is_in([2, 3]) | pl.col("text").str.contains(_TRY_ATTEMPT_TEXT)
        untyped_try = (
            _last_play("type.text").str.contains("Touchdown")
            & (_last_play("scoringPlay") == True)  # noqa: E712
            & (_last_play("period.number") == pl.col("period.number"))
            & ~dead_ball
            & ~t.is_in(list(_TRY_TYPES) + list(kickoff_vec))
            & ~pl.col("text").str.contains("(?i)kick ?off")  # a kickoff ESPN typed "Fumble" (401754610)
            & pl.when(t == "Penalty")
            .then(pl.col("text").str.contains(_TRY_ATTEMPT_TEXT))
            .otherwise((team == td_end) & at_try)
        ).fill_null(False)
        takes_over = takes_over | untyped_try
    # An overtime shootout attempt (``_ot_no_touchdown_before``: the season's rule set,
    # ``model_vars.OT_SHOOTOUT_FROM_PERIOD``) is not a try after a touchdown, typed or not. ESPN often
    # leaves its team empty and the fill copies the previous attempt's (401282146: Finley's and Young's
    # attempts both 333), so each attempt took the other team's end state (17 of 31 pairs).
    if "period.number" in play_df.columns:
        takes_over = takes_over & ~_ot_no_touchdown_before(play_df.columns)
    # A try hands over the same way: its wp_after is the next row's wp_before, restated for
    # the try's team. After a try the next row is the kickoff (or the penalty walked off on
    # it), whose wp_before is the receiver's touchback view; a try that ends a half hands to
    # the second-half kickoff, the board at the break. The model's own end state scored
    # ESPN's placeholder for the try's end (down -1, 70 yards out). An overtime try is
    # followed by the next possession's snap, not a kickoff, and keeps it.
    stoppage = t.is_in(_CLOCK_STOPPAGES)
    # A penalty walked off on the kickoff spot after the try (282432641: "Extra Point
    # Missed", "Penalty", "Kickoff", all 8:32) is dead-ball the same way: the try hands
    # to the kickoff through it, and the penalty row sits on that board.
    # every penalty in a run walked off before the kickoff (a stoppage may sit between them)
    penalty_before_kick = (t == "Penalty") & _next(touchback_mask.fill_null(False), stoppage | (t == "Penalty"))
    skip_after_try = stoppage | penalty_before_kick
    # the kickoff's wp_before as it will stand once the touchback overlay below has run
    kick_team = _next(team, skip_after_try)
    kick_wb = _next(pl.when(touchback_mask).then(pl.col(wt)).otherwise(pl.col(wb)), skip_after_try)
    # A made field goal hands over the same way: the kicking team kicks off next. Its own
    # end state is the kicker's snap at the spot with the points counted -- a team that
    # has the ball -- which the model read as possession: 11.0% of 2025's made field
    # goals missed the next row's board by more than 5 points, up to 50 late in the
    # fourth (Louisville's tying kick in 401754554 published +30.9%; the board says +3.4).
    try_to_kickoff = (
        (t.is_in(_TRY_TYPES) | penalty_before_kick | (t == "Field Goal Good"))
        & _next(touchback_mask.fill_null(False), skip_after_try)
        & team.is_not_null()
        & kick_team.is_not_null()
    )
    kick_board = pl.when(kick_team == team).then(kick_wb).otherwise(1 - kick_wb)
    # the team of the row lead_wp_before is read from (EX-3.4-b: never a Timeout row)
    lead_team = _next(team, t == "Timeout")
    # its period and half: a board carries across a quarter of one half, not into another overtime period
    # (401112489 files a sixth-overtime attempt right after a second-overtime touchdown)
    # (a minimal frame without period.number/half, as the unit tests build, chains everywhere)
    lead_same_stretch = (
        _in_same_half(lambda c: _next(pl.col(c), t == "Timeout")) | _tied_ot_handoff(play_df)
        if {"period.number", "half"} <= set(play_df.columns)
        else pl.lit(True)
    )
    # and the next real row has a board of its own: _next back-fills nulls, so without this a row
    # before a board-less row would borrow a later row's board but restate it for the next row's team
    lead_has_board = _next(pl.col(wb).is_not_null(), t == "Timeout")
    # A penalty before a shootout attempt carries the upcoming attempt's board, just
    # like a timeout. Otherwise 401866418877 borrows a penalty's placeholder WP and
    # the successful two-point rush loses 42 percentage points for the scoring team.
    shootout_penalty = (
        _penalty_before_try() & _ot_no_touchdown_before(play_df.columns)
        if "period.number" in play_df.columns
        else pl.lit(False)
    )

    return (
        play_df.with_columns(
            # NaN = a value deliberately left unknown (_ot_shootout_state_wp's impossible scores)
            pl.lit(wp_before_raw).fill_nan(None).alias(wb),
            pl.lit(wp_touchback_raw).alias(wt),
            pl.lit(wp_after_raw).fill_nan(None).alias(wa),
            # kept aside: the model's own end-state WP, for the one row that has no
            # next play to borrow from (B14 below)
            pl.lit(wp_after_raw).fill_nan(None).alias(f"_wa_raw{suffix}"),
            pl.lit(wp_after_flip_raw if wp_after_flip_raw is not None else wp_after_raw).alias(f"_wa_flip{suffix}"),
        )
        .with_columns(
            pl.when(touchback_mask)
            .then(pl.col(wt))
            # A try row starts where the touchdown ended: row N's wp_after is row N+1's
            # wp_before within a possession. The model read the try's placeholder start
            # as a live snap at the 3 and ran 0.04 above the touchdown's end state (the
            # board with the TD counted, the other team about to receive) on 2014-26
            # tries, 0.14 in 401234597. A timeout between the two scores the same
            # placeholder, so it inherits too, stated for its own team. After a return or
            # defensive touchdown the try is the end team's, and the touchdown's own wp_after
            # (borrowed from the next row below) is this value restated for the team that
            # gave up the score. The NFL twin (nfl/ep_wp.py) does the same.
            .when(takes_over & (td_kept_frame | td_flipped_score) & team.is_not_null())
            .then(pl.when(team == td_end).then(td_wp_after).otherwise(1 - td_wp_after))
            .when(penalty_before_kick & kick_team.is_not_null())
            .then(kick_board)
            .otherwise(pl.col(wb))
            .alias(wb),
        )
        .with_columns(
            # ACC-0304: an overtime Timeout row is filed under whichever team called it, with the
            # start state of the row before, so the overtime rules value a stale, often impossible
            # state: 401677087's three "Timeout San José State" rows before the first overtime snap
            # read 0.94 / 0.89 / 0.92 between a 0.50 horn and a 0.51 first snap (27 of 281 overtime
            # Timeout rows in 2014-25 sat more than 0.10 off the next snap's board). The row is a
            # stoppage: it takes the next real snap's board in its period, restated for its team. Its
            # WPA stays 0 (wp_after = wp_before below) and the chain already reads past it.
            # A regulation Timeout is the same stoppage and takes the next snap's board in its half:
            # the booster scored its stale start (often the previous play's, at the previous clock),
            # and in the 404 reprocessed 2014-25 overtime games 44 of the 3,192 regulation Timeout rows with
            # a next snap in the same quarter sat more than 0.10 off its board, up to 0.62 (401012878, 1:46 left).
            pl.when(
                ((t == "Timeout") | shootout_penalty)
                & lead_has_board
                & lead_same_stretch
                & lead_team.is_not_null()
                & team.is_not_null()
            )
            .then(
                pl.when(lead_team == team)
                .then(_next(pl.col(wb), t == "Timeout"))
                .otherwise(1 - _next(pl.col(wb), t == "Timeout"))
            )
            # A game in progress whose newest row is that Timeout has no next snap yet and keeps the row's
            # own value until it posts: ESPN usually stamps the Timeout with the coming snap's start state
            # (the previous snap's board is further off: > 0.10 on 57 of 252 such 2014-25 rows).
            .otherwise(pl.col(wb))
            .alias(wb),
        )
        .with_columns(
            (1 - pl.col(wb)).alias(dwb),
        )
        .with_columns(
            pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col(wb))
            .otherwise(pl.col(dwb))
            .alias(hwb),
            pl.when(pl.col("start.pos_team.id") != pl.col("homeTeamId"))
            .then(pl.col(wb))
            .otherwise(pl.col(dwb))
            .alias(awb),
        )
        .with_columns(
            # EX-3.4-b: the board a play hands to is the next real row's; a Timeout row is
            # filed under the team that called it with the stale start state of the play
            # before (401856679: the interception read OU's pre-pick board, 0.52, not 0.37);
            # lead_wp_before2 is the real row after that. Only Timeout rows are skipped, not
            # _CLOCK_STOPPAGES: the End Period / End of Half branches below read that row's board.
            _next(pl.col(wb), pl.col("type.text") == "Timeout").alias(lwb),
            _next(_next(pl.col(wb), pl.col("type.text") == "Timeout"), pl.col("type.text") == "Timeout").alias(lwb2),
        )
        .with_columns(
            # a stoppage just before a try took the touchdown's wp_after above and does not move it
            pl.when(pl.col("type.text").is_in(["Timeout"]) | before_try)
            .then(pl.col(wb))
            .when(
                (pl.col("status_type_completed") == True)
                .and_(
                    (pl.col("lead_play_type").is_null()).or_(
                        pl.col("game_play_number") == last_play_number,
                    ),
                )
                .and_(end_team_score_diff > 0),
            )
            .then(1.0)
            .when(
                (pl.col("status_type_completed") == True)
                .and_(
                    (pl.col("lead_play_type").is_null()).or_(
                        pl.col("game_play_number") == last_play_number,
                    ),
                )
                .and_(end_team_score_diff < 0),
            )
            .then(0.0)
            # left unknown on purpose: not borrowed from a later row past the null boards
            .when(pl.lit(wp_after_raw).is_nan())
            .then(None)
            .when(try_to_kickoff)
            .then(kick_board)
            # the play that ends a half borrows the next real play's wp_before, past a Timeout
            # row (C-NF-12): 401761665's timeout before overtime is filed to the other team.
            # Keyed on that play's team either way, as cfbfastR does (create_wpa_naive.R
            # wpa_base_nxt_ind / wpa_change_nxt_ind on lead_pos_team2), not on this play's own
            # possession change (R832-6: 401858224's tying field goal kept its team and took
            # the model's 0.476, not 1 - overtime's first wp_before, 0.498).
            .when(
                (pl.col("end_of_half") == True)
                .and_(pl.col("start.pos_team.id") == lead_team)
                .and_(pl.col("type.text") != "Timeout"),
            )
            .then(pl.col(lwb))
            .when(
                (pl.col("end_of_half") == True)
                .and_(pl.col("start.pos_team.id") != lead_team)
                .and_(pl.col("type.text") != "Timeout"),
            )
            .then(1 - pl.col(lwb))
            .when(
                (pl.col("end_of_half") == True)
                .and_(pl.col("start.pos_team_receives_2H_kickoff") == False)
                .and_(pl.col("type.text") == "Timeout"),
            )
            .then(pl.col(wa))
            .when(
                (pl.col("lead_play_type").is_in(["End Period", "End of Half"])).and_(
                    pl.col("change_of_pos_team") == False,
                ),
            )
            .then(pl.col(lwb))
            .when(
                (pl.col("lead_play_type").is_in(["End Period", "End of Half"])).and_(
                    pl.col("change_of_pos_team") == True,
                ),
            )
            .then(1 - pl.col(lwb))
            # B6: the flip below converts lead_wp_before -- which is stated in the
            # NEXT play's possession perspective -- into this row's perspective. That
            # is only a conversion when the next play really is the other team's
            # possession. It usually is: on a punt or a turnover, lead_pos_team is the
            # end possession team, so 1 - lead_wp_before is correct, and 97.0% of the
            # 36,591 rows reaching this branch across 2022-24 are that case.
            #
            # The other 2.4% (867 rows) have lead_pos_team == start.pos_team.id -- the
            # next row belongs to the SAME possession this row started with, so
            # lead_wp_before is already in this row's perspective and flipping it
            # returns the complement. A penalty on a kickoff that forces a re-kick is
            # the clearest generator: the re-kick row carries the kicking team again,
            # and 30.6% of re-kick kickoff penalties came out flipped against 0.25% of
            # the rest. Punts (390) and missed field goals (94) dominate by count.
            #
            # Left uncorrected these are not small errors. 515 of the 867 published a
            # |WPA| above 0.5 -- wp 0.020 -> 0.982 on an unsportsmanlike-conduct flag --
            # and the subset's mean WPA sat at +0.145 where WPA should center on zero.
            # Taking lead_wp_before unflipped leaves 6 above 0.5 and a mean of +0.011.
            #
            # Scoring plays follow the same rule (the NFL twin in nfl/ep_wp.py already
            # does). They used to take lead_wp_before unflipped, which only holds when
            # the next row is the start team's: the kickoff after a defensive touchdown.
            # After a defensive two-point conversion the TD team kicks off, so the next
            # row is the returner's; in 401858228 that published wp 0.999 -> 0.003 on a
            # 24 -> 22 point lead. A safety's free kick and a defensive score's own try
            # row are the same case: on a 311-game sample the 23 such rows (12 of them
            # safeties) went from mean |WPA| 0.72, 16 above 0.5, to 0.05 and none.
            .when(
                (pl.col("start.pos_team.id") != pl.col("end.pos_team.id")).and_(
                    lead_team == pl.col("start.pos_team.id"),
                ),
            )
            .then(pl.col(lwb))
            .when(pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
            .then(1 - pl.col(lwb))
            # ACC-0222: every other play hands over too, as the NFL does (nflfastR: wpa = lead wp - wp).
            # The model's own end state read ESPN's end block, which on 9-13% of plays is not the next
            # snap's start (spot, clock, a dead-ball row between), so per-game WPA summed to the result
            # only on average. The next real play's board, restated for this play's team, makes it telescope.
            .when(lead_has_board & lead_team.is_not_null() & team.is_not_null() & lead_same_stretch)
            .then(pl.when(lead_team == team).then(pl.col(lwb)).otherwise(1 - pl.col(lwb)))
            .otherwise(pl.col(wa))
            .alias(wa),
        )
        .with_columns(
            # B14: the most recent play of a game IN PROGRESS. Every possession-change
            # branch above borrows the NEXT play's wp_before, and the last row of a
            # live game has no next play yet, so wp_after -- and with it wpa and the
            # home/away exports -- came out null and rendered as 0.0% on the site,
            # on exactly the row people are looking at ("4th & 1, turnover on downs:
            # WP after 0.0%, WPA 0.0%"). The game-ender branches do not apply; the
            # game is not complete.
            #
            # The raw end-state prediction is NOT usable here as it stands. Its
            # features are end-perspective except end.pos_score_diff, which is the
            # START team's, so on a possession change the model scores an
            # inconsistent row -- measured against the lead-derived value on six
            # games across 2005-2026, raw and its complement both miss by 0.15-0.79.
            # Restating the score differential as -end.pos_score_diff makes the row
            # consistent, and the complement of THAT lands within 0.001-0.03 on
            # ordinary turnovers (the residual misses are Timeouts and re-kick
            # penalties, where the lead-derived value is the questionable side).
            # Rows with no possession change keep the raw value, as .otherwise does.
            pl.when(
                pl.col(wa)
                .is_null()
                .and_(pl.col(lwb).is_null())
                .and_(pl.col("status_type_completed") != True)
                .and_(pl.col(f"_wa_flip{suffix}").is_not_null())
                .and_(pl.lit(wp_after_raw).is_not_nan()),  # a shootout attempt left unknown stays unknown
            )
            .then(
                pl.when(pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
                .then(1 - pl.col(f"_wa_flip{suffix}"))
                .otherwise(pl.col(f"_wa_raw{suffix}")),
            )
            .otherwise(pl.col(wa))
            .alias(wa),
        )
        .drop([f"_wa_raw{suffix}", f"_wa_flip{suffix}"])
        .with_columns(
            (1 - pl.col(wa)).alias(dwa),
        )
        .with_columns(
            # B7: wp_after is stated in the START-possession team's perspective, so the
            # home/away split must key off start.pos_team.id. It keyed off
            # end.pos_team.id -- the same team on most plays, the OTHER team on every
            # possession change -- so home_wp_after and away_wp_after came out
            # complemented on exactly those rows.
            #
            # Measured against the identity that home WP at the end of a play equals
            # home WP at the start of the next, over published 2023-24:
            #
            #   group                       n         end-map   start-map
            #   possession unchanged        289,741    0.0061     0.0061   (same team)
            #   changed + non-scoring        24,332    0.6797     0.0099
            #   changed + scoring               654    0.6131     0.1475
            #   changed + onside kick            11    0.6824     0.1271
            #   end of half                   1,859    0.0929     0.0072
            #
            # 17,125 of the 24,332 possession-change non-scoring rows were off by more
            # than 0.5. wpa never showed it: that is wp_after minus wp_before, and both
            # sit in the same perspective, so the error cancels there and surfaces only
            # in the home/away exports.
            pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col(wa))
            .otherwise(pl.col(dwa))
            .alias(hwa),
            pl.when(pl.col("start.pos_team.id") != pl.col("homeTeamId"))
            .then(pl.col(wa))
            .otherwise(pl.col(dwa))
            .alias(awa),
        )
        .with_columns(
            (pl.col(wa) - pl.col(wb)).alias(wpa),
        )
    )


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


def _timeout_initials_side(row) -> str | None:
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


def _timeout_team_side(row) -> str | None:
    """ "home" / "away" for a timeout token that no team name part contains, else None.

    Older feeds shorten the name -- "CENTRAL MICH", "WESTRN MICHIGAN", "NORTHERNIL", "UL LAFAYETTE",
    "GA SOUTHERN" -- so the token is scored like a penalty team token (exact, prefix, consonant
    skeleton, derived initialism against both teams' abbreviation / location / name) and charged
    only to a strict winner; a tie stays unmatched.
    """
    return _token_side(_squash_team(row["_timeout_token"]), row)


def _timeout_team_match_len(names) -> pl.Expr:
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


def _squash_team(s):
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


def _team_alias_initialisms(name):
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


def _team_candidates(row):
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


def _resolve_team_side(tok, home, away, home_alias, away_alias):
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


def _spelled_side(tok: str, row: dict) -> str | None:
    """ "home" / "away" for a token that is one school's payload spelling, letter for letter ("FLORIDAST" is Florida
    State's), else None. "both" when it spells both."""
    home, away, _, _ = _team_candidates(row)
    spellings = _school_spellings(tok)
    hit_h, hit_a = not spellings.isdisjoint(home), not spellings.isdisjoint(away)
    return "both" if hit_h and hit_a else "home" if hit_h else "away" if hit_a else None


def _code_side(tok: str, row: dict) -> str | None:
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


def _exact_side(tok: str, row: dict) -> str | None:
    """ "home" / "away" for a token that spells one school or, failing that, is its code; else None."""
    side = _spelled_side(tok, row) or _code_side(tok, row)
    return None if side == "both" else side


def _run_side(words: list[str], row: dict) -> str | None:
    """The side of the longest leading run of two or more ``words`` that names one school exactly, else None."""
    for k in range(len(words), 1, -1):
        if side := _exact_side(_squash_team(" ".join(words[:k])), row):
            return side
    return None


def _token_side(tok: str, row: dict) -> str | None:
    """ "home" / "away" / None for one squashed team token: an exact spelling or code first, else the scored match."""
    return _exact_side(tok, row) or _resolve_team_side(tok, *_team_candidates(row))


#: The enforcement spot: "to the FlaSt 23", "to LOUISVILLE38", "to the 50 yard line".
#: The team class must exclude digits -- a greedy [A-Za-z0-9]* swallows the leading
#: digit of the yardline, turning "to the FLORIDAST13" into team "FLORIDAST1" at the
#: 3-yard line. That single character cost 85 points of agreement while developing
#: this (12.4% -> 97.3% against end.yardsToEndzone on no-play penalties).
_PENALTY_SPOT_RE = re.compile(r"(?i)\bto\s+(?:the\s+)?([A-Za-z][A-Za-z.'&-]*)\s*(\d{1,2})\b")
_PENALTY_SPOT_MID_RE = re.compile(r"(?i)\bto\s+the\s+50\s+yard\s+line\b")


def _spot_from_text(txt, row):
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
    # on Syrac 25.") are no snap and get no down or spot. They keep the flag: the series logic leans on
    # a note to split two possessions ESPN filed under one drive id (323290201)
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


def _parse_return_spot(row):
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


def _parse_penalty_spot(row):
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


def _is_plain_word(tok):
    """A capitalized lower-case word ("Omar", "Tenn"), as opposed to a vendor code ("AlbSt", "SFLA")."""
    return len(tok) > 1 and tok[0].isupper() and tok[1:].islower()


def _recovery_abbrev_side(token: str, row: dict, *, plain: bool, paren: bool) -> str | None:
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


def _recovery_token_side(tok, row, *, paren=False):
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

    def score(cands, mascot):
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


def _interference_side(row: dict, text: str, start: int) -> str | None:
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


def _standing_recoveries(sides: list[str | None], row: dict) -> list[str | None]:
    """``sides`` without the recoveries of the team penalized for kick-catch interference."""
    text = row["_clean_text"]
    if not text or not (match := _CATCH_INTERFERENCE_RE.search(text)):
        return sides
    penalized = _interference_side(row, text, match.start())
    return [None if side == penalized else side for side in sides]


def _parse_recovery_sides(row):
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
    sides = []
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


def _jersey_key(jersey, first, last, *, initial=True):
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


def _qb_hurrier_cols():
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


def _box_recoverer_side(text, start, box_sides):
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


def _recovery_sides_by_recoverer(box_sides):
    """``_parse_recovery_sides``, with each clause's side taken from its recoverer's box-score team.

    ESPN's "recovered by <TEAM> <Name>" token is not reliable: on 401752674 (2025) it reads CARK for
    two Missouri recoveries, which turned an own recovery into a turnover and a turnover into an own
    recovery. The recoverer is a named athlete, and the box score (in the summary, so offline
    rebuilds have it too) says which team he played for. The text token stays the fallback for a
    recoverer the box score does not list, or lists on both sides.
    """

    def parse(row):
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


def _two_word_school_side(run, row):
    """ "home" / "away" when a two-word run spells one side's school name, else None.

    The run must fit inside the school name -- as a prefix, or letter by letter with the
    same initial -- so "EASTRNMICHIGAN" is Eastern Michigan while "TROYSMITH" is no team.
    """
    u = _squash_team(run)
    home, away, _, _ = _team_candidates(row)

    def fits(cands):
        return any(x and x[0] == u[0] and (x.startswith(u) or _is_char_subseq(u, x)) for x in cands[1:3])

    hit_h, hit_a = fits(home), fits(away)
    if hit_h == hit_a:
        return None
    return "home" if hit_h else "away"


def _penalty_run_side(words: list[str], direction: str, row: dict) -> str | None:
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


def _parse_penalty_team_side(row):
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
            if side := _penalty_run_side(words, direction, row):
                return side
    return None


_SPOT_TOKEN_RE = r"(?:([A-Za-z][A-Za-z&.\-]*(?: [A-Za-z][A-Za-z&.\-]*)?)\.? ?)?(\d{1,2})\b"
_CATCH_SPOT_RE = r"(?i)(?:caught at|thrown to) (?:the )?" + _SPOT_TOKEN_RE
_END_SPOT_RE = r"(?i)to the " + _SPOT_TOKEN_RE


def _spot_key(abbr: pl.Expr) -> pl.Expr:
    """Normalize a text abbreviation for matching: upper-case, no spaces or dots."""
    return abbr.str.to_uppercase().str.replace_all(r"[ .]", "")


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


def _ot_matched(earlier: list[tuple], later: list[tuple]) -> int:
    """How many of ``earlier`` pair off with a distinct one of ``later`` (equal, None never pairs)."""
    count = _Counter(c for c in later if c is not None)
    return sum(min(n, count[c]) for c, n in _Counter(c for c in earlier if c is not None).items())


def _overtime_refilings(df: pl.DataFrame) -> list[tuple[list[int], list[int]]]:
    """Each stale overtime filing in ``df``: ``(rows it drops, later snaps that witness it)``, as row positions.

    The rule of :func:`_drop_overtime_refilings`, which drops the first list; the play invariants
    (``sportsdataverse.validation.pbp_invariants``) excuse those rows only while the second list is in the
    frame. A filing is the rows of one ESPN drive under one overtime label. Its snaps (not a first down at the
    25, where every overtime possession opens, nor a try, timeout or end-of-period row) pair off one to one
    with snaps of the same drive under a later label. Two pairs that agree on the state and on the play's
    words, or one if the filing has one snap, make the filing a copy. One ESPN drive can hold a team's real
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
        # a null key never twins (see the self-join in _drop_espn_play_copies)
        .drop_nulls(_OT_REFILING_KEY)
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
        filings.setdefault((state[0], label), []).append(pos)

    def witnesses(filing: tuple, key: dict, needed: int) -> list[int] | None:
        """The later snaps ``filing``'s snaps pair off with on ``key``, if ``needed`` of them do."""
        earlier = [key[p] for p in filings[filing]]
        after = [pos for pos, label, state, _, _ in snaps if state[0] == filing[0] and label > filing[1]]
        if _ot_matched(earlier, [key[p] for p in after]) < needed:
            return None
        return [p for p in after if key[p] is not None and key[p] in earlier]

    stale = {f: w for f, own in filings.items() if (w := witnesses(f, by_words, min(len(own), 2))) is not None}
    copied_labels = {label for _, label in stale}
    stale |= {
        f: w
        for f, own in filings.items()
        if f not in stale and f[1] in copied_labels and len(own) == 1 and (w := witnesses(f, by_score, 1)) is not None
    }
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


def _dd_key(text) -> tuple | None:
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


def _ordered_scoring_span(order, drive, period, time, a, b):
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


def _full_ot_possession(df, drive, group) -> bool:
    if not group or len({drive[i] for i in group}) != 1:
        return False
    first = group[0]
    return df["start.down"][first] == 1 and df["start.yardsToEndzone"][first] == 25


def _anchor_regulation_kicks(df, stop, period, drive, team, scoring) -> list[int] | None:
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


def _verified_ot_ledger(df, summary, order, scoring, offenses) -> bool:
    ids = df["id"].to_list()
    events = [i for i in order if scoring[i]]
    if len(set(ids)) != len(ids) or [str(ids[i]) for i in events] != [str(s.get("id")) for s in summary]:
        return False
    teams = [str(df[key][0]) for key in ("homeTeamId", "awayTeamId")]
    if set(map(str, offenses)) != set(teams):
        return False
    board = (0, 0)
    for index, event in enumerate(summary):
        if index == len(summary) - 2 and board[0] != board[1]:
            return False
        scorer = str((event.get("team") or {}).get("id"))
        kind = (event.get("scoringType") or {}).get("abbreviation")
        if scorer not in teams or kind not in ("TD", "FG"):
            return False
        if _summary_gain(event, board, teams.index(scorer), 3, kind == "TD") is None:
            return False
        board = (event["homeScore"], event["awayScore"])
    return board == (df["homeFinalScore"][0], df["awayFinalScore"][0])


def _order_game_plays(plays: pl.DataFrame, summary: list | None = None) -> pl.DataFrame:
    """Repair the feed before assigning a stable number to each surviving play."""
    # An untyped marker can anchor a play in the wrong place (401752914's extra point).
    untyped_admin = pl.col("type.text").is_null() & pl.col("text").fill_null("").str.contains(_UNTYPED_ADMIN_RE)
    ordered = _sort_plays_ot_aware(plays.filter(~untyped_admin), summary)
    deduped = _drop_overtime_refilings(_drop_espn_play_copies(ordered))
    unique = _drop_refiled_plays(deduped)
    return _number_unique_plays(_restore_failed_shootout_attempts(unique))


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
from sportsdataverse.football.box import _home_first, _ordered_rows  # noqa: E402
from sportsdataverse.football.box import _avg_start_ep, _first_down_box, _first_down_created  # noqa: E402
from sportsdataverse.football.box import _one_name_per_player  # noqa: E402
from sportsdataverse.football.box import build_defensive_players_box as _build_defensive_players_box  # noqa: E402
from sportsdataverse.football.box import build_specialists_box as _build_specialists_box  # noqa: E402
from sportsdataverse.football.box import fill_missing as _fill_missing  # noqa: E402
from sportsdataverse.football.espn_box import espn_passes_defended as _espn_passes_defended  # noqa: E402
from sportsdataverse.football.espn_box import parse_espn_player_box as _parse_espn_player_box  # noqa: E402
from sportsdataverse.football.espn_box import parse_espn_team_box as _parse_espn_team_box  # noqa: E402
from sportsdataverse.football import espn_text as _espn_text  # noqa: E402
from sportsdataverse.football.play_flags import add_play_flags as _add_play_flags
from sportsdataverse.football.possession_flags import add_possession_flags as _add_possession_flags
from sportsdataverse.cfb.cfb_actor_details import ACTOR_ROLES as _ACTOR_ROLES
from sportsdataverse.cfb.cfb_actor_details import add_actor_jersey_position as _add_actor_jersey_position
from sportsdataverse.cfb.cfb_actor_details import game_athletes as _game_athletes
from sportsdataverse.football.play_participants import coalesce_participants as _coalesce_participants  # noqa: E402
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


def _punt_for_yards() -> pl.Expr:
    """The punt's distance as the "punt for" clause states it, null when the clause states none.

    The number is read only where it is followed by "yards"/"yds": "punt for 43 yards", "punt for -20 yds for a
    SAFETY" (401032076). "punt for no gain" is 0 and "punt for a loss of 12 yards" is -12. Taking the first number
    anywhere after "punt for" read 32 from "Team punt for no gain to the Alab 32" (282992633) and 1 from
    "punt for a 1ST down" (a fake); 64 distinct corpus texts (70 plays) changed, every one a "no gain", a signed
    distance or a clause with no distance.
    """
    text = pl.col("text")
    return (
        pl.when(text.str.contains(r"(?i)punt for no gain"))
        .then(pl.lit(0, pl.Int32))
        .when(text.str.contains(r"(?i)punt for a loss of \d+"))
        .then(-1 * text.str.extract(r"(?i)punt for a loss of (\d+)", 1).cast(pl.Int32))
        .otherwise(text.str.extract(r"(?i)punt for (-?\d+) (?:yds?|yards?)\b", 1).cast(pl.Int32))
    )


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


def _in_same_half(other: Callable[[str], pl.Expr]) -> pl.Expr:
    """The row ``other`` reads is in this row's period, or both are in the same half of regulation (never null).

    Needs ``period.number`` and ``half``. ``half`` is 2 for every period from the third on, so both rows must be in
    regulation for the half to count: Q4 and an overtime period are not one half (R905-2), and an overtime period
    hands the ball back to the team that just had it.
    """
    return (
        (other("period.number") == pl.col("period.number"))
        | ((pl.col("period.number") < 5) & (other("period.number") < 5) & (other("half") == pl.col("half")))
    ).fill_null(False)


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


#: The vendor template's fumble return, whose two spots state its length: "recovered by MOST #7 D.Wesolak at LU36
#: #7 D.Wesolak return for loss of 64 yards to the LU06".
_FUMBLE_RETURN_SPOTS_RE = (
    r"recovered by ([A-Z&.]+) +#\S+ [^()#]*?at ([A-Z&.]+) ?(\d{2}) #\S+ [^()#]*?return (for loss of )?(\d+) yards? "
    r"to the ([A-Z&.]+) ?(\d{2})"
)


def _fumble_return_by_spots() -> pl.Expr:
    """The fumble return between two spots on one side of the field, when the stated length contradicts them.

    Three of the 77 vendor fumble returns on one side in the 2025-26 release do: "recovered by MOST ... at LU36
    ... return for loss of 64 yards to the LU06" (401757299) gained 30, "recovered by UTEP ... at NIU47 ... return
    for loss of 3 yards to the NIU31" (401864550) gained 16, and 401858264's GT 22 to GT 22 is no gain. Null on
    every other text. Moving toward the goal line of the side's own team is a loss for that team only, so the
    recoverer must be named by an abbreviation; one that only extends the side's ("GSU" at "GS 09") names neither.
    """
    g = pl.col("text").str.extract_groups(_FUMBLE_RETURN_SPOTS_RE)
    team, side = g.struct.field("1"), g.struct.field("2")
    toward_goal = g.struct.field("3").cast(pl.Int32) - g.struct.field("7").cast(pl.Int32)
    gain = (
        pl.when(team == side)
        .then(-toward_goal)
        .when(~team.str.starts_with(side) & ~side.str.starts_with(team))
        .then(toward_goal)
    )
    stated = g.struct.field("5").cast(pl.Int32) * pl.when(g.struct.field("4").is_null()).then(1).otherwise(-1)
    return pl.when((side == g.struct.field("6")) & (gain != stated)).then(gain)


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
    touchback_text = text.str.contains(r"(?i)touchback").fill_null(False) & ~text.str.contains(
        r"(?i)fair catch|fair caught"
    ).fill_null(False)

    punt_ok = (
        (pl.col("punt") == True)
        & (pl.col("punt_blocked") == False)
        & clean
        & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id")).fill_null(False)
    )
    punt_return = pl.col("yds_punt_return").cast(pl.Int64)
    punt_landing = 100 - end - punt_return
    ambiguous_touchback = (
        (punt_return == 0) & (end == 80) & ~text.str.contains(_PUNT_FIELD_OUTCOME_RE).fill_null(False)
    ).fill_null(False)
    punt_yds = pl.when(pl.col("punt_tb") == True).then(start).otherwise(start - punt_landing)
    punt_yds = (
        pl.when(
            punt_ok
            & pl.col("yds_punted").is_null()
            & ((pl.col("punt_tb") == True) | ((punt_landing >= -10) & ~ambiguous_touchback))
            & punt_yds.is_between(0, 80)
        )
        .then(punt_yds)
        .otherwise(None)
    )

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
    kick_yds = (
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

    return_yds = 100 - end - (start - pl.col("yds_punted").cast(pl.Int64))
    return_yds = (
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

    def _source(col: str, derived: pl.Expr) -> pl.Expr:
        return (
            pl.when(pl.col(col).is_not_null())
            .then(pl.lit("text"))
            .when(derived.is_not_null())
            .then(pl.lit("derived"))
            .otherwise(pl.lit(None, pl.Utf8))
            .alias(f"{col}_source")
        )

    return play_df.with_columns(
        _source("yds_punted", punt_yds),
        _source("yds_kickoff", kick_yds),
        _source("yds_punt_return", return_yds),
        pl.coalesce(pl.col("yds_punted"), punt_yds).cast(pl.Int32).alias("yds_punted"),
        pl.coalesce(pl.col("yds_kickoff"), kick_yds).cast(pl.Int32).alias("yds_kickoff"),
        pl.coalesce(pl.col("yds_punt_return"), return_yds).cast(pl.Int32).alias("yds_punt_return"),
    )


def _overtime_period(columns: "list[str]") -> pl.Expr:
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
_TD_NAMES_ITS_TRY_RE = re.compile(r"(?i)\bkick\b|\bpat\b|extra point|conversion|two.?point|\b2pt\b|\bxp\b")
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
        return self.downs[i] == 1 and self.to_go[i] == 25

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
        return j is not None and self.ids[i] is not None and self.ids[j] is not None and self.ids[i] < self.ids[j]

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

    def advance(
        self, i: int, prev: int, possession: int, team: object, shootout_from: int | None, nxt: int | None
    ) -> tuple[int, object, bool]:
        """``(possession, team, opens a possession filed as period 5 at the 25)`` after snap ``i``."""
        if self.types[i] in _OT_ATTEMPT_TYPES:
            if self.shootout_attempt(i, prev, shootout_from):
                return max(possession + 1, shootout_from), self.teams[i], False
            # outside the shootout a try is its touchdown's, wherever ESPN files it: 262430066 files Toledo's
            # third-overtime PAT after the other team's first snap
            return possession, team, False
        if self.teams[i] != team:
            # a row of the other team that opens nothing, and is not followed by another, is misfiled
            if self.opens(i) or (nxt is not None and self.teams[nxt] == self.teams[i]):
                return possession + 1, self.teams[i], self.labels[i] == 5 and self.fresh(i)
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
    (401677087's two San José State tries the flags undid, filed among the second overtime's rows). No attempt
    goes before ``first``, the season's first shootout period, though a made one ESPN labels 5 in a feed that
    numbers its overtimes keeps that label until it is placed.
    """
    taken = {(rows.labels[i], rows.teams[i]) for i in attempts if rows.labels[i] >= first}
    floor = max(min(derived[i] for i in attempts), first)
    for i in attempts:
        if rows.labels[i] >= first or rows.teams[i] not in firsts:
            continue
        period = floor
        while (period, rows.teams[i]) in taken:
            period += 1
        # the header's count never puts an attempt before the shootout starts
        period = period if last is None else max(min(period, last), first)
        taken.add((period, rows.teams[i]))
        derived[i] = floor = max(rows.labels[i], period)
    start = min(derived[i] for i in attempts)
    attempt_rows = set(attempts)
    for i in rows.ot:
        if i in attempt_rows or rows.labels[i] > 5 or rows.snap(i):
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


class CFBPlayProcess(object):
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
    path_to_json = "/"
    return_keys = None

    def __init__(
        self,
        gameId=0,
        raw=False,
        path_to_json="/",
        return_keys=None,
        odds_override=None,
        game_roster=None,
        participants=None,
        join_participants=True,
        resolve_missing=True,
        **kwargs,
    ):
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
        self.odds_source = None
        self.odds_override = odds_override
        self.game_roster = game_roster
        self.participants = participants
        self.join_participants = bool(join_participants)
        self.resolve_missing = bool(resolve_missing)

    def espn_cfb_pbp(self, summary=None, **kwargs):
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
        pbp_txt = {"timeouts": {}}
        self._offline = summary is not None
        if summary is not None and self.participants is None:
            # a supplied summary is the offline path: the pipeline must not reach
            # the network for participants (or a roster) unless they were passed in
            self.join_participants = False
        if summary is None:
            cache_buster = int(time.time() * 1000)
            # summary endpoint for pickcenter array
            summary_url = f"http://site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event={self.gameId}&{cache_buster}"
            summary = _download_json(download, summary_url, **kwargs)
        if self.raw == True:
            logger.debug(f"{self.gameId}: raw cfb_pbp data requested, returning keys: {summary.keys()}")
            return _summary_with_defaults(summary)

        logger.debug(f"{self.gameId}: full cfb_pbp data requested, returning keys: {summary.keys()}")
        pbp_txt.update(_summary_with_defaults(summary))
        self.json = pbp_txt

        return self.json

    def cfb_pbp_disk(self):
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

    def cfb_pbp_json(self, **kwargs):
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

    def __helper_cfb_pbp_drives(self, pbp_txt):
        pbp_txt, init = self.__helper_cfb_pbp(pbp_txt)

        pbp_txt["plays"] = pl.DataFrame()
        # negotiating the drive meta keys into columns after unnesting drive plays
        # concatenating the previous and current drives categories when necessary
        if (
            "drives" in pbp_txt.keys()
            and pbp_txt.get("header").get("competitions")[0].get("playByPlaySource") != "none"
        ):
            pbp_txt = self.__helper_cfb_pbp_features(pbp_txt, init)
        else:
            pbp_txt["drives"] = {}
        return pbp_txt

    def __helper_cfb_pbp_features(self, pbp_txt, init):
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
            pbp_txt.get("header").get("competitions")[0].get("status").get("type").get("completed") == True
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
        pbp_txt["plays"] = (
            pbp_txt["plays"]
            # read before the fill below can copy a neighbor's team onto an overtime try filed with none
            .with_columns(
                _ot_try_team(pbp_txt.get("scoringPlays"), init, pbp_txt["plays"].columns).alias("_ot_try_team")
            )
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
                        pl.col("type.text").str.contains(r"(?i)kickoff|punt|field goal|timeout|end period|end of")
                        == False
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
            )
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
                    pl.col("_ot_try_team"),
                    _shootout_attempt_team(pl.col("_so_attempt")),
                    pl.col("start.pos_team.id"),
                ).alias("start.pos_team.id"),
            )
            .drop("_so_attempt", "_ot_try_team")
            .with_columns(
                pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
                .then(init["awayTeamId"])
                .otherwise(init["homeTeamId"])
                .alias("start.def_pos_team.id"),
                pl.when(pl.col("end.team.id") == init["homeTeamId"])
                .then(init["awayTeamId"])
                .otherwise(init["homeTeamId"])
                .alias("end.def_pos_team.id"),
                pl.col("end.team.id").alias("end.pos_team.id"),
            )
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
                pl.when(pl.col("end.pos_team.id") == init["homeTeamId"])
                .then(True)
                .otherwise(False)
                .alias("end.is_home"),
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
        )

        # Timeouts remaining. The text says neither which "Timeout <team>" rows were charged (22-24%
        # of team-halves in 2024-2026 carry 4-7 of them: media and injury stoppages are logged the
        # same way), so the count is bounded rather than trusted: an adjacent repeat of the same row is one timeout, each half
        # allots 3 and each overtime window 1, and the count never goes below 0. NCAA Rule 3-1-3-h:
        # one timeout per overtime period through 2024; from 2025 (rules change of 2025-04-16) one for
        # the first, one for the second, and one from the third overtime until the game ends.
        period = pl.col("period.number")
        ot_period = _overtime_period(pbp_txt["plays"].columns)
        season = (pbp_txt["header"].get("season") or {}).get("year") or 0
        shared_from_season, shared_from_period = OT_SHARED_TIMEOUT_FROM
        ot_window = (
            pl.min_horizontal(ot_period, pl.lit(shared_from_period)) if season >= shared_from_season else ot_period
        )
        window = pl.when(period <= 2).then(1).when(period <= 4).then(2).otherwise(ot_window)
        allotted = pl.when(period <= 4).then(3).otherwise(1)
        repeat = (pl.col("text") == pl.col("text").shift(1)).fill_null(False)
        home_used = ((pl.col("homeTimeoutCalled") == True) & (repeat == False)).cast(pl.Int64)
        away_used = ((pl.col("awayTimeoutCalled") == True) & (repeat == False)).cast(pl.Int64)
        # The payload's per-team lists hold exactly the rows that decremented a count: "1" / "2" the
        # halves, "OT<n>" an overtime period.
        window_key = pl.when(period <= 4).then(window.cast(pl.Utf8)).otherwise(pl.format("OT{}", ot_period - 4))
        charged = pbp_txt["plays"].select(
            "id",
            window_key.alias("window"),
            ((home_used == 1) & (home_used.cum_sum().over(window) <= allotted)).alias("home"),
            ((away_used == 1) & (away_used.cum_sum().over(window) <= allotted)).alias("away"),
        )
        for side in ("home", "away"):
            by_window = charged.filter(pl.col(side)).group_by("window", maintain_order=True).agg(pl.col("id"))
            pbp_txt["timeouts"][init[f"{side}TeamId"]] = {"1": [], "2": [], **dict(by_window.iter_rows())}
        # a half is over when the next play is in the next half; the game, when the feed says it
        # finished and no play follows (a live game's latest play has no next play YET)
        _period_over = (pl.col("half").shift(-1) != pl.col("half")).fill_null(False) | (
            pl.col("half").shift(-1).is_null() & (pl.col("status_type_completed") == True)  # noqa: E712
        ).fill_null(False)
        opening_kicker = _opening_kicker(pbp_txt["plays"], init["homeTeamId"], init["awayTeamId"])
        pbp_txt["plays"] = (
            pbp_txt["plays"]
            .with_columns(
                (allotted - home_used.cum_sum().over(window)).clip(lower_bound=0).alias("end.homeTeamTimeouts"),
                (allotted - away_used.cum_sum().over(window)).clip(lower_bound=0).alias("end.awayTeamTimeouts"),
                (allotted - (home_used.cum_sum() - home_used).over(window))
                .clip(lower_bound=0)
                .alias("start.homeTeamTimeouts"),
                (allotted - (away_used.cum_sum() - away_used).over(window))
                .clip(lower_bound=0)
                .alias("start.awayTeamTimeouts"),
            )
            .with_columns(
                # A play ends when the next one starts: the clock at the NEXT row's start. It
                # was shift(1), the previous play's start, so every EP_end / WP-after was scored
                # at an earlier clock -- most visibly at the end of a half: a final kneel at 0:14
                # read 0:54 and booked EPA -0.97 for a possession the game took away (now -4.8).
                pl.col("start.TimeSecsRem").shift(n=-1).alias("end.TimeSecsRem"),
                pl.col("start.adj_TimeSecsRem").shift(n=-1).alias("end.adj_TimeSecsRem"),
            )
            .with_columns(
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
            .with_columns(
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
                pl.when((pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains(r"(?i)declined")))
                .then(pl.col("start.yard"))
                .otherwise(pl.col("end.yard"))
                .alias("end.yard"),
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
                pl.when((pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains(r"(?i)declined")))
                .then(pl.col("start.yardsToEndzone"))
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .with_columns(
                # B3 part (b) (0.36-live dc4224b): for end-state-missing plays whose NEXT
                # play is the same possessing team, backfill end.yardsToEndzone from that
                # next play's start yardline -- the actual resulting field position.
                # Pairs with the end.team.id next-play fill above.
                # The next REAL play, not the next row. A Timeout between this play and
                # the next snap carries stale state on the 2025 template -- "R.Sharpe
                # rush for 41 yards to the MSU20" was backfilled with 61, the Timeout
                # row's start, when the ensuing snap starts at 20. Same lookahead part
                # (d.ii) and part (e) use.
                pl.when(
                    (pl.col("end_state_missing") == True).and_(
                        pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
                        .then(
                            pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
                            .then(pl.col("start.pos_team.id").shift(-3))
                            .otherwise(pl.col("start.pos_team.id").shift(-2)),
                        )
                        .otherwise(pl.col("start.pos_team.id").shift(-1))
                        == pl.col("end.pos_team.id"),
                    ),
                )
                .then(
                    pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
                    .then(
                        pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
                        .then(pl.col("start.yardsToEndzone").shift(-3))
                        .otherwise(pl.col("start.yardsToEndzone").shift(-2)),
                    )
                    .otherwise(pl.col("start.yardsToEndzone").shift(-1)),
                )
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .with_columns(
                # The all-zero shape (B13) zeroed the down and distance too, and the EP
                # model reads its end-state down flags from end.down: with all four
                # False it scored the 41-yard run's end at 3.53 where the identical
                # state at the next snap scored 4.72. Backfill both from the next real
                # play so the row's end IS the next row's start.
                _b_zero=(pl.col("end_state_missing") == True)
                .and_(pl.col("end.down") == 0)
                .and_(pl.col("end.distance") == 0),
                _b_nxt_down=pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
                .then(
                    pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
                    .then(pl.col("start.down").shift(-3))
                    .otherwise(pl.col("start.down").shift(-2)),
                )
                .otherwise(pl.col("start.down").shift(-1)),
                _b_nxt_dist=pl.when(pl.col("type.text").shift(-1).str.contains(_ADMIN_ROW_RE))
                .then(
                    pl.when(pl.col("type.text").shift(-2).str.contains(_ADMIN_ROW_RE))
                    .then(pl.col("start.distance").shift(-3))
                    .otherwise(pl.col("start.distance").shift(-2)),
                )
                .otherwise(pl.col("start.distance").shift(-1)),
            )
            .with_columns(
                pl.when(pl.col("_b_zero").and_(pl.col("_b_nxt_down").is_not_null()))
                .then(pl.col("_b_nxt_down"))
                .otherwise(pl.col("end.down"))
                .alias("end.down"),
                pl.when(pl.col("_b_zero").and_(pl.col("_b_nxt_dist").is_not_null()))
                .then(pl.col("_b_nxt_dist"))
                .otherwise(pl.col("end.distance"))
                .alias("end.distance"),
            )
            .drop(["_b_zero", "_b_nxt_down", "_b_nxt_dist"])
            .with_columns(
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
            .with_columns(
                # B3 part (c): the same repair for end states that are PRESENT but
                # mirrored. ESPN sometimes reports end.yardsToEndzone from the wrong
                # side of the field while its own end.yardLine and the next play's
                # start agree with each other -- e.g. game 401868040, "pass complete
                # ... for 34 yards to the VIL05" carries end.yardLine=5 with
                # end.yardsToEndzone=95. Part (b) cannot catch it because the end
                # state is not missing, and there is no same-row test that can:
                # yardsToEndzone equals yardLine on roughly half of plays and its
                # complement on the other half, depending which side of the fifty the
                # ball is on, so the pair alone proves nothing.
                #
                # Fed to the EP model, 95 scores the offense as if it were backed up
                # on its own 5 instead of at the goal line. That one input cost the
                # play about 6 points of EP, and the following play -- a penalty,
                # whose EPA deliberately folds in EP_between, the discontinuity since
                # the previous play ended -- inherited the whole error as a +6.45 EPA.
                #
                # The trigger is deliberately narrow. Possession must be unchanged
                # across the pair, so the two values describe the same ball; the value
                # must be the EXACT complement of the next start, which is the flip
                # signature (375 pairs in the captured corpus disagree at all, only 54
                # are mirrored); and the play must not be a kick or carry a penalty of
                # its own, since both legitimately move the ball between snaps. A
                # penalty on the NEXT play is fine -- it is enforced from that play's
                # own result and cannot move its starting spot.
                #
                # EX-3.4-a: "next" is the next real play when only administrative rows (a
                # Timeout, an End Period) sit in between, in the same period or regulation
                # half, and that play starts where this one's statYardage ends it
                # (``_mirror_next``). An End Period row repeats the previous play's START, so
                # the mirror test read the wrong spot: 401856797's Q3-closing "rush for 4 yards
                # gain to the CIN01" kept end.yardsToEndzone 99 (EPA -4.62) though Q4 opens
                # 2nd & 1 at 1.
                pl.when(
                    (pl.col("end.yardsToEndzone").is_null() == False)
                    .and_(_mirror_next("start.yardsToEndzone").is_null() == False)
                    .and_(_mirror_next("start.pos_team.id") == pl.col("end.pos_team.id"))
                    .and_(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
                    .and_(pl.col("type.text").is_in(kickoff_vec) == False)
                    .and_(
                        # Era vocabulary again: "field goal" is the 2004-2013 spelling and
                        # modern text writes "23 yd FG GOOD", while the extra point moved
                        # from its own "extra point" wording into the scoring play's
                        # trailing "(Kicker Name Kick)". Without the modern forms this
                        # exclusion let part (c) rewrite the end state of made field goals
                        # and PATs -- 4 rows across 2014-2022, none before 2014.
                        pl.col("text").str.contains(
                            r"(?i)kickoff|punt|field goal|extra point|touchback|kick attempt"
                            r"|\bFG\b|\bPAT\b|\(.*\bkick\b.*\)"
                        )
                        == False
                    )
                    # Part (c) once excluded rows carrying a penalty, on the reasoning
                    # that a flag legitimately moves the ball between snaps. That
                    # reasoning guards a DISAGREEMENT between end and next start; it
                    # does not touch the EXACT-COMPLEMENT test, which with possession
                    # unchanged is the mirror signature whether or not a flag was
                    # thrown -- end and next start describe the same ball either way.
                    # Measured with possession continuing into the next real play:
                    # 2024 has 1 such scrimmage-penalty row, 2025 has 229 of 2,045
                    # (11.2%), and the 362-game validation surfaced them as
                    # counterfactual sign disagreements ("Personal Foul 11 yard from
                    # NEV21 to NEV1" stored as 90). Kicks stay excluded; their end
                    # states are parts (d) and (e).
                    .and_(pl.col("end.yardsToEndzone") != _mirror_next("start.yardsToEndzone"))
                    .and_(
                        pl.col("end.yardsToEndzone") == (pl.lit(100) - _mirror_next("start.yardsToEndzone")),
                    ),
                )
                .then(_mirror_next("start.yardsToEndzone"))
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .with_columns(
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
            .with_columns(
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
            )
            .drop(["_ko_pen_rekick_follows", "_pen_nxt_start", "_pen_nxt_pos"])
            .with_columns(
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
            .with_columns(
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
        pbp_txt["firstHalfKickoffTeamId"] = opening_kicker

        if "scoringType.displayName" in pbp_txt["plays"].columns:
            pbp_txt["plays"] = (
                pbp_txt["plays"]
                .with_columns(
                    pl.when(pl.col("scoringType.displayName") == "Field Goal")
                    .then(pl.lit("Field Goal Good"))
                    .otherwise(pl.col("type.text"))
                    .alias("type.text"),
                )
                .with_columns(
                    pl.when(pl.col("scoringType.displayName") == "Extra Point")
                    .then(pl.lit("Extra Point Good"))
                    .otherwise(pl.col("type.text"))
                    .alias("type.text"),
                )
            )

        def _prev_play(col: str) -> pl.Expr:
            # ``col`` on the last row before this one that is not a timeout or period marker
            real = ~pl.col("type.text").str.contains(r"(?i)^(?:timeout|end\b)").fill_null(False)
            return pl.when(real).then(pl.col(col)).otherwise(None).shift(1).forward_fill()

        # a 2007-13 touchdown filed as its own kick and retyped to its snap (below), or a 2010-13
        # snap ESPN itself filed with the try's no-down sentinel (-1, -1): a pass completion, an
        # interception-return or fumble-recovery touchdown (NM-0293: 9 rows the repair missed)
        _merged_td = pl.when(
            (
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

        def _last_td(col: str) -> pl.Expr:
            # ``col`` on the last row before this one whose type names a touchdown
            return (
                pl.when(pl.col("type.text").str.contains("(?i)touchdown"))
                .then(pl.col(col))
                .otherwise(None)
                .forward_fill()
                .shift(1)
            )

        pbp_txt["plays"] = (
            pbp_txt["plays"]
            .with_columns(
                pl.when(pl.col("type.text").is_null())
                .then(pl.lit("Unknown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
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
            .with_columns(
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
            .with_columns(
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
            )
            .with_columns(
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
            .with_columns(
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

        return pbp_txt

    def __helper_cfb_pbp(self, pbp_txt):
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

    def __helper__espn_cfb_odds_information__(self):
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

        # Prefer ESPN BET (their canonical book) when present; the upstream
        # 0.36-live helper assumed items[0] was ESPN BET, but the items array
        # is sorted by provider.id, so this is provider-dependent. Falling
        # back to items[0] preserves that legacy ordering when no explicit
        # match is found.
        espn_bet = next(
            (
                it
                for it in items
                if isinstance(it, dict) and (it.get("provider") or {}).get("name", "").lower() == "espn bet"
            ),
            items[0],
        )

        spread_raw = espn_bet.get("spread") if isinstance(espn_bet, dict) else None
        ou_raw = espn_bet.get("overUnder") if isinstance(espn_bet, dict) else None
        home_odds = (espn_bet.get("homeTeamOdds") or {}) if isinstance(espn_bet, dict) else {}
        home_fav_raw = home_odds.get("favorite")

        gameSpreadAvailable = spread_raw is not None
        gameSpread = float(spread_raw) if spread_raw is not None else 2.5
        overUnder = float(ou_raw) if ou_raw is not None else _DEFAULT_TOTAL
        if gameSpreadAvailable and ou_raw is None:
            _warn_default_total(self.gameId, "core_odds_api", overUnder)
        homeFavorite = bool(home_fav_raw) if home_fav_raw is not None else True
        return (gameSpread, overUnder, homeFavorite, gameSpreadAvailable, ou_raw is not None)

    def __helper_cfb_pickcenter(self, pbp_txt):
        # Spread definition
        if self.odds_override is not None:
            o = self.odds_override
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
        offline = getattr(self, "_offline", False)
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
        if n_pick > 1 or (n_pick == 1 and (offline or not core[3])):
            pickcenter = pd.json_normalize(data=pbp_txt, record_path="pickcenter")
            pickcenter = pickcenter.sort_values(by=["provider.id"])

        def _first(column, default):
            """The first provider's non-null ``column`` (``provider.id`` order), else ``default``.

            An all-null column used to raise IndexError on the empty filter (C-NF-10(b), R828-3).
            """
            values = pickcenter[column].dropna() if column in pickcenter.columns else ()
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

    def __helper_cfb_game_data(self, pbp_txt, init):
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
        # Home and Away identification variables
        # A missing or null name part is "", never str(None) == "None" (adapter-built headers).
        if pbp_txt["header"]["competitions"][0]["competitors"][0]["homeAway"] == "home":
            pbp_txt["header"]["competitions"][0]["home"] = pbp_txt["header"]["competitions"][0]["competitors"][0][
                "team"
            ]
            homeTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["id"])
            homeTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"].get("name") or "")
            homeTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["location"] or "")
            homeTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["abbreviation"] or "")
            homeTeamNameAlt = re.sub("Stat(.+)", "St", homeTeamName)
            pbp_txt["header"]["competitions"][0]["away"] = pbp_txt["header"]["competitions"][0]["competitors"][1][
                "team"
            ]
            awayTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["id"])
            awayTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"].get("name") or "")
            awayTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["location"] or "")
            awayTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["abbreviation"] or "")
            awayTeamNameAlt = re.sub("Stat(.+)", "St", awayTeamName)
        else:
            pbp_txt["header"]["competitions"][0]["away"] = pbp_txt["header"]["competitions"][0]["competitors"][0][
                "team"
            ]
            awayTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["id"])
            awayTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"].get("name") or "")
            awayTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["location"] or "")
            awayTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["abbreviation"] or "")
            awayTeamNameAlt = re.sub("Stat(.+)", "St", awayTeamName)
            pbp_txt["header"]["competitions"][0]["home"] = pbp_txt["header"]["competitions"][0]["competitors"][1][
                "team"
            ]
            homeTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["id"])
            homeTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"].get("name") or "")
            homeTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["location"] or "")
            homeTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["abbreviation"] or "")
            homeTeamNameAlt = re.sub("Stat(.+)", "St", homeTeamName)
        # The header's final score (null while the game is live): the only statement of the end
        # state that does not come from a play row, used to anchor the last row's score repair.
        for side in ("home", "away"):
            comp = next(
                (c for c in pbp_txt["header"]["competitions"][0]["competitors"] if c.get("homeAway") == side), {}
            )
            score = str(comp.get("score") or "")
            completed = (pbp_txt["header"]["competitions"][0].get("status") or {}).get("type", {}).get(
                "completed"
            ) is True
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

    def __add_downs_data(self, play_df):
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
        )
        _warn_period_steps_back(play_df, self.gameId)
        play_df = _restore_confirmed_first_downs(play_df)
        # ACC-0348 (R905-4): a Timeout row is the state between two snaps, but ESPN files the caller's stale
        # start on it (401864518 "Timeout UNLV": 1st & 10 at the 66 after NDSU's 2nd & 7 at the 31). Once
        # R834-13 made such a row the offense's, the stale down read as a skip inside the drive (down_skips
        # 2026: 353 rows in a 120-game sample, 16 after). When the next real snap (in the final order: tries
        # and late inserts are placed by now) is the same team's in the same half, the row takes its start,
        # which wp_before also reads.
        play_df = play_df.with_columns(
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
        # A half or game that ends on a Timeout row ends on the play before it (C-NF-12): end_of_half
        # reads the next row that is not a Timeout, and a Timeout row never takes it.
        half_play = pl.col("type.text").fill_null("") != "Timeout"
        next_half = pl.when(half_play).then(pl.col("half")).shift(-1).backward_fill()
        next_period = pl.when(half_play).then(pl.col("period")).shift(-1).backward_fill()
        # ``period`` is the overtime a row belongs to by the possession sequence where ESPN files later
        # overtimes under period 5; ``period.number`` keeps ESPN's label
        ot_periods = _ot_possession_periods(play_df, _linescore_overtimes((self.json or {}).get("header")))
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

    def __add_play_type_flags(self, play_df):
        """
        Creates the following columns in play_df:
            * Flags for fumbles, scores, kickoffs, punts, field goals
        """
        # --- Touchdown, Fumble, Special Teams flags -----------------
        play_df = (
            play_df.with_columns(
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
                kickoff_play=pl.col("type.text").is_in(kickoff_vec),
            )
            .with_columns(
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
                punt=pl.col("type.text").is_in(punt_vec),
                punt_play=pl.col("text").str.contains("(?i)punt"),
            )
            .with_columns(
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
        )

        return play_df

    def __add_rush_pass_flags(self, play_df):
        """
        Creates the following columns in play_df:
            * Rush, Pass, Sacks
        """

        play_df = (
            play_df.with_columns(
                # --- Pass/Rush----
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
                        .and_(pl.col("text").str.contains(r"run for|\brush (?:(?:left|right|middle) )?(?:for\b|,)")),
                    )
                    # a run ESPN types "Penalty" because its accepted foul is enforced: the vendor text writes the
                    # run's credited yards in parentheses ("A.Gray rush left for 59 yards gain (10) ... PENALTY"),
                    # and ESPN's box counts the carry (401762442). Not a NO PLAY.
                    .or_(
                        (pl.col("type.text") == "Penalty")
                        & pl.col("text").str.contains(_PENALTY_TYPED_RUN_RE).fill_null(False)
                        & (pl.col("text").str.contains("NO PLAY").fill_null(False) == False)
                        # a pre-snap foul means the snap did not count ("PENALTY Hawaii Offside", 401778312)
                        & (pl.col("text").str.contains(_PRE_SNAP_FOUL_RE).fill_null(False) == False)
                    ),
                )
                .then(True)
                .otherwise(False)
                .alias("rush"),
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
                        (pl.col("type.text") == "Fumble Recovery (Own)").and_(
                            pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Own)").and_(pl.col("text").str.contains("(?i)sacked"))
                    )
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
                        (pl.col("type.text") == "Fumble Return Touchdown").and_(
                            pl.col("text").str.contains("(?i)sacked")
                        ),
                    )
                    # 2025+ ESPN type for a fumble with no recovery (out of bounds)
                    .or_(
                        (pl.col("type.text") == "Fumble").and_(
                            pl.col("text").str.contains(r"(?i)pass complete|pass incomplete|pass intercepted"),
                        ),
                    )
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
                    ),
                )
                .then(True)
                .otherwise(False)
                .alias("pass"),
            )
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
                    pl.col("text").str.find(r"(?i)pass (?:complete|incomplete|intercepted)")
                    < pl.col("text").str.find(r"run for|\brush (?:(?:left|right|middle) )?(?:for\b|,)")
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

    def _repaired_running_scores(self, play_df) -> tuple:
        """Return the (home, away) running-score lists, repaired against the header final.

        ``_repair_scores`` first; when the result drops, ends off the final or misplaces a score, rebuild from ESPN's
        ``scoringPlays`` only if they account for the final. Otherwise retain the repaired feed.
        """
        finals = (play_df["homeFinalScore"].max(), play_df["awayFinalScore"].max())
        scoring = play_df["scoringPlay"].to_list()
        home = _repair_scores(play_df["homeScore"].to_list(), scoring, finals[0])
        away = _repair_scores(play_df["awayScore"].to_list(), scoring, finals[1])
        if home and None not in finals:
            # 401864537 ends correctly, but a penalty undoes a TD for seven rows.
            # A running maximum would also keep phantom points on overturned scores.
            off_final = (home[-1], away[-1]) != finals
            dropped = _score_dropped(home) or _score_dropped(away)
            timing_only = not off_final and not dropped
            misplaced = _misplaced_scores(home, away, scoring) if timing_only else set()
            if timing_only and _needs_score_attribution(play_df, home, away, scoring):
                verified = _verified_event_scores(play_df, (self.json or {}).get("scoringPlays"), finals)
                if verified is not None:
                    return verified
            if timing_only and not misplaced:
                return home, away
            pat = (
                play_df["pointAfterAttempt.value"].to_list()
                if "pointAfterAttempt.value" in play_df.columns
                else [None] * play_df.height
            )
            rebuilt = _scores_from_scoring_plays(
                play_df["id"].to_list(),
                pat,
                (self.json or {}).get("scoringPlays"),
                play_df["homeTeamId"].max(),
                play_df["awayTeamId"].max(),
                finals,
                rulings=play_df["text"].to_list() if dropped or timing_only else None,
            )
            if timing_only and rebuilt is not None and not _same_events(home, away, rebuilt, misplaced, scoring):
                return home, away
            if rebuilt is not None:
                home, away = rebuilt
            elif off_final:
                logger.warning(
                    "CFB game %s: play-by-play ends %s-%s, not the final %s-%s; the scoring summary "
                    "does not add up to the final either, so the feed's score stands",
                    self.gameId,
                    home[-1],
                    away[-1],
                    *finals,
                )
        return home, away

    def __add_team_score_variables(self, play_df):
        """
        Creates the following columns in play_df:
            * Team Score variables
            * Fix change of poss variables
        """
        home, away = self._repaired_running_scores(play_df)
        _credit_bundled_conversion(play_df, home, away)
        play_df = (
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
            .with_columns(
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
            .with_columns(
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

        return play_df

    def __add_new_play_types(self, play_df):
        """
        Creates the following columns in play_df:
            * Fix play types
        """
        # Who scored a touchdown the text names: ESPN scored the row and the start team's
        # margin (__add_team_score_variables) rose or fell by six or more.
        _margin_change = pl.col("end.pos_score_diff") - pl.col("start.pos_score_diff")
        _scored_td = (pl.col("td_play") == True) & (pl.col("scoringPlay") == True)  # noqa: E712
        offence_scored_td = _scored_td & (_margin_change >= 6)
        defence_scored_td = _scored_td & (_margin_change <= -6)
        # ESPN's scorer (end.team, as scoringPlays[] credits it) is the snap team; a frame without
        # the team ids (a unit test's slice) has no scorer to read
        _scorer_is_snap_team = (
            pl.col("end.team.id").cast(pl.Int64) == pl.col("start.team.id").cast(pl.Int64)
            if {"end.team.id", "start.team.id"} <= set(play_df.columns)
            else pl.lit(False)
        )
        # --------------------------------------------------
        # --- Legacy / pre-2014 ESPN label normalization ----
        # These raw labels appear only in older seasons (verified 2004-2013); every
        # rule is gated on the raw label, so it is a no-op on modern data.
        play_df = play_df.with_columns(
            # ESPN's pre-2014 *successful* two-point label is the bare "2pt Conversion"
            # (failed ones are already "Two-Point Conversion Missed"). Resolve good/missed
            # via scoringPlay so the play routes through the two-point EPA/scoring path
            # instead of being treated as a generic scrimmage play.
            pl.when(
                (pl.col("type.text") == "2pt Conversion")
                .and_(pl.col("scoringPlay") == True)
                # the text wins over scoringPlay: "Two-point conversion attempt, Aaron Opelt
                # pass failed." is scored in 292542649 (the score does not move)
                .and_(pl.col("text").str.contains(r"(?i)failed|no good").fill_null(False).not_())
            )
            .then(pl.lit("Two-Point Conversion Good"))
            .when(pl.col("type.text") == "2pt Conversion")
            .then(pl.lit("Two-Point Conversion Missed"))
            # 2004 "Unknown" is a grab-bag of period/game markers and a few misclassified
            # kicks. The markers are dropped before the plays are ordered (_UNTYPED_ADMIN_RE);
            # relabel the real kicks from the text so they get a proper type + EPA instead of
            # being scored as generic plays.
            .when(
                (pl.col("type.text") == "Unknown")
                .and_(pl.col("text").str.contains(r"(?i)field goal"))
                .and_(pl.col("text").str.contains(r"(?i)no good|missed|blocked")),
            )
            .then(pl.lit("Field Goal Missed"))
            .when(
                (pl.col("type.text") == "Unknown")
                .and_(pl.col("text").str.contains(r"(?i)field goal"))
                .and_(pl.col("text").str.contains(r"(?i)is good")),
            )
            .then(pl.lit("Field Goal Good"))
            .when(
                (pl.col("type.text") == "Unknown")
                .and_(pl.col("text").str.contains(r"(?i)extra point"))
                .and_(pl.col("text").str.contains(r"(?i)no good|missed|blocked")),
            )
            .then(pl.lit("Extra Point Missed"))
            .when(
                (pl.col("type.text") == "Unknown")
                .and_(pl.col("text").str.contains(r"(?i)extra point"))
                .and_(pl.col("text").str.contains(r"(?i)is good")),
            )
            .then(pl.lit("Extra Point Good"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        play_df = (
            play_df.with_columns(
                # 2025+ ESPN files a pick whose returner fumbles out of bounds as "Fumble";
                # it is an interception, not a strip sack for the rule below to retype.
                pl.when((pl.col("type.text") == "Fumble").and_(pl.col("text").str.contains("(?i)pass intercepted")))
                .then(pl.lit("Interception Return"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Fix Strip Sacks to Fumbles ----
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == False)
                    .and_(pl.col("start.down") != 4)
                    .and_(pl.col("type.text").is_in(defense_score_vec) == False)
                    # Do not sweep interception-return-fumbles into "Fumble Recovery
                    # (Opponent)": the interception already set change_of_poss=1, so the
                    # strip-sack predicate matches a pick whose returner later fumbles.
                    # ESPN's original int label is still present here (normalization to
                    # "Interception Return" happens later in this method), so guard on it.
                    .and_(pl.col("type.text").is_in(int_vec) == False),
                )
                .then(pl.lit("Fumble Recovery (Opponent)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == True)
                    # Same interception guard as the non-TD strip-sack rule above: a
                    # pick-six is an "Interception Return Touchdown", not a fumble TD.
                    .and_(pl.col("type.text").is_in(int_vec) == False),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Fix rushes with fumbles and a change of possession to fumbles----
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == False)
                    .and_(pl.col("start.down") != 4)
                    .and_(pl.col("type.text").is_in(defense_score_vec) == False),
                )
                .then(pl.lit("Fumble Recovery (Opponent)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == True),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix kickoff fumble return TDs ----
                pl.when(
                    (pl.col("kickoff_play") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("td_check") == True),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix punt return TDs ----
                pl.when((pl.col("punt_play") == True).and_(pl.col("td_play") == True).and_(pl.col("td_check") == True))
                .then(pl.lit("Punt Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix kick return TDs ----
                pl.when(
                    (pl.col("kickoff_play") == True)
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("td_check") == True),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix rush/pass tds that aren't explicit----
                # td_check needs the word "touchdown"; "Kirk Rice run for 5 yds for a TD, (Ben
                # Hicks KICK)" (2014-26, typed "Rush") names it only as "TD" and counts when
                # ESPN scored it for the rushing team.
                pl.when(
                    (pl.col("td_play") == True)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("fumble_vec") == False)
                    .and_((pl.col("td_check") == True) | offence_scored_td)
                    # a run ESPN typed "Penalty" had its touchdown taken back ("... to the BGSU00 TOUCHDOWN ...
                    # PENALTY ISU Holding", 401856798; "... TOUCHDOWN nullified by penalty")
                    .and_(pl.col("type.text") != "Penalty"),
                )
                .then(pl.lit("Rushing Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("td_play") == True)
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("td_check") == True)
                    .and_(pl.col("type.text").is_in(int_vec) == False),
                )
                .then(pl.lit("Passing Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("pass") == True)
                    .and_(pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Pass"]))
                    .and_(pl.col("statYardage") == pl.col("start.yardsToEndzone"))
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("type.text").is_in(int_vec) == False),
                )
                .then(pl.lit("Passing Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text").is_in(["Blocked Field Goal"])).and_(
                        pl.col("text").str.contains("(?i)for a TD"),
                    ),
                )
                .then(pl.lit("Blocked Field Goal Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when((pl.col("type.text").is_in(["Blocked Punt"])).and_(pl.col("text").str.contains("(?i)for a TD")))
                .then(pl.lit("Blocked Punt Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix blocked field goals typed "Extra Point Missed" ----
                # A row typed "Extra Point Missed" whose text shows a blocked FIELD GOAL --
                # "blocked" plus an FG/field-goal token -- is that blocked field goal (the TD
                # variant when returned for a score); a genuine blocked/missed PAT (no FG token)
                # is left untouched. sdv-py itself no longer produces such rows: four string
                # relabels in __helper_cfb_pbp_features turned ESPN's own "Blocked Field Goal
                # (Touchdown)" into "Extra Point Missed" until #641, and this rule only restored
                # the ones whose text names the field goal and the block.
                pl.when(
                    (pl.col("type.text") == "Extra Point Missed")
                    .and_(pl.col("text").str.contains("(?i)blocked"))
                    .and_(pl.col("text").str.contains(r"(?i)\bfg\b|field goal"))
                    .and_((pl.col("td_play") == True).or_(pl.col("text").str.contains("(?i)for a TD"))),
                )
                .then(pl.lit("Blocked Field Goal Touchdown"))
                .when(
                    (pl.col("type.text") == "Extra Point Missed")
                    .and_(pl.col("text").str.contains("(?i)blocked"))
                    .and_(pl.col("text").str.contains(r"(?i)\bfg\b|field goal")),
                )
                .then(pl.lit("Blocked Field Goal"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix duplicated TD play_type labels----
                pl.col("type.text").str.replace(r"(?i)Touchdown Touchdown", "Touchdown").alias("type.text"),
            )
            .with_columns(
                # -- Fix Pass Interception Return TD play_type labels----
                pl.when(pl.col("text").str.contains("(?i)pass intercepted for a TD"))
                .then(pl.lit("Interception Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix Sack/Fumbles Touchdown play_type labels----
                pl.when(
                    (pl.col("text").str.contains("(?i)sacked"))
                    .and_(pl.col("text").str.contains("(?i)fumbled"))
                    .and_(pl.col("text").str.contains("(?i)TD")),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix generic pass plays ----
                ##-- first one looks for complete pass
                pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass complete")))
                .then(pl.lit("Pass Completion"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- second one looks for incomplete pass
                pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass incomplete")))
                .then(pl.lit("Pass Incompletion"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- third one looks for interceptions
                pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass intercepted")))
                .then(pl.lit("Pass Interception"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- fourth one looks for sacked
                pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)sacked")))
                .then(pl.lit("Sack"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- fifth one play type is Passing Touchdown, but its intercepted
                pl.when(
                    (pl.col("type.text") == "Passing Touchdown").and_(
                        pl.col("text").str.contains("(?i)pass intercepted for a TD"),
                    ),
                )
                .then(pl.lit("Interception Return Touchdown"))
                # A pick typed "Passing Touchdown" with no completion in the text: three 2005 pick-sixes
                # ("Richard Kovalcheck pass intercepted by Eric Weddle at the AAL 24, returned for 24 yards
                # for a TOUCHDOWN.", 252450254161), six 2005 picks that scored nothing ("Reggie McNeal pass
                # intercepted by Sergio Gilliam at the CCL 19, returned for 38 yards to the TTJ 43.",
                # 252460228083; ESPN's scoringPlay is False on those six) and one 2012 pick-six ("Dysert, Zac
                # pass pass intended for Cruse, Andy intercepted by Gates, BooBoo ... TOUCHDOWN",
                # 322870189223). Their score does not move on the row, so the margin rule below misses them,
                # and the type booked a completion and the thrower's touchdown; nflfastR books a pick an
                # attempt and an interception, never a completion. A touchdown pass whose try was picked
                # ("... for a TD, (Kyle Bolin intercepted )") names no interceptor and stays.
                .when(
                    (pl.col("type.text") == "Passing Touchdown")
                    & _ruling_text().str.contains(r"(?i)\bintercepted by\b")
                    & ~_ruling_text().str.contains(
                        r"(?i)\bpass complete|(?:pass from|touchdown|\btd\b).*\bintercepted by"
                    )
                )
                .then(
                    pl.when(_espn_text.returned_for_touchdown("text"))
                    .then(pl.lit("Interception Return Touchdown"))
                    .otherwise(pl.lit("Interception Return"))
                )
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Moving non-Touchdown pass interceptions to one play_type: "Interception Return" -----
                pl.when(pl.col("type.text").is_in(["Interception", "Pass Interception", "Pass Interception Return"]))
                .then(pl.lit("Interception Return"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- A return touchdown in a text shape the rules above do not know. An
                # interception: "... pass intercepted by R. Ruud at the Nebr 35, returned for 35
                # yards for a TD." (2004-13, typed "Pass Interception" or, 2004-07, "Passing
                # Touchdown") and "... pass intercepted by #14 R.Pleasant at ARK49 #14 R.Pleasant
                # return 49 yards to the ARK00 TOUCHDOWN" (2025+); a fumble: "... fumbled by #7
                # at UL30 forced by #1 recovered by LT #9 at UL30 #9 return 30 yards to the UL00
                # TOUCHDOWN" (2025+, typed "Fumble Recovery (Opponent)"). The row realized the
                # thrower's EP after a turnover (EPA about +0.5) or an offensive touchdown (+7)
                # instead of the defense's touchdown. The text says the turnover was returned
                # for the score and the thrower's margin fell by 6 or more; where ESPN's start
                # team is the returner, the row is left as it is.
                pl.when(
                    defence_scored_td
                    & _espn_text.returned_for_touchdown("text")
                    & pl.col("type.text").is_in(["Interception Return", "Passing Touchdown"])
                    & pl.col("text").str.contains("(?i)intercept"),
                )
                .then(pl.lit("Interception Return Touchdown"))
                .when(
                    defence_scored_td
                    & _espn_text.returned_for_touchdown("text")
                    & (pl.col("type.text") == "Fumble Recovery (Opponent)"),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                # A field goal the defense returned for the score, typed as the kick: "Nico
                # Grasu 42 yard field goal BLOCKED, Zack Follett for 65 yards return for a
                # TOUCHDOWN." / "Ross Thevenot 46 yard field goal GOOD, Quentin Cotton for 44
                # yards, to the Tulan 0 for a TOUCHDOWN." (2007-13, and two 2025-26 rows;
                # ESPN's score gives the kicker nothing). As "Field Goal Good" the row
                # realized the kicker's made field goal (EP_end 3). The blocked and missed
                # field-goal return touchdowns are the defense's scoring types.
                .when(
                    defence_scored_td
                    & pl.col("type.text").is_in(["Field Goal Good", "Field Goal Missed"])
                    & pl.col("text").str.contains(r"(?i)field goal|\bfg\b"),
                )
                .then(
                    pl.when(pl.col("text").str.contains(r"(?i)block"))
                    .then(pl.lit("Blocked Field Goal Touchdown"))
                    .otherwise(pl.lit("Missed Field Goal Return Touchdown"))
                )
                # A kickoff the kicking team recovered and took in for the score: "Ben
                # Vroman kickoff for 69 yards returned by Curtis Marsh, fumbled, recovered by
                # Utah Elijah Wesson at the UthSt 20, Elijah Wesson for 20 yards, to the UthSt
                # 0 for a TOUCHDOWN." The kickoff fumble rule above typed it the receiver's
                # "Kickoff Return Touchdown", so the receiver realized the kicking team's 6.
                .when(
                    defence_scored_td
                    & (pl.col("type.text") == "Kickoff Return Touchdown")
                    & (pl.col("fumble_vec") == True)  # noqa: E712
                )
                .then(pl.lit("Kickoff Team Fumble Recovery Touchdown"))
                # The offense's own fumble recovered for the score: "Keenan Reynolds rush for no
                # gain, fumbled, recovered by Navy Jake Zuzek in the end zone for a TOUCHDOWN"
                # (typed "Rush"; also "Pass Completion", "Fumble Recovery (Own)"). The rush and
                # pass touchdown rules leave out every fumble, so the row kept its
                # scrimmage type and realized the model's end state instead of the touchdown.
                .when(
                    offence_scored_td
                    & (pl.col("fumble_vec") == True)  # noqa: E712
                    & pl.col("type.text").is_in(
                        ["Rush", "Pass Completion", "Pass Reception", "Pass", "Sack", "Fumble Recovery (Own)"]
                    )
                )
                .then(pl.lit("Fumble Recovery (Own) Touchdown"))
                # An interception the offense got back and took in: "Stephen Calvert pass
                # intercepted for a TD Lee Moses return for 15 yds for a TD Lee Moses fumbled,
                # recovered by Liber Khaleb Coleman, return for 21 yds" (401013365). ESPN types it
                # an interception return, so the passer's own team's seven landed as the
                # defense's; ESPN's scorer (end.team, as scoringPlays[] credits it) is the snap
                # team. The interception stays on the passer (int reads it from the text).
                .when(
                    (pl.col("scoringPlay") == True)  # noqa: E712
                    & pl.col("type.text").is_in(
                        [
                            "Pass Interception Return",
                            "Pass Interception Return Touchdown",
                            "Interception Return",
                            "Interception Return Touchdown",
                        ]
                    )
                    & _scorer_is_snap_team
                    & pl.col("text").str.contains(r"(?i)intercept.*fumbl")
                )
                .then(pl.lit("Fumble Recovery (Own) Touchdown"))
                # the offense's own fumble ESPN filed as the defense's return (_own_fumble_touchdown_misfiled)
                .when(pl.col("_own_fumble_td") == True if "_own_fumble_td" in play_df.columns else pl.lit(False))
                .then(pl.lit("Fumble Recovery (Own) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Moving Kickoff/Punt Touchdowns without fumbles to Kickoff/Punt Return Touchdown
                pl.when((pl.col("type.text") == "Kickoff Touchdown").and_(pl.col("fumble_vec") == False))
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Kickoff")
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("fumble_vec") == False),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .when(
                    (pl.col("type.text") == "Kickoff")
                    .and_(pl.col("text").str.contains("(?i)for a TD"))
                    .and_(pl.col("fumble_vec") == False),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text").is_in(["Kickoff", "Kickoff Return (Offense)"]))
                    .and_(pl.col("fumble_vec") == True)
                    .and_(pl.col("change_of_poss") == 1),
                )
                .then(pl.lit("Kickoff Team Fumble Recovery"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Punt Touchdown")
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("change_of_poss") == 1),
                )
                .then(pl.lit("Punt Return Touchdown"))
                .when(
                    (pl.col("type.text") == "Punt")
                    .and_(pl.col("text").str.contains("(?i)for a TD"))
                    .and_(pl.col("change_of_poss") == 1),
                )
                .then(pl.lit("Punt Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Punt")
                    .and_(pl.col("fumble_vec") == True)
                    .and_(pl.col("change_of_poss") == 0),
                )
                .then(pl.lit("Punt Team Fumble Recovery"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("type.text").is_in(["Punt Touchdown"]))
                .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
                .when(
                    (pl.col("scoringPlay") == True)
                    .and_(pl.col("punt_play") == True)
                    .and_(pl.col("change_of_poss") == 0),
                )
                .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("type.text").is_in(["Kickoff Touchdown"]))
                .then(pl.lit("Kickoff Team Fumble Recovery Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text").is_in(["Fumble Return Touchdown"])).and_(
                        (pl.col("pass") == True).or_(pl.col("rush") == True),
                    ),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Safeties (kickoff, punt, penalty) ----
                pl.when(
                    (pl.col("type.text").is_in(["Pass Reception", "Rush", "Rushing Touchdown"]))
                    .and_((pl.col("pass") == True).or_(pl.col("rush") == True))
                    .and_(pl.col("safety") == True),
                )
                .then(pl.lit("Safety"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("kickoff_safety") == True)
                .then(pl.lit("Kickoff (Safety)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("punt_safety") == True)
                .then(pl.lit("Punt (Safety)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("penalty_safety") == True)
                .then(pl.lit("Penalty (Safety)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when((pl.col("type.text") == "Extra Point Good").and_(pl.col("text").str.contains("(?i)Two-Point")))
                .then(pl.lit("Two-Point Conversion Good"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Extra Point Missed").and_(pl.col("text").str.contains("(?i)Two-Point")),
                )
                .then(pl.lit("Two-Point Conversion Missed"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
        )

        # --- Normalize separate extra-point rows to the no-down sentinel ----
        # Pre-2005 games sometimes carry a real down/distance on the separate
        # extra-point rows (2005+ already use -1, and two-point rows already use -1
        # in every era). Force the sentinel so these no-down scoring plays stay out
        # of down-based logic consistently. Extra-point rows are scrimmage_play=False,
        # so this never touches scrimmage aggregates; and modern games have no
        # separate extra-point rows, so this is a strictly pre-2005 normalization.
        _pat_set = ["Extra Point Good", "Extra Point Missed"]
        play_df = play_df.with_columns(
            pl.when(pl.col("type.text").is_in(_pat_set).and_(pl.col("start.down") >= 0))
            .then(pl.lit(-1))
            .otherwise(pl.col("start.down"))
            .alias("start.down"),
            pl.when(pl.col("type.text").is_in(_pat_set).and_(pl.col("start.distance") >= 0))
            .then(pl.lit(-1))
            .otherwise(pl.col("start.distance"))
            .alias("start.distance"),
        )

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

    def __setup_penalty_data(self, play_df):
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
        # What a foul did to THIS play (NO PLAY, a first down, the enforcement class) reads the play's own ruling
        # (_ruling_head): a try's foul after a touchdown's clock tail, or a reversed call's in a review tail, did
        # nothing to it. What the row's fouls were (penalty_flag / penalty_detail / declined / offsetting, the
        # counts) keeps the whole text: those fouls happened, and the team penalty box counts them, except one that only
        # an overturned call's note or a review's label names (_penalty_accepted).
        head = _ruling_head("scoringPlay" in play_df.columns)
        on_play = (pl.col("type.text") == "Penalty") | head.str.contains("(?i)penalty")
        play_df = (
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
            .with_columns(
                # Foul-name branches FIRST: a declined/offset penalty keeps its
                # foul name (the disposition already lives in penalty_declined /
                # penalty_offset), instead of the label swallowing it -- the
                # 2025-season taxonomy measured 318 "Declined" + 844 "Missing"
                # rows whose foul names were recoverable from text.
                penalty_detail=pl.when(pl.col("text").str.contains("(?i)roughing (?:the )?passer"))
                .then(pl.lit("Roughing the Passer"))
                .when(pl.col("text").str.contains("(?i)offensive holding"))
                .then(pl.lit("Offensive Holding"))
                # inter?ference: ESPN ships a literal "Inteference" typo
                .when(pl.col("text").str.contains("(?i)pass inter?ference"))
                .then(pl.lit("Pass Interference"))
                .when(pl.col("text").str.contains("(?i)encroachment"))
                .then(pl.lit("Encroachment"))
                .when(pl.col("text").str.contains("(?i)defensive pass inter?ference"))
                .then(pl.lit("Defensive Pass Interference"))
                .when(pl.col("text").str.contains("(?i)offensive pass inter?ference"))
                .then(pl.lit("Offensive Pass Interference"))
                .when(pl.col("text").str.contains("(?i)illegal procedure"))
                .then(pl.lit("Illegal Procedure"))
                .when(pl.col("text").str.contains("(?i)defensive holding"))
                .then(pl.lit("Defensive Holding"))
                .when(pl.col("text").str.contains("(?i)holding"))
                .then(pl.lit("Holding"))
                .when(pl.col("text").str.contains("(?i)offensive off-?side|(?i)off-?side offense"))
                .then(pl.lit("Offensive Offside"))
                .when(pl.col("text").str.contains("(?i)defensive off-?side|(?i)off-?side defense"))
                .then(pl.lit("Defensive Offside"))
                # off-?side: hyphenated vendor spelling ("off-side") observed 44x in 2025
                .when(pl.col("text").str.contains("(?i)off-?side"))
                .then(pl.lit("Offside"))
                .when(pl.col("text").str.contains("(?i)(?:illegal|invalid) fair catch signal"))
                .then(pl.lit("Illegal Fair Catch Signal"))
                .when(pl.col("text").str.contains(r"(?i)illegal bat(?:ting)?\b"))
                .then(pl.lit("Illegal Batting"))
                .when(pl.col("text").str.contains("(?i)neutral zone infraction"))
                .then(pl.lit("Neutral Zone Infraction"))
                # inelgible: another literal vendor typo
                .when(pl.col("text").str.contains("(?i)inel[ei]gible downfield|(?i)inelgible downfield"))
                .then(pl.lit("Ineligible Downfield"))
                .when(pl.col("text").str.contains("(?i)illegal use of hands"))
                .then(pl.lit("Illegal Use of Hands"))
                .when(pl.col("text").str.contains("(?i)kickoff out of bounds|(?i)kickoff out-of-bounds"))
                .then(pl.lit("Kickoff Out of Bounds"))
                .when(pl.col("text").str.contains("(?i)12 men on the field"))
                .then(pl.lit("12 Men on the Field"))
                .when(pl.col("text").str.contains("(?i)block(?:ing)? below (?:the )?waist"))
                .then(pl.lit("Block Below the Waist"))
                .when(pl.col("text").str.contains("(?i)chop block"))
                .then(pl.lit("Chop Block"))
                .when(pl.col("text").str.contains("(?i)illegal block|(?i)low block"))
                .then(pl.lit("Illegal Block"))
                .when(pl.col("text").str.contains("(?i)personal foul"))
                .then(pl.lit("Personal Foul"))
                .when(pl.col("text").str.contains("(?i)false start"))
                .then(pl.lit("False Start"))
                .when(pl.col("text").str.contains("(?i)substitution infraction|(?i)illegal substitution"))
                .then(pl.lit("Substitution Infraction"))
                .when(pl.col("text").str.contains("(?i)illegal formation"))
                .then(pl.lit("Illegal Formation"))
                # prefix covers "Illegal Touching" / "Illegal Touch Pass" / "Illegal Touch-Pass"
                .when(pl.col("text").str.contains("(?i)illegal touch"))
                .then(pl.lit("Illegal Touching"))
                .when(pl.col("text").str.contains("(?i)sideline inter?ference"))
                .then(pl.lit("Sideline Interference"))
                .when(pl.col("text").str.contains("(?i)clipping"))
                .then(pl.lit("Clipping"))
                .when(pl.col("text").str.contains("(?i)sideline infraction"))
                .then(pl.lit("Sideline Infraction"))
                .when(pl.col("text").str.contains("(?i)crackback"))
                .then(pl.lit("Crackback"))
                .when(pl.col("text").str.contains("(?i)illegal snap"))
                .then(pl.lit("Illegal Snap"))
                .when(pl.col("text").str.contains("(?i)illegal helmet contact"))
                .then(pl.lit("Illegal Helmet Contact"))
                .when(pl.col("text").str.contains("(?i)roughing holder"))
                .then(pl.lit("Roughing the Holder"))
                .when(pl.col("text").str.contains("(?i)horse collar tackle"))
                .then(pl.lit("Horse Collar Tackle"))
                .when(pl.col("text").str.contains("(?i)illegal participation"))
                .then(pl.lit("Illegal Participation"))
                .when(pl.col("text").str.contains("(?i)tripping"))
                .then(pl.lit("Tripping"))
                .when(pl.col("text").str.contains("(?i)illegal shift"))
                .then(pl.lit("Illegal Shift"))
                .when(pl.col("text").str.contains("(?i)illegal motion"))
                .then(pl.lit("Illegal Motion"))
                .when(pl.col("text").str.contains("(?i)roughing (?:the )?kicker"))
                .then(pl.lit("Roughing the Kicker"))
                .when(pl.col("text").str.contains("(?i)delay of game"))
                .then(pl.lit("Delay of Game"))
                .when(pl.col("text").str.contains("(?i)targeting"))
                .then(pl.lit("Targeting"))
                .when(pl.col("text").str.contains("(?i)face mask"))
                .then(pl.lit("Face Mask"))
                .when(pl.col("text").str.contains("(?i)illegal forward pass"))
                .then(pl.lit("Illegal Forward Pass"))
                .when(pl.col("text").str.contains("(?i)intentional grounding"))
                .then(pl.lit("Intentional Grounding"))
                .when(pl.col("text").str.contains("(?i)illegal kicking"))
                .then(pl.lit("Illegal Kicking"))
                .when(pl.col("text").str.contains("(?i)illegal conduct"))
                .then(pl.lit("Illegal Conduct"))
                .when(pl.col("text").str.contains("(?i)kick catching interference"))
                .then(pl.lit("Kick Catch Interference"))
                .when(pl.col("text").str.contains("(?i)kick catch interference"))
                .then(pl.lit("Kick Catch Interference"))
                .when(pl.col("text").str.contains("(?i)unnecessary roughness"))
                .then(pl.lit("Unnecessary Roughness"))
                .when(pl.col("text").str.contains("(?i)Penalty, UR"))
                .then(pl.lit("Unnecessary Roughness"))
                .when(pl.col("text").str.contains("(?i)roughing the snapper"))
                .then(pl.lit("Roughing the Snapper"))
                .when(pl.col("text").str.contains("(?i)illegal blindside block"))
                .then(pl.lit("Illegal Blindside Block"))
                .when(pl.col("text").str.contains("(?i)unsportsmanlike conduct"))
                .then(pl.lit("Unsportsmanlike Conduct"))
                .when(pl.col("text").str.contains("(?i)running into (?:the )?kicker"))
                .then(pl.lit("Running Into Kicker"))
                .when(pl.col("text").str.contains("(?i)failure to wear required equipment"))
                .then(pl.lit("Failure to Wear Required Equipment"))
                .when(pl.col("text").str.contains("(?i)player disqualification"))
                .then(pl.lit("Player Disqualification"))
                .when(pl.col("text").str.contains("(?i)disconcerting"))
                .then(pl.lit("Disconcerting Signals"))
                .when(pl.col("text").str.contains(r"(?i)\bleaping\b"))
                .then(pl.lit("Leaping"))
                # disposition-only labels LAST: they fire only when no foul name
                # was recognizable in the text
                .when(pl.col("penalty_offset") == 1)
                .then(pl.lit("Offsetting"))
                .when(pl.col("penalty_declined") == 1)
                .then(pl.lit("Declined"))
                .when(pl.col("penalty_flag") == True)
                .then(pl.lit("Missing")),
            )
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
                # ", accepted"). CBS writes it without the comma.
                .then(
                    pl.coalesce(
                        pl.col("penalty_text").str.extract(r"(?i)\b(\d{1,3}) yards?,? accepted\b", 1),
                        pl.col("penalty_text").str.extract(r"\(?(-?\d{1,3})\)?\s*(?i:yards?|yds?)\b", 1),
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

    def __add_play_category_flags(self, play_df):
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
                # --- Sacks -----
                sack=pl.when(pl.col("type.text").is_in(["Sack"]))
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
                int=pl.col("type.text").is_in(["Interception Return", "Interception Return Touchdown"])
                | _fumble_recovery_pick(),  # also the pick fumbled back into the passer's own TD (401013365)
                int_td=pl.col("type.text").is_in(["Interception Return Touchdown"]),
                # --- Pass Completions, Attempts and Targets -------
                # each type arm needs ``pass``: a run ``_type_espn_scored_rows`` retyped "Passing Touchdown"
                # stays a rush, with no completion, attempt or target (NM-0293)
                completion=pl.when(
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
                .otherwise(False),
                # A grounded throw ESPN types "Sack" is a sack, not an attempt or a target, though the vendor text
                # calls it "pass incomplete short middle ... Intentional Grounding" (401757284). ESPN's 2025-26 box
                # leaves it out of the attempts in 119 of 130 team games and counts it in 5. nflfastR books an NFL
                # grounding as an incomplete attempt; college scoring does not.
                pass_attempt=pl.when(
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
                target=pl.when(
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
                pass_breakup=pl.when(pl.col("text").str.contains("(?i)broken up by")).then(True).otherwise(False),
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
                pass_td=pl.when(_touchdown_negated())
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
                rush_td=pl.when(_touchdown_negated())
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
                # --- Change of possession via turnover
                turnover_vec=pl.col("type.text").is_in(turnover_vec),
                offense_score_play=pl.col("type.text").is_in(offense_score_vec),
                defense_score_play=pl.col("type.text").is_in(defense_score_vec),
                downs_turnover=pl.when(
                    (pl.col("type.text").is_in(normalplay))
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4)
                    .and_(pl.col("penalty_1st_conv") == False),
                )
                .then(True)
                .otherwise(False),
                # --- Touchdowns ----
                scoring_play=pl.col("type.text").is_in(scores_vec),
                # Two text styles: "punt for 43 yards" (through 2024) and the 2025 vendor
                # template's jersey style, "#43 M.Chiumento punt 43 yards to the OSU36".
                # "punt for a loss of 12 yards" is a punt that ended 12 yards BEHIND the line of
                # scrimmage, which ESPN's own field position confirms (7 of the 9 rows in a
                # 2004-2026 sample that state no return: the next snap is exactly N yards behind
                # the punt spot). cfbfastR reads the same clause unsigned (R/helper_pbp_add_yardage.R
                # :235-240), so published +12 punts are a shared defect, reported for the R side.
                yds_punted=pl.coalesce(_punt_for_yards(), _espn_text.jersey_punt_yards()),
                yds_punt_gained=pl.when(pl.col("punt") == True).then(pl.col("statYardage")).otherwise(None),
                # a kick a penalty wiped out (NO PLAY) is no attempt, as nflverse's field_goal_attempt
                fg_attempt=pl.when(
                    (pl.col("type.text").str.contains(r"(?i)Field Goal")).or_(
                        pl.col("text").str.contains(r"(?i)Field Goal"),
                    )
                    & (_no_play_kick() == False),
                )
                .then(True)
                .otherwise(False),
                fg_made=_fg_made() & (_no_play_kick() == False),
                # "47 Yd Field Goal Good" (through 2024) or the jersey style's "field goal
                # attempt from 26 yards GOOD" / "NO GOOD" / "BLOCKED" (2025).
                yds_fg=pl.coalesce(
                    pl.col("text")
                    .str.extract(
                        r"(?i)(\d+)\s?Yd Field|(?i)(\d+)\s?YD FG|(?i)(\d+)\s?Yard FG|(?i)(\d+)\s?Field|(?i)(\d+)\s?Yard Field",
                        0,
                    )
                    .str.extract(r"(\d+)")
                    .cast(pl.Int32),
                    _espn_text.jersey_fg_yards(),
                ),
            )
            # who hurried the throw: name + jersey from the text, the id later from the defense's roster
            .with_columns(_qb_hurrier_cols())
            .with_columns(
                pl.when(pl.col("fg_attempt") == True)
                .then(pl.col("yds_fg") - 17)
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone"),
            )
            .with_columns(
                pl.when(
                    (pl.col("start.yardsToEndzone").is_null())
                    .and_(pl.col("type.text").is_in(kickoff_vec) == False)
                    .and_(pl.col("start.pos_team.id") == pl.col("homeTeamId")),
                )
                .then(100 - pl.col("start.yardLine").cast(pl.Int32))
                .when(
                    (pl.col("start.yardsToEndzone").is_null())
                    .and_(pl.col("type.text").is_in(kickoff_vec) == False)
                    .and_(pl.col("start.pos_team.id") == pl.col("awayTeamId")),
                )
                .then(pl.col("start.yardLine").cast(pl.Int32))
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone"),
            )
            .with_columns(
                pos_unit=pl.when(pl.col("punt") == True)
                .then(pl.lit("Punt Offense"))
                .when(pl.col("kickoff_play") == True)
                .then(pl.lit("Kickoff Return"))
                .when(pl.col("fg_attempt") == True)
                .then(pl.lit("Field Goal Offense"))
                .when(pl.col("type.text") == "Defensive 2pt Conversion")
                .then(pl.lit("Offense"))
                .otherwise(pl.lit("Offense")),
                def_pos_unit=pl.when(pl.col("punt") == True)
                .then(pl.lit("Punt Return"))
                .when(pl.col("kickoff_play") == True)
                .then(pl.lit("Kickoff Defense"))
                .when(pl.col("fg_attempt") == True)
                .then(pl.lit("Field Goal Defense"))
                .when(pl.col("type.text") == "Defensive 2pt Conversion")
                .then(pl.lit("Defense"))
                .otherwise(pl.lit("Defense")),
                # --- Lags/Leads play type ----
                lead_play_type=pl.col("type.text").shift(-1),
                sp=pl.when(
                    (pl.col("fg_attempt") == True).or_(pl.col("punt") == True).or_(pl.col("kickoff_play") == True),
                )
                .then(True)
                .otherwise(False),
                play=pl.when(pl.col("type.text").is_in(["Timeout", "End Period", "End of Half", "Penalty"]) == False)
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
            .with_columns(
                scrimmage_play=pl.when(
                    (pl.col("sp") == False)
                    .and_(pl.col("kneel_down") == False)
                    .and_(
                        pl.col("type.text").is_in(
                            [
                                "Timeout",
                                "Extra Point Good",
                                "Extra Point Missed",
                                "Two-Point Pass",
                                "Two-Point Rush",
                                "Penalty",
                            ],
                        )
                        == False,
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
            .with_columns(
                change_of_pos_team=pl.when(pl.col("change_of_poss").is_null())
                .then(False)
                .otherwise(pl.col("change_of_pos_team")),
                pos_score_diff_end=pl.when(
                    (
                        (pl.col("type.text").is_in(end_change_vec)).and_(
                            pl.col("start.pos_team.id") != pl.col("end.pos_team.id"),
                        )
                    ).or_(pl.col("downs_turnover") == True),
                )
                .then(-1 * pl.col("pos_score_diff"))
                .otherwise(pl.col("pos_score_diff")),
            )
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
                fumble_lost=pl.when((pl.col("fumble_vec") == True).and_(pl.col("change_of_pos_team") == True))
                .then(True)
                .otherwise(False),
                fumble_recovered=pl.when((pl.col("fumble_vec") == True).and_(pl.col("change_of_pos_team") == False))
                .then(True)
                .otherwise(False),
            )
        )

        # --- nflfastR-compatible scoring event result columns ---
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

    def __add_yardage_cols(self, play_df):
        # A5 (0.36-live): some ESPN feeds (the 2024 Week 1 batch) report
        # statYardage==0 on completions that actually gained yards (the text carries
        # no "for N yards"). Rebuild the yardage from the yardline delta -- on RAW
        # yardlines, since this runs before __process_epa clamps end-of-half to 99 --
        # using ``start - (100 - end)`` when the play flipped possession (cross-team)
        # and ``start - end`` otherwise. Gated on the ``completion`` flag (NOT a
        # "complete to" text match -- that substring also matches "incomplete to" and
        # would wrongly rebuild incompletions), and on non-penalty plays
        # (penalty_detail null) so the penalty-residual chain below -- which only fires
        # when penalty_detail is set -- is untouched. Completions are never
        # interceptions, so A3's interception handling is also unaffected.
        play_df = play_df.with_columns(
            statYardage=pl.when(
                (pl.col("completion") == True)
                .and_(pl.col("statYardage") == 0)
                .and_(pl.col("penalty_detail").is_null())
                .and_(pl.col("start.team.id") != pl.col("end.team.id")),
            )
            .then((pl.col("start.yardsToEndzone") - (100 - pl.col("end.yardsToEndzone"))).cast(pl.Int64))
            .when(
                (pl.col("completion") == True)
                .and_(pl.col("statYardage") == 0)
                .and_(pl.col("penalty_detail").is_null()),
            )
            .then((pl.col("start.yardsToEndzone") - pl.col("end.yardsToEndzone")).cast(pl.Int64))
            .otherwise(pl.col("statYardage")),
        )
        # The offense's gain ends at the turnover: every "for N yards" after an
        # interception or a lost fumble is the defender's return, and reading past the
        # clause booked it as receiving / rushing yards (O3). The guards still read the
        # whole text, so the "intercepted" -> 0 branches below still fire.
        _gain_text = _espn_text.before_turnover("cleaned_text")
        # The receiver's own gain ends at a lateral after the catch: "complete to X ... for 12
        # yards to the UTEP37 lateral to Y for 3 yards loss" read the lateral's "3 yards loss"
        # as the catch's (401757309896: -3 for a 12-yard catch).
        _catch_text = _gain_text.str.replace(_LATERAL_AFTER_CATCH_RE, "${1}")
        # A run's stated loss is read up to the turnover first, and past it only when the text
        # carries it nowhere else: 2023 files some fumbled runs twice ("run for 7 yds ... fumbled,
        # ... rush middle for 7 yards loss ..."), the loss only in the second copy (43 rows).
        _rush_loss_yards = pl.coalesce(
            _gain_text.str.extract(_FOR_N_YARDS_LOSS_RE), pl.col("cleaned_text").str.extract(_FOR_N_YARDS_LOSS_RE)
        ).cast(pl.Int32)
        play_df = play_df.with_columns(
            # Rush yardage reads cleaned_text (direction word stripped) so
            # "rush middle for 5 yards" -> "rush for 5 yards" matches; raw `text`
            # silently missed every direction-carrying rush on modern ESPN feeds.
            yds_rushed=pl.when(
                (pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)run for no gain"))
            )
            .then(0)
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)for no gain")))
            .then(0)
            # "a" is optional: 2005 writes "rush for loss of 1 yard to the Wyom32" (EX-1.2-a).
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)run for (?:a )?loss of")))
            .then(-1 * _gain_text.str.extract(r"(?i)run for (?:a )?loss of (\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)rush for (?:a )?loss of")))
            .then(-1 * _gain_text.str.extract(r"(?i)rush for (?:a )?loss of (\d+)").cast(pl.Int32))
            # ESPN "for N yds loss" (0.36-live port) -- ahead of "rush for", which reads it as a gain.
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(_FOR_N_YARDS_LOSS_RE)))
            .then(-1 * _rush_loss_yards)
            # The five guards below (run for / rush for / Yd Run / Yd Rush / Yard Rush) name the number
            # their reader extracts, so a text the reader cannot parse falls through instead of stopping
            # on a null (EX-1.2-a): "1 Yd Run (X Run for Two-Point Conversion)" is not a "run for N", and
            # "Joseph Banyard rush ..." is not a "N Yard Rush". The "rushed" and kneel branches are not
            # guarded that way, and the guards read cleaned_text while the readers stop at the turnover.
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)run for -?\d")))
            .then(_gain_text.str.extract(r"(?i)run for (-?\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)rush for -?\d")))
            .then(_gain_text.str.extract(r"(?i)rush for (-?\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ Yd Run")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yd Run").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ Yd Rush")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yd Rush").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ Yard Rush")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yard Rush").cast(pl.Int32))
            # ESPN "N yds gain" phrasing (0.36-live port)
            .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ y\w*ds gain")))
            .then(_gain_text.str.extract(r"(?i)(\d+) y\w*ds gain").cast(pl.Int32))
            .when(
                (pl.col("rush") == True)
                .and_(pl.col("cleaned_text").str.contains("(?i)rushed"))
                .and_(pl.col("cleaned_text").str.contains("(?i)touchdown") == False),
            )
            # "yards?": 2004-05 writes "rushed up the middle for 1 yard." (EX-1.2-a)
            .then(_gain_text.str.extract(r"(?i)for (-?\d+) yards?\b").cast(pl.Int32))
            .when(
                (pl.col("rush") == True)
                .and_(pl.col("cleaned_text").str.contains("(?i)rushed"))
                .and_(pl.col("cleaned_text").str.contains("(?i)touchdown") == True),
            )
            .then(_gain_text.str.extract(r"(?i)for a (\d+) yard").cast(pl.Int32))
            # Kneels: "Kneel down by TEAM at WVU48 (team loss of 2)", "... for loss of 2 yards",
            # or "D. Brown takes a knee" with no number. The text wins -- 2024 vendor kneels
            # often carry statYardage 0 beside "(team loss of 2)" -- then ESPN's statYardage.
            .when((pl.col("rush") == True).and_(pl.col("kneel_down") == True).and_(pl.col("penalty_detail").is_null()))
            .then(
                pl.coalesce(
                    -1 * pl.col("cleaned_text").str.extract(r"(?i)loss of (\d+)").cast(pl.Int32),
                    pl.col("statYardage").cast(pl.Int32),
                )
            )
            # Any other rush no reader matched: a vendor rush that states no yardage ("Wolff,Hayden
            # rush left (Murdock,Red)."), a jersey-numbered one, or the 2004-13 directional form
            # ("rush up the middle for 21 yards", the direction words between "rush" and "for").
            # statYardage equals the text-parsed yards on 99.98% of plain rushes (2008, 2011,
            # 2016, 2024, 2025), so it stands in. Not on fumbles or flags, where it can carry the
            # return or the enforcement (a foul named without "penalty" sets only penalty_detail).
            .when(
                (pl.col("rush") == True)
                .and_(pl.col("fumble_vec").fill_null(False) == False)
                .and_(pl.col("penalty_flag").fill_null(False) == False)
                .and_(pl.col("penalty_detail").is_null())
            )
            .then(pl.col("statYardage").cast(pl.Int32))
            # A fumbled or flagged rush whose verb and yardage are split by direction words ("rush
            # over left tackle for 3 yards, ... SMU penalty 15 yard personal foul", "rush over right
            # guard for 11 yards, fumbled, ... recovered by Cal"): the text states the carry, read
            # up to the turnover. After the statYardage stand-in, so only these rows move.
            .when(
                (pl.col("rush") == True).and_(
                    _gain_text.str.contains(r"(?i)\b(?:rush|run)\b[^,]*? for (?:a )?loss of \d")
                )
            )
            .then(-1 * _gain_text.str.extract(r"(?i)\b(?:rush|run)\b[^,]*? for (?:a )?loss of (\d+)").cast(pl.Int32))
            .when(
                (pl.col("rush") == True).and_(_gain_text.str.contains(r"(?i)\b(?:rush|run)\b[^,]*? for -?\d+ yards?\b"))
            )
            .then(_gain_text.str.extract(r"(?i)\b(?:rush|run)\b[^,]*? for (-?\d+) yards?\b").cast(pl.Int32))
            .otherwise(None),
            # Receiving yardage reads cleaned_text so the "complete to" guard fires
            # on modern "complete short middle to ..." phrasing (raw `text` left it
            # null on every completion, zeroing the receiving box-score yards).
            yds_receiving=pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("cleaned_text").str.contains(r"(?i)complete to"))
                .and_(_catch_text.str.contains(r"(?i)for no gain")),
            )
            .then(0)
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("cleaned_text").str.contains(r"(?i)complete to"))
                # "for loss of 6 yds" (no "a") is a loss too, as on the rush side
                .and_(_catch_text.str.contains(r"(?i)for (?:a )?loss of")),
            )
            .then(-1 * _catch_text.str.extract(r"(?i)for (?:a )?loss of (\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("cleaned_text").str.contains(r"(?i)complete to"))
                # up to the turnover only: a review's "(Original Play: ... pass complete ... for 3
                # yards loss)" after a sack's fumble is not this play's catch (401856783)
                .and_(_catch_text.str.contains(_FOR_N_YARDS_LOSS_RE)),
            )
            .then(-1 * _catch_text.str.extract(_FOR_N_YARDS_LOSS_RE).cast(pl.Int32))
            .when((pl.col("pass") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)complete to")))
            .then(_catch_text.str.extract(r"(?i)for (-?\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True).and_(
                    pl.col("cleaned_text").str.contains(
                        r"(?i)incomplete|(?i) sacked|(?i)intercepted|(?i)pass defensed",
                    ),
                ),
            )
            .then(0)
            .when((pl.col("pass") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)incompletion")))
            .then(0)
            .when((pl.col("pass") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)Yd pass")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yd pass").cast(pl.Int32))
            .otherwise(None),
            yds_int_return=pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("int_td") == True)
                .and_(pl.col("text").str.contains(r"(?i)Yd Interception Return")),
            )
            .then(pl.col("text").str.extract(r"(?i)(.+)Yd Interception Return").str.extract(r"(\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("int") == True)
                .and_(pl.col("text").str.contains(r"(?i)for no gain")),
            )
            .then(0)
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("int") == True)
                .and_(pl.col("text").str.contains(r"(?i)for a loss of")),
            )
            .then(-1 * pl.col("text").str.extract(r"(?i)for a loss of (\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True).and_(pl.col("int") == True).and_(pl.col("text").str.contains(r"(?i)for a TD")),
            )
            .then(_signed_yards(pl.col("text").str.extract(r"(?i)return\s+for (.+)"), before_fumble=True))
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("int") == True)
                .and_(pl.col("text").str.contains(_RETURN_N_YARDS_RE))
            )
            .then(_signed_yards(pl.col("text").str.extract(_RETURN_N_YARDS_RE, 1)))
            .when((pl.col("pass") == True).and_(pl.col("int") == True))
            .then(
                _signed_yards(
                    pl.col("text").str.replace("for a 1st", "").str.extract(r"(?i)for (.+)"), before_fumble=True
                ),
            )
            .otherwise(None),
            yds_kickoff=pl.when(pl.col("kickoff_play") == True)
            # "S. Turner kick for 65 yds,J. Price return for 100 yds for a TD" -- the 2025 short
            # form drops the "off", and every such row came out null
            .then(pl.col("text").str.extract(r"(?i)kick(?:off)? for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
            yds_kickoff_return=pl.when((pl.col("kickoff_play") == True).and_(pl.col("kickoff_tb") == True))
            .then(100 - cfb_touchback_yardline_expr(pl.col("season")))
            .when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("text").str.contains(r"(?i)for no gain").or_(_is_fair_catch())),
            )
            .then(0)
            .when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("text").str.contains(r"(?i)out-of-bounds|out of bounds"))
                .and_(pl.col("text").str.contains(_RETURNER_STEPPED_OUT_RE) == False),
            )
            .then(cfb_kickoff_out_of_bounds_spot_expr(pl.col("season")))
            .when((pl.col("kickoff_downed") == True).or_(pl.col("kickoff_fair_catch") == True))
            .then(0)
            .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(r"(?i)returned by")))
            .then(_signed_yards(pl.col("text").str.extract(r"(?i)returned by (.+)"), before_fumble=True))
            .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(r"(?i)return\s+for")))
            .then(_signed_yards(pl.col("text").str.extract(r"(?i)return\s+for (.+)"), before_fumble=True))
            .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(_RETURN_N_YARDS_RE)))
            .then(_signed_yards(pl.col("text").str.extract(_RETURN_N_YARDS_RE, 1)))
            .otherwise(None),
            yds_punted=pl.when((pl.col("punt") == True).and_(pl.col("punt_blocked") == True))
            .then(0)
            .when(pl.col("punt") == True)
            .then(_punt_for_yards())
            .otherwise(None),
            yds_punt_return=pl.when((pl.col("punt") == True).and_(pl.col("punt_tb") == True))
            .then(20)
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)fair catch|fair caught")))
            .then(0)
            .when(
                (pl.col("punt") == True).and_(
                    (pl.col("punt_downed") == True)
                    .or_(pl.col("punt_oob") == True)
                    .or_(pl.col("punt_fair_catch") == True),
                ),
            )
            .then(0)
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)no return|no gain")))
            .then(0)
            # Losses first: the generic branches grab the first unsigned int,
            # so "returns for a loss of 9 yards" stored +9 (2,482 rows measured).
            # Read inside the return clause: in "punt for a loss of 8 yards, returned by Ryne Robinson
            # for a loss of 56 yards" the first loss is the punt's (262522509). 40 characters hold the name: 20
            # left 116 losses null ("returned by Jerome Touchstone for a loss of 3 yards", 252532305).
            .when(
                (pl.col("punt") == True).and_(
                    pl.col("text").str.contains(r"(?i)return(?:s|ed)?[^,]{0,40}? for a loss of \d+")
                )
            )
            .then(
                -1 * pl.col("text").str.extract(r"(?i)return(?:s|ed)?[^,]{0,40}? for a loss of (\d+)", 1).cast(pl.Int32)
            )
            # Dominant 2005-2013 shape, previously never matched: 18,746 real
            # returns carried NULL yardage ("...punt for 39 yards, returned by
            # Haruki Nakamura for 1 yard to the Cincy 16.").
            .when(
                (pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)returned by .{2,40}? for -?\d+ yard"))
            )
            .then(pl.col("text").str.extract(r"(?i)returned by .{2,40}? for (-?\d+) yard", 1).cast(pl.Int32))
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)returned -?\d+ yards")))
            .then(_signed_yards(pl.col("text").str.extract(r"(?i)returned (.+)"), before_fumble=True))
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(_RETURN_N_YARDS_RE)))
            .then(_signed_yards(pl.col("text").str.extract(_RETURN_N_YARDS_RE, 1)))
            .when((pl.col("punt") == True).and_(pl.col("punt_blocked") == False))
            .then(_signed_yards(pl.col("text").str.extract(r"(?i)returns for (.+)"), before_fumble=True))
            .when((pl.col("punt") == True).and_(pl.col("punt_blocked") == True))
            .then(_signed_yards(pl.col("text").str.extract(r"(?i)return\s+for (.+)"), before_fumble=True))
            .otherwise(None),
            # "return for 3 yds" (2014+) and "returned for a 33 yard touchdown" (2004-06), read after
            # the fumble: an interception or punt return before it is not the fumble's return
            # ("pass intercepted by X, returned for 19 yards, fumbled by X ..." returned nothing)
            yds_fumble_return=pl.when((pl.col("fumble_vec") == True).and_(pl.col("kickoff_play") == False))
            .then(
                pl.when(_fumble_return_by_spots().is_not_null())
                .then(_fumble_return_by_spots())
                .when(pl.col("text").str.contains("(?i)fumbl"))
                .then(_signed_yards(pl.col("text").str.extract(r"(?is)fumbl.*?return(?:ed)?\s+for (.+)")))
                .otherwise(_signed_yards(pl.col("text").str.extract(r"(?i)return(?:ed)?\s+for (.+)")))
            )
            .otherwise(None),
            # The first number after "sacked" is the YARDLINE in 2004-2007 text --
            # "sacked by Pierre Bell at the ECaro 48 for a loss of 8 yards" -- so the
            # positional grab stored -48 for an 8-yard sack. 2,227 of 2,283 sacks in
            # 2005 disagreed with their own "loss of N" clause, 1,393 of them by more
            # than 25 yards. The stated loss is authoritative wherever it appears
            # (98%+ of sack rows in every era); the positional grab is the fallback.
            # Two stated forms carry the loss: "for a loss of N yards" (2004-2013) and
            # "sacked by X for N yds" (2014+; 2025's vendor feed writes "for -6 yds"). A sack row with neither -- "sacked by
            # Wendell Chavis, fumbled at the SMU 30, recovered by ..." -- states no
            # loss at all, and the old positional grab returned the yardline (-30) for
            # it. Null is the honest value there; a number that is really a yardline
            # is the defect class this branch exists to remove.
            yds_sacked=pl.when(pl.col("sack") == True)
            .then(
                pl.coalesce(
                    -1 * pl.col("text").str.extract(r"(?i)loss of (\d+)", 1).cast(pl.Int32, strict=False),
                    -1
                    * pl.col("text").str.extract(r"(?i)sacked\b[^,]*?\bfor -?(\d+) y", 1).cast(pl.Int32, strict=False),
                )
            )
            .otherwise(None),
        ).with_columns(
            # a declined / offsetting foul moves no yards unless the text then enforces another
            # ("PENALTY COLO Holding declined COLO Holding (#20 C.Thomas) 10 yards from TTU27 to TTU37"). The old
            # test read penalty_detail labels ("Penalty Declined") it is never given: a named foul keeps its name.
            yds_penalty=pl.when(
                ((pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)) & ~_penalty_enforced()
            )
            .then(0)
            .when(pl.col("yds_penalty").is_not_null())
            .then(pl.col("yds_penalty"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("rush") == True),
            )
            .then(pl.col("statYardage") - pl.col("yds_rushed"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("int") == True),
            )
            .then(pl.col("statYardage") - pl.col("yds_int_return"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("pass") == True)
                .and_(pl.col("sack") == False)
                .and_(pl.col("type.text") != "Pass Incompletion"),
            )
            .then(pl.col("statYardage") - pl.col("yds_receiving"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("pass") == True)
                .and_(pl.col("sack") == False)
                .and_(pl.col("type.text") == "Pass Incompletion"),
            )
            .then(pl.col("statYardage"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("pass") == True)
                .and_(pl.col("sack") == True),
            )
            .then(pl.col("statYardage") - pl.col("yds_sacked"))
            .when(pl.col("type.text") == "Penalty")
            .then(pl.col("statYardage"))
            .otherwise(None),
        )
        # A completion whose text states no gain the readers above know -- 2025's "X pass to Y
        # for 4 yds" (no "complete"), 2024's "pass complete to Y for a 1ST down" (no yardage at
        # all) -- takes ESPN's statYardage: it equals the stated gain on all 79 such 2025 rows and
        # the field-position change on all 874 such 2024 rows. The completion flag keeps
        # incompletions and sacks out; a play with a penalty or a fumble is left alone, since its
        # statYardage can carry the enforcement or the return.
        play_df = play_df.with_columns(
            yds_receiving=pl.coalesce(
                pl.col("yds_receiving"),
                pl.when(
                    (pl.col("pass") == True)  # noqa: E712
                    & (pl.col("completion") == True)  # noqa: E712
                    & pl.col("penalty_detail").is_null()
                    & (pl.col("fumble_vec").fill_null(False) == False)  # noqa: E712
                ).then(pl.col("statYardage").cast(pl.Int32)),
            )
        )
        # The 2025 vendor template writes special teams in the NFL-like jersey style
        # -- "#43 M.Chiumento punt 43 yards to the OSU36 #0 B.Inniss return 16 yards
        # to the TEX48 (#81 N.Townsend), out of bounds", "#49 M.Diomede kickoff 65
        # yards to the TEX00, Touchback", "#96 C.Hawkins field goal attempt from 26
        # yards GOOD" -- which none of the "for N yards" / "returned by" branches
        # above read (every kick, punt, field-goal and return yardage came out null
        # on those games). The older phrasings keep their values; the jersey clauses
        # only fill what is still null, except a jersey return clause, which wins
        # over the flag-derived 0 (its ", out of bounds" tail is the returner's).
        _jersey_return = _espn_text.jersey_return_yards()
        play_df = play_df.with_columns(
            yds_kickoff=pl.when(pl.col("kickoff_play") == True)
            .then(pl.coalesce(pl.col("yds_kickoff"), _espn_text.jersey_kickoff_yards()))
            .otherwise(pl.col("yds_kickoff")),
            yds_punted=pl.when((pl.col("punt") == True).and_(pl.col("punt_blocked") == False))
            .then(pl.coalesce(pl.col("yds_punted"), _espn_text.jersey_punt_yards()))
            .otherwise(pl.col("yds_punted")),
            yds_fg=pl.coalesce(pl.col("yds_fg"), _espn_text.jersey_fg_yards()),
            yds_punt_return=pl.when((pl.col("punt") == True).and_(_jersey_return.is_not_null()))
            .then(_jersey_return)
            .otherwise(pl.col("yds_punt_return")),
            yds_kickoff_return=pl.when(
                (pl.col("kickoff_play") == True).and_(pl.col("kickoff_tb") == False).and_(_jersey_return.is_not_null()),
            )
            .then(_jersey_return)
            .otherwise(pl.col("yds_kickoff_return")),
        )
        return _unmirror_kick_landings(_derive_special_teams_from_field_position(play_df))

    def __add_air_yards_cols(self, play_df):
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

        play_df = play_df.with_columns(
            _catch_abbr=_spot_key(pl.col("text").str.extract(_CATCH_SPOT_RE, 1)),
            _catch_yardline=pl.col("text").str.extract(_CATCH_SPOT_RE, 2).cast(pl.Int64),
        )
        # Learn this game's text abbreviations from its end spots, then side the
        # catch spot with that map first; ESPN's abbreviation is only the fallback.
        sides = _spot_side_map(play_df)
        if sides.height:
            play_df = play_df.join(sides, on="_catch_abbr", how="left")
        else:
            play_df = play_df.with_columns(_catch_team=pl.lit(None, dtype=play_df.schema["pos_team"]))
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
            .then(pl.col("statYardage").cast(pl.Int64) - pl.col("air_yards"))
            .otherwise(pl.lit(None, dtype=pl.Int64)),
        )
        return play_df.drop("_catch_abbr", "_catch_yardline", "_catch_team")

    def __add_player_cols(self, play_df):
        play_df = (
            play_df.with_columns(
                # --- RB Names -----
                rush_player=pl.when(pl.col("rush") == True)
                .then(
                    _extract_player_name(
                        pl.col("text"),
                        r"(?i)(.{0,25} )run |(?i)(.{0,25} )\d{0,2} Yd Run|(?i)(.{0,25} )rush |(?i)(.{0,25}(?: \(\w{1,9}\))? )rushed ",
                    )
                    .str.replace(r"(?i) run |(?i) \d+ Yd Run|(?i) rush ", "")
                    .str.replace(r" \((.+)\)", ""),
                )
                .otherwise(None),
                # --- QB Names -----
                pass_player=pl.when(
                    (pl.col("pass") == True)
                    .and_(pl.col("sack_vec") == False)
                    .and_(pl.col("type.text") != "Passing Touchdown"),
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
                    (pl.col("pass") == True)
                    .and_(pl.col("sack_vec") == True)
                    .and_(pl.col("type.text") != "Passing Touchdown"),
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
                .otherwise(None),
            )
            .pipe(_espn_text.add_pass_names)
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
                .str.replace(r"(?i)the (.+)", "")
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
                sack_players=pl.when(
                    (pl.col("sack") == True).or_((pl.col("fumble_vec") == True).and_(pl.col("pass") == True)),
                )
                .then(
                    pl.coalesce(
                        pl.col("text")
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
                        .str.extract(
                            r"(?i)sacked for (?:loss of -?\d+ yards?|no gain) to the [A-Za-z]*\s?\d{0,2} \(([^()]+)\)"
                        )
                        .str.replace_all(r";\s*|,\s+(#)", " and $1"),
                    )
                )
                .otherwise(None),
            )
            .with_columns(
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
                sack_player1=pl.col("sack_players").str.replace(r"and (.+)", ""),
                sack_player2=pl.when(pl.col("sack_players").str.contains(r"and (.+)"))
                .then(pl.col("sack_players").str.replace(r"(.+) and", ""))
                .otherwise(None),
                # --- Interception Names -----
                interception_player=pl.when(pl.col("text").str.contains(r"(?i)yd interception return"))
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
                .otherwise(None),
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
                punter_player=pl.when(pl.col("type.text").str.contains("Punt"))
                .then(
                    pl.coalesce(
                        _espn_text.jersey_punter(),
                        _extract_player_name(pl.col("text"), r"(?i)(.{0,30}) punt|(?i)Punt by (.{0,30})")
                        .str.replace(r"(?i) punt", "")
                        .str.replace(r"(?i) for(.+)", "")
                        .str.replace(r"(?i)Punt by ", "")
                        .str.replace(r"(?i)\((.+)\)", "")
                        .str.replace(r"(?i) returned \d+", "")
                        .str.replace(r"(?i) returned", "")
                        .str.replace(r"(?i) no return", ""),
                    )
                )
                .otherwise(None),
                # --- Punt Returner Names ----
                punt_return_player=pl.when(pl.col("type.text").str.contains("Punt"))
                .then(
                    pl.coalesce(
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
                    .str.replace(r" for(.+)", "")
                    .str.replace(r",(.+)", "")
                    .str.replace(r"punt blocked by |for a(.+)", ""),
                )
                .otherwise(None),
            )
            .with_columns(
                punt_block_player=pl.when((pl.col("type.text").str.contains(r"(?i)yd return of blocked punt")))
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
                kickoff_player=pl.when(pl.col("type.text").str.contains(r"(?i)kickoff"))
                .then(
                    pl.coalesce(
                        _espn_text.jersey_kicker(),
                        _extract_player_name(pl.col("text"), r"(?i)(.{0,25}) kickoff|(.{0,25}) on-side").str.replace(
                            r"(?i) on-side| kickoff", ""
                        ),
                    )
                )
                .otherwise(None),
                # --- Kickoff Returner Names ----
                kickoff_return_player=pl.when(pl.col("type.text").str.contains(r"(?i)ickoff"))
                .then(
                    pl.coalesce(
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
                        .str.replace(
                            r"(?i) return|(?i) fumble|(?i) returned by|(?i)touchback by |(?i)fair catch by ", ""
                        )
                        .str.replace(r"(?i) at the.*", "")
                        .str.replace(r"(?i) to the.*", "")
                        .str.replace(r"\((.+)\)(.+)", ""),
                    )
                )
                .otherwise(None),
                # --- Field Goal Kicker Names ----
                fg_kicker_player=pl.when(pl.col("type.text").str.contains(r"(?i)Field Goal"))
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
                .otherwise(None),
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
                fg_block_player=pl.when(pl.col("type.text").str.contains(r"(?i)Field Goal"))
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
                .otherwise(None),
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
            .with_columns(
                fg_return_player=pl.when(
                    (pl.col("type.text").is_in(["Missed Field Goal Return", "Missed Field Goal Return Touchdown"])),
                )
                .then(
                    pl.col("text")
                    .str.extract(r"(?i)(.+)return")
                    .str.replace(r"(?i) return", "")
                    .str.replace(r"(?i)(.+),", ""),
                )
                .otherwise(pl.col("fg_return_player")),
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
                fumble_recovered_player=pl.when(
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
                .otherwise(None),
            )
            .with_columns(
                # Name-shaped recovered-by capture with an optional leading
                # ALL-CAPS team token ("recovered by SAC Noah St-Juste") -- the
                # abbr previously stayed glued to the name and the roster
                # attach failed. Legacy chain remains the fallback.
                fumble_recovered_player=pl.when(pl.col("type.text") == "Penalty")
                .then(None)
                .otherwise(
                    pl.coalesce(
                        # the jersey-anchored capture first (a two-token team is never the player, a full name is never
                        # cut to one token), main's team-or-name capture only where the text has no jersey
                        pl.col("text").str.extract(_RECOVERED_BY_JERSEY_RE, 1),
                        pl.col("text").str.extract(_RECOVERED_BY_NAME_RE, 1),
                        pl.col("fumble_recovered_player"),
                    )
                ),
            )
            .with_columns(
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
            )
            .drop(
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
            .with_columns(
                # A lateral is one row: "... pass complete short right to #12 D.Haughton caught at
                # TENN45, for 2 yards to the TENN39 lateral to #6 C.Nettles for 9 yards gain ...".
                # The catch, the carry and the return stay with the player who made them; the
                # first player to take a lateral is named here (nflfastR's lateral_receiver, as
                # in the NFL frame). 2004 files the recipient as the subject: "Jason Carter
                # (TA&M) took lateral and rushed for 2 yards." 2017-20 texts never name a
                # lateral. No lateral yards: since 2025 ESPN's per-carrier clauses do not add up
                # to the play's gain ("for 33 yards ... lateral to #1 D.Haskin for 29 yards
                # gain" on a 4-yard play).
                lateral_play=_ruling_text()
                .str.contains(r"(?i)\blaterals?(?: back)? to\b|\btook lateral\b")
                .fill_null(False),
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
        )
        return play_df

    def __add_text_features(self, play_df):
        """Formation, out of bounds, spots, review, kick crew and text tacklers (``cfb_text_features``)."""
        from sportsdataverse.cfb.cfb_text_features import _add_text_features  # it imports this module

        return _add_text_features(play_df)

    def __add_xp_suffix_cols(self, play_df):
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

        def _guard(e):
            # a captured "name" that is really a 2pt phrase is nulled
            return pl.when(e.str.contains("(?i)two|conversion")).then(pl.lit(None, dtype=pl.Utf8)).otherwise(e)

        # fill_null(False) is load-bearing: Kleene logic makes `False | null` null,
        # and (ncaa_result == "good") is null wherever the pattern did not match.
        old_name = pl.when(folded_kick_row).then(pl.col("text").str.extract(xp_old_re, 1))
        old_result = pl.when(folded_kick_row).then(pl.col("text").str.extract(xp_old_re, 2).str.to_lowercase())

        made = (made_name.is_not_null() | (ncaa_result == pl.lit("good")) | (old_result == pl.lit("good"))).fill_null(
            False
        )
        missed = (
            miss_kw_name.is_not_null()
            | _guard(miss_bare_name).is_not_null()
            | (ncaa_result == pl.lit("failed"))
            | old_result.is_in(["missed", "blocked", "no good"])
        ).fill_null(False)
        kicker = pl.coalesce(made_name, miss_kw_name, _guard(miss_bare_name), ncaa_name, old_name).str.strip_chars()

        # Through 2013 the try is its own row: "Extra point by Dave Rayner (MSU) is good."
        # (2004-06), "Felipe Macias extra point GOOD." (2007-13). The row is the attempt; its
        # result is in the text, else in the type. 46.6k such rows had no flags.
        standalone = (
            (pl.col("season") < CFB_ESPN_TRY_ON_TD_ROW_FROM)
            & (
                pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed"])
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

    def __add_attribution_cols(self, play_df):
        """Resolve the credited team per play (shared football attribution, CFB text parsers)."""
        play_df = _add_attribution_cols(
            play_df,
            parse_recovery_abbrevs=_parse_recovery_abbrevs,
            parse_recovery_sides=_recovery_sides_by_recoverer(self.__box_sides(play_df)),
            parse_penalty_team_side=_parse_penalty_team_side,
            parse_penalty_spot=_parse_penalty_spot,
            penalty_team_text=_penalty_team_text(),
            sign_penalty_yards=True,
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

    def __add_two_point_cols(self, play_df):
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
            & ~_ot_no_touchdown_before(play_df.columns)
        )
        own_try = (own_row & (repeat == False).fill_null(True)).fill_null(False)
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

    def __refine_play_types_post_attribution(self, play_df):
        """Correct two play-type labels that need the post-attribution turnover signal."""
        return _refine_play_types_post_attribution(play_df, normalplay=normalplay, end_change_vec=end_change_vec)

    def __add_series_data(self, play_df, series_start=None):
        """cfbfastR's series / first-down decomposition (shared football series module)."""
        return _add_series_data(
            play_df, penalty=penalty, normalplay=normalplay, series_start=series_start, wiped_can_convert=False
        )

    def __after_cols(self, play_df):
        play_df = (
            play_df.with_columns(
                new_down=pl.when(pl.col("type.text") == "Timeout")
                .then(pl.col("start.down"))
                .when((pl.col("type.text").is_in(penalty)).and_(pl.col("penalty_1st_conv") == True))
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == False),
                )
                .then(pl.col("start.down"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.down") + 1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.down") + 1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(1)
                .otherwise(pl.col("start.down")),
                new_distance=pl.when(pl.col("type.text") == "Timeout")
                .then(pl.col("start.distance"))
                .when((pl.col("type.text").is_in(penalty)).and_(pl.col("penalty_1st_conv") == True))
                .then(10)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == False),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(pl.col("start.distance"))
                .otherwise(pl.col("start.distance")),
                middle_8=pl.when(
                    (pl.col("start.adj_TimeSecsRem") >= 1560).and_(pl.col("start.adj_TimeSecsRem") <= 2040),
                )
                .then(True)
                .otherwise(False),
                # Field-position flags measure distance to the OPPONENT's goal line, not ESPN's
                # absolute yardLine. yardLine runs 0-100 across the field, so `<= 20` picked out
                # plays backed up against one particular end zone -- the red zone for the team going
                # one way and its own shadow for the team going the other. On 401864570 that left
                # goal_to_go false on all 8 plays ESPN itself labels "& Goal", and rz_play true on
                # 14 of the 24 real red-zone snaps.
                rz_play=pl.when(pl.col("start.yardsToEndzone") <= 20).then(True).otherwise(False),
                under_2=pl.when(pl.col("start.TimeSecsRem") <= 120).then(True).otherwise(False),
                # goal-to-go is an equality, not a threshold: the line to gain IS the goal line, so
                # the distance needed equals the yards remaining. `>=` would also swallow a feed row
                # where distance exceeds yards-to-goal, which is not a real down and distance.
                goal_to_go=pl.when(pl.col("start.distance") == pl.col("start.yardsToEndzone"))
                .then(True)
                .otherwise(False),
                scoring_opp=pl.when(pl.col("start.yardsToEndzone") <= 40).then(True).otherwise(False),
                # Gate on `rush`, the stuff-rate denominator, not `type.text == "Rush"`: a carry the
                # feed types as a fumble recovery or a safety is a rush in the denominator, so with the
                # literal type it could never count as a stuff (401856886: three carries lost 2-6
                # yards that way). cfbfastR's stuffed_run gates on `rush == 1` too. Kneels stay out.
                stuffed_run=pl.when(
                    (pl.col("rush") == True)
                    .and_(pl.col("yds_rushed") <= 0)
                    .and_(pl.col("kneel_down").fill_null(False) == False)
                )
                .then(True)
                .otherwise(False),
                stopped_run=pl.when(
                    (pl.col("rush") == True)
                    .and_(pl.col("yds_rushed") <= 2)
                    .and_(pl.col("kneel_down").fill_null(False) == False)
                )
                .then(True)
                .otherwise(False),
                # An "opportunity" is a carry where the blocking did its job, i.e. the run
                # REACHED 4 yards -- cfbfastR's espn_cfb_15 oracle is
                # `opportunity_run = ((rush == 1) & (yds_rushed >= 4))`, and the sibling
                # cfb-data producer agrees. This was inverted to `<= 4`, which also made
                # opp_highlight_yards identically 0 (its gate demanded <= 4 rushing yards
                # while highlight yards only accrue from 4 up, so the two could never
                # co-occur).
                # Gate on `rush`, not `type.text == "Rush"`. The literal play-type
                # string excludes "Rushing Touchdown" and "Fumble Recovery (Own)"
                # rushes, so a 4-yard rushing TD was not counted as an opportunity;
                # cfbfastR's oracle gates on `rush == 1`. It also left
                # adj_rush_yardage null on those plays while line_yards below gates
                # on `rush`, so the decomposition disagreed with itself.
                opportunity_run=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 4))
                .then(True)
                .otherwise(False),
                highlight_run=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 8))
                .then(True)
                .otherwise(False),
                # The standard per-yard adjusted-line-yards band (losses 120%, yards 0-4 100%, yards
                # 5-10 50%, beyond 10 0%; cap 7), the NFL processor's twin: the line takes half of
                # yards 5-10, the carrier (second level) the other half, open field everything past
                # 10, so the three parts sum to the carry. It was a 0-3 / 4-8 / cap 5.5 band (C-NF-3).
                adj_rush_yardage=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
                .then(10)
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 10))
                .then(pl.col("yds_rushed"))
                .otherwise(None),
            )
            .with_columns(
                line_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") < 0))
                .then(1.2 * pl.col("adj_rush_yardage"))
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 4))
                .then(pl.col("adj_rush_yardage"))
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 10))
                .then(4 + 0.5 * (pl.col("adj_rush_yardage") - 4))
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
                .then(7.0)
                .otherwise(None),
                second_level_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 4))
                .then(0.5 * (pl.col("adj_rush_yardage") - 4))
                .when(pl.col("rush") == True)
                .then(0)
                .otherwise(None),
                open_field_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
                .then(pl.col("yds_rushed") - pl.col("adj_rush_yardage"))
                .when(pl.col("rush") == True)
                .then(0)
                .otherwise(None),
            )
            .with_columns(
                highlight_yards=pl.col("second_level_yards") + pl.col("open_field_yards"),
            )
            .with_columns(
                opp_highlight_yards=pl.when(pl.col("opportunity_run") == True)
                .then(pl.col("highlight_yards"))
                .when((pl.col("opportunity_run") == False).and_(pl.col("rush") == True))
                .then(0)
                .otherwise(None),
                short_rush_success=pl.when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(True)
                .when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance")),
                )
                .then(False)
                .otherwise(None),
                short_rush_attempt=pl.when((pl.col("start.distance") < 2).and_(pl.col("rush") == True))
                .then(True)
                .when((pl.col("start.distance") >= 2).and_(pl.col("rush") == True))
                .then(False)
                .otherwise(None),
                # Power success is a run on 3rd or 4th down with TWO YARDS OR LESS to go, plus a run
                # on 1st- or 2nd-and-goal from the two or closer. The old form tested `distance < 2`,
                # which drops every 3rd-and-2 -- the most common power down there is -- and carried no
                # goal-line clause at all. The attempt flag's two branches were also identical, so its
                # False branch was unreachable and the column was True-or-null rather than boolean.
                _power_situation=(pl.col("rush") == True).and_(
                    (pl.col("start.down").is_in([3, 4]).and_(pl.col("start.distance") <= 2)).or_(
                        pl.col("start.down")
                        .is_in([1, 2])
                        .and_(pl.col("start.distance") == pl.col("start.yardsToEndzone"))
                        .and_(pl.col("start.yardsToEndzone") <= 2)
                    )
                ),
                early_down=pl.when(
                    ((pl.col("down_1") == True).or_(pl.col("down_2") == True)).and_(pl.col("scrimmage_play") == True),
                )
                .then(True)
                .otherwise(False),
                late_down=pl.when(
                    ((pl.col("down_3") == True).or_(pl.col("down_4"))).and_(pl.col("scrimmage_play") == True),
                )
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                power_rush_attempt=pl.when(pl.col("rush") == True).then(pl.col("_power_situation")).otherwise(None),
                power_rush_success=pl.when(pl.col("_power_situation"))
                .then(pl.col("statYardage") >= pl.col("start.distance"))
                .when(pl.col("rush") == True)
                .then(False)
                .otherwise(None),
            )
            .drop("_power_situation")
            .with_columns(
                early_down_pass=pl.when((pl.col("pass") == True).and_(pl.col("early_down") == True))
                .then(True)
                .otherwise(False),
                early_down_rush=pl.when((pl.col("rush") == True).and_(pl.col("early_down") == True))
                .then(True)
                .otherwise(False),
                late_down_pass=pl.when((pl.col("pass") == True).and_(pl.col("late_down") == True))
                .then(True)
                .otherwise(False),
                late_down_rush=pl.when((pl.col("rush") == True).and_(pl.col("late_down") == True))
                .then(True)
                .otherwise(False),
                # a later down whose distance the feed lost (NM-0293) is neither: null, not a silent False
                standard_down=pl.when(
                    pl.col("scrimmage_play")
                    & pl.col("start.down").is_in([2, 3, 4])
                    & pl.col("start.distance").is_null()
                )
                .then(None)
                .when((pl.col("scrimmage_play") == True).and_(pl.col("down_1") == True))
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_2") == True)
                    .and_(pl.col("start.distance") < 8),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_3") == True)
                    .and_(pl.col("start.distance") < 5),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_4") == True)
                    .and_(pl.col("start.distance") < 5),
                )
                .then(True)
                .otherwise(False),
                passing_down=pl.when(
                    pl.col("scrimmage_play")
                    & pl.col("start.down").is_in([2, 3, 4])
                    & pl.col("start.distance").is_null()
                )
                .then(None)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_2") == True)
                    .and_(pl.col("start.distance") >= 8),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_3") == True)
                    .and_(pl.col("start.distance") >= 5),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_4") == True)
                    .and_(pl.col("start.distance") >= 5),
                )
                .then(True)
                .otherwise(False),
                TFL=pl.when(
                    (pl.col("type.text") != "Penalty").and_(pl.col("sp") == False).and_(pl.col("statYardage") < 0),
                )
                .then(True)
                .when(pl.col("sack_vec") == True)
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                TFL_pass=pl.when((pl.col("TFL") == True).and_(pl.col("pass") == True)).then(True).otherwise(False),
                TFL_rush=pl.when((pl.col("TFL") == True).and_(pl.col("rush") == True)).then(True).otherwise(False),
                havoc=pl.when(pl.col("pass_breakup") == True)
                .then(True)
                .when(pl.col("TFL") == True)
                .then(True)
                .when(pl.col("int") == True)
                .then(True)
                .when(pl.col("forced_fumble") == True)
                .then(True)
                .otherwise(False),
            )
        )
        return play_df

    def __add_spread_time(self, play_df):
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

    def __calculate_ep_exp_val(self, matrix):
        return (
            matrix[:, 0] * ep_class_to_score_mapping[0]
            + matrix[:, 1] * ep_class_to_score_mapping[1]
            + matrix[:, 2] * ep_class_to_score_mapping[2]
            + matrix[:, 3] * ep_class_to_score_mapping[3]
            + matrix[:, 4] * ep_class_to_score_mapping[4]
            + matrix[:, 5] * ep_class_to_score_mapping[5]
            + matrix[:, 6] * ep_class_to_score_mapping[6]
        )

    def __process_epa(self, play_df):
        # B5 (0.36-live): a penalty row sitting BETWEEN a scoring play and the ensuing
        # kickoff (the 2024 USC/LSU edge) inherits the prior play's field position and
        # earns a large spurious EPA/WPA. Flag it and give it the kickoff-touchback
        # treatment below. The flag is positional: a Penalty row after a scoring play
        # and before a kickoff. It used to also require a score change on the row, which
        # a Penalty row shows only when ESPN's score on it is one row stale (0-7 between
        # a 7-7 touchdown and a 7-7 kickoff), a glitch the score repair now removes: in
        # a 345-game 2004-2026 sample the old test flagged 31 of the 42 such rows before
        # the repair and none after (mean |EPA| 2.2, max 8.0 on the unflagged), and
        # flagged 6 extra-point rows that merely mention a penalty. Timeouts and
        # extra-point rows are not Penalty rows and stay out.
        play_df = play_df.with_columns(
            penalty_assessed_on_kickoff=(
                _SCORED_OR_TWO_POINT_RUSH.shift(1)
                .and_(pl.col("kickoff_play").shift(-1) == True)
                .and_(pl.col("type.text") == "Penalty")
            ).fill_null(False),
        )
        # treat the flagged penalty like a kickoff for the start-state substitution
        kick_mask = (pl.col("type.text").is_in(kickoff_vec)).or_(pl.col("penalty_assessed_on_kickoff") == True)
        play_df = (
            play_df.with_columns(
                down=pl.when(kick_mask).then(1).otherwise(pl.col("start.down")),
                down_1=pl.when(kick_mask).then(True).otherwise(pl.col("down_1")),
                down_2=pl.when(kick_mask).then(False).otherwise(pl.col("down_2")),
                down_3=pl.when(kick_mask).then(False).otherwise(pl.col("down_3")),
                down_4=pl.when(kick_mask).then(False).otherwise(pl.col("down_4")),
                distance=pl.when(kick_mask).then(10).otherwise(pl.col("start.distance")),
            )
            .with_columns(
                pl.when(kick_mask).then(1).otherwise(pl.col("start.down")).alias("start.down"),
                pl.when(kick_mask).then(10).otherwise(pl.col("start.distance")).alias("start.distance"),
                pl.lit(99).alias("start.yardsToEndzone.touchback"),
            )
            .with_columns(
                pl.when(kick_mask)
                .then(cfb_touchback_yardline_expr(pl.col("season")))
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone.touchback"),
            )
            .with_columns(
                # B5: the flagged penalty's REAL start yardline is replaced by the
                # touchback yardline so EP_start / wp_before reflect the ensuing
                # kickoff, not the prior scoring play's field position. (Kickoffs keep
                # their real start yardline; only EP_start_touchback uses the 75/80.)
                pl.when(pl.col("penalty_assessed_on_kickoff") == True)
                .then(pl.col("start.yardsToEndzone.touchback"))
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone"),
            )
        )

        start_touchback_data = play_df[ep_start_touchback_columns]

        start_touchback_data.columns = ep_final_names
        # self.logger.info(start_data.iloc[[36]].to_json(orient="records"))

        dtest_start_touchback = DMatrix(start_touchback_data)
        EP_start_touchback_parts = ep_model.predict(dtest_start_touchback)
        EP_start_touchback = self.__calculate_ep_exp_val(EP_start_touchback_parts)

        start_data = play_df[ep_start_columns]
        start_data.columns = ep_final_names
        # self.logger.info(start_data.iloc[[36]].to_json(orient="records"))

        dtest_start = DMatrix(start_data)
        EP_start_parts = ep_model.predict(dtest_start)
        EP_start = self.__calculate_ep_exp_val(EP_start_parts)

        play_df = (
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
                pl.when((pl.col("end_of_half") == True).and_(pl.col("period") < 5))
                .then(99)
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
                pl.when((pl.col("end_of_half") == True).and_(pl.col("period") < 5))
                .then(True)
                .otherwise(pl.col("down_1_end"))
                .alias("down_1_end"),
                pl.when((pl.col("end_of_half") == True).and_(pl.col("period") < 5))
                .then(False)
                .otherwise(pl.col("down_2_end"))
                .alias("down_2_end"),
                pl.when((pl.col("end_of_half") == True).and_(pl.col("period") < 5))
                .then(False)
                .otherwise(pl.col("down_3_end"))
                .alias("down_3_end"),
                pl.when((pl.col("end_of_half") == True).and_(pl.col("period") < 5))
                .then(False)
                .otherwise(pl.col("down_4_end"))
                .alias("down_4_end"),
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
            .with_columns(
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

        end_data = play_df[ep_end_columns]
        end_data.columns = ep_final_names
        # self.logger.info(end_data.iloc[[36]].to_json(orient="records"))
        dtest_end = DMatrix(end_data)
        EP_end_parts = ep_model.predict(dtest_end)

        EP_end = self.__calculate_ep_exp_val(EP_end_parts)

        # B11: the counterfactual end state for an ACCEPTED penalty on a scrimmage
        # play that STANDS -- where the play would have ended had there been no flag.
        # The penalty's own effect is then EP(actual end) - EP(counterfactual end),
        # which is what EPA_penalty is meant to isolate and what the play-level EPA
        # cannot, since that folds the play and the flag together.
        #
        # What the fields mean here, each verified on 2024 rather than assumed:
        #   - end.yardsToEndzone INCLUDES the enforcement on these rows (78% of
        #     rushes equal yds_rushed +/- the penalty), so it is the actual end.
        #   - yds_rushed / yds_receiving / yds_sacked are the PLAY's own yardage;
        #     statYardage is the NET and is not usable for this.
        #   - the counterfactual is start - play_yards, NOT end + penalty_yards_net.
        #     The two agree on a tack-on enforcement and disagree on a spot-of-foul
        #     one: a 22-yard run with offensive holding ends at start+3, and the
        #     flag's true cost is the 22 yards plus 10, not 10.
        #   - the model reads these eight columns by name, and the published
        #     end.* values ARE the model inputs (instrumented: 181/181 rows of the
        #     end call match the emitted frame), so the same frame is safe to build
        #     the counterfactual features from. down_*_end are NOT derived from
        #     end.down -- B5 resets the feature flags independently -- so the
        #     counterfactual flags are built from scratch below, never from end.down.
        #
        # Scope, deliberately narrow: rush, completion, incompletion and sack only;
        # accepted (not declined, not offsetting); not a no-play (those need no
        # counterfactual -- the start state is it); not a standalone "Penalty" row
        # (a dead-ball foul with no snap, same reason); not a scoring play, a
        # turnover, or an end-of-half row; and not a fourth-down non-conversion,
        # whose counterfactual is the other team's ball. Kicks and returns are out
        # -- their end states are the subject of parts (b)-(e) and not yet safe
        # to build on. Everything outside scope is null, not guessed.
        _cf_scope = (
            (pl.col("penalty_flag") == True)
            .and_(pl.col("penalty_no_play") == False)
            .and_(pl.col("penalty_declined") == False)
            .and_(pl.col("penalty_offset") == False)
            .and_(pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]) == False)
            .and_((pl.col("rush") == True).or_(pl.col("pass") == True))
            .and_(_SCORED_OR_TWO_POINT_RUSH.not_())
            .and_(pl.col("is_turnover") != True)
            .and_(pl.col("end_of_half") != True)
            .and_(pl.col("start.yardsToEndzone").is_not_null())
            .and_(pl.col("start.distance").is_not_null())
            .and_(pl.col("start.down").is_not_null())
        )

        def _own(c: str) -> pl.Expr:  # the play's own gain, kept by _credit_to_spot_of_foul
            return pl.col(c) if c in play_df.columns else pl.lit(None, dtype=pl.Float64)

        _play_yards = (
            pl.when(pl.col("sack") == True)
            .then(pl.col("yds_sacked"))
            .when(pl.col("rush") == True)
            .then(pl.coalesce(_own("_yds_rushed_play"), pl.col("yds_rushed")))
            .when(pl.col("completion") == True)
            .then(pl.coalesce(_own("_yds_receiving_play"), pl.col("yds_receiving")))
            .when(pl.col("pass") == True)
            .then(pl.lit(0))
            .otherwise(None)
        )
        play_df = play_df.with_columns(_cf_play_yards=_play_yards.cast(pl.Float64))
        play_df = play_df.with_columns(
            _cf_converted=(pl.col("_cf_play_yards") >= pl.col("start.distance")),
            _cf_y2ez=(pl.col("start.yardsToEndzone") - pl.col("_cf_play_yards")).clip(1, 99),
        )
        play_df = play_df.with_columns(
            # a fourth-down play that did not convert would have been the other
            # team's ball: out of scope rather than modeled
            _cf_ok=_cf_scope.and_(pl.col("_cf_play_yards").is_not_null()).and_(
                (pl.col("_cf_converted") == True).or_(pl.col("start.down") < 4),
            ),
            _cf_down=pl.when(pl.col("_cf_converted") == True).then(1).otherwise(pl.col("start.down") + 1),
            _cf_distance=pl.when(pl.col("_cf_converted") == True)
            .then(pl.min_horizontal(pl.lit(10.0), pl.col("_cf_y2ez")))
            .otherwise(pl.col("start.distance") - pl.col("_cf_play_yards")),
        )
        cf_data = play_df.select(
            pl.col("end.TimeSecsRem"),
            pl.col("_cf_y2ez"),
            pl.col("_cf_distance"),
            (pl.col("_cf_down") == 1).alias("_cf_d1"),
            (pl.col("_cf_down") == 2).alias("_cf_d2"),
            (pl.col("_cf_down") == 3).alias("_cf_d3"),
            (pl.col("_cf_down") == 4).alias("_cf_d4"),
            pl.col("pos_score_diff_end"),
        )
        cf_data.columns = ep_final_names
        EP_penalty_cf_parts = ep_model.predict(DMatrix(cf_data))
        EP_penalty_cf = self.__calculate_ep_exp_val(EP_penalty_cf_parts)

        # Overtime has no clock, so the EP model reads every overtime snap as the last of a half (about 1.6
        # at 1st and 10 from the 25, where the possession is worth 4.67). The overtime drive model values it
        # instead (cfb_wp_overtime.ot_drive_ep), at the start state and at the end state, which is the next
        # snap's for a play the offense keeps; the scoring and turnover rows below take their points or 0, and
        # the tries keep their 0.92, as in regulation. The penalty counterfactual is valued the same way, so
        # EPA_penalty_direct compares like with like. A two-point shootout period and a row with no yards to
        # goal (the drive model returns NaN) keep the EP model.
        ot_rows = _ot_drive_rows(pl.col("period"), pl.col("season"))
        EP_start, EP_end, EP_penalty_cf = (
            _ot_drive_ep_on(play_df, state, ep)
            for state, ep in (
                (("start.yardsToEndzone", "start.down", "start.distance"), EP_start),
                (("end.yardsToEndzone", "end.down", "end.distance"), EP_end),
                (("_cf_y2ez", "_cf_down", "_cf_distance"), EP_penalty_cf),
            )
        )

        play_df = play_df.with_columns(
            EP_start_touchback=pl.lit(EP_start_touchback),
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

        # N38: "was the play ``lag_EP_end`` was forward-filled from a scoring play?".
        # Mirrors the ``lag_EP_end`` construction below exactly (skip Timeout rows,
        # forward-fill, shift), so it stays true across a RUN of Timeout rows -- ESPN
        # emits the same timeout twice in 400953391, and a plain ``lag_scoringPlay``
        # is False on the second one while its ``lag_EP_end`` is still the score's.
        lag_of_scoring_play = (
            pl.when(pl.col("type.text") == "Timeout")
            .then(None)
            .otherwise(pl.col("scoringPlay"))
            .forward_fill()
            .shift(1)
            == True
        )

        def _prev_play(col: str) -> pl.Expr:
            # ``col`` on the last row before this one that is not a clock stoppage
            return (
                pl.when(pl.col("type.text").is_in(_CLOCK_STOPPAGES))
                .then(None)
                .otherwise(pl.col(col))
                .forward_fill()
                .shift(1)
            )

        # The two-point try folded into a touchdown row: ESPN's structured result
        # (``two_point_conv_result``, from pointAfterAttempt) where the text names none --
        # "LJ Martin run for 9 yds for a TD (Jake Retzlaff intercepted)", "Dylan McDuffie 1 Yd
        # Run" -- else those rows fell through to the 6.92 unknown. A text "failed" still wins:
        # in the 6 rows where it disagrees with a value-2 pointAfterAttempt ("Two-Point Run
        # Conversion Failed", 2019-26), ESPN's score moved by 6.
        _lower = pl.col("text").str.to_lowercase()
        # The text names a two-point try: "(X pass to Y for Two-Point Conversion)", "(Two-Point
        # Conversion Failed)" (2014-26), and 2014's "(Two pt pass, X pass to Y GOOD)" / "(Two
        # pt rush, X GOOD)" (37 rows, all good; ESPN's score +8), which name no "conversion"
        # and took the 6.92 unknown. Not a bare "2 pt": 400547980's "PAT blocked, returned by
        # defense for 2 pt conv" is the defense's two.
        two_pt_named = _lower.str.contains(r"(?i)conversion|(?:two|2) pt (?:pass|rush)")
        two_pt_failed = two_pt_named.and_(_lower.str.contains(r"(?i)failed"))
        two_pt_good = two_pt_named.and_(_lower.str.contains(r"(?i)failed") == False)
        # The 2025+ vendor template trails the try after the touchdown's clock, penalty re-tries
        # and all: "... TOUCHDOWN, clock 13:34 #13 S.Robertson pass attempt failed PENALTY CIN
        # Pass Interference ... NO PLAY #23 M.Turner rush attempt Successful". The last attempt
        # is the one that stood; a review's "(Original Play: ... rush attempt failed)" is not an
        # attempt. It names no "conversion", and on 29 rows pointAfterAttempt is "NA"/0, so they
        # took the 6.92 unknown (ESPN's score +6). Where the text has such an attempt it decides
        # (it agrees with every two-point pointAfterAttempt in 2025-26). 2007-13 old-NCAA
        # touchdowns carry the same words ("... for a TOUCHDOWN. Rush attempt failed.", 2 rows).
        _last_attempt = (
            _lower.str.replace_all(r"\(original play:[^)]*\)", "")
            .str.extract_all(r"(?:pass|rush) attempt (?:failed|successful)")
            .list.last()
        )
        two_pt_failed = (
            pl.when(_last_attempt.is_not_null()).then(_last_attempt.str.ends_with("failed")).otherwise(two_pt_failed)
        )
        two_pt_good = (
            pl.when(_last_attempt.is_not_null()).then(_last_attempt.str.ends_with("successful")).otherwise(two_pt_good)
        )
        if "two_point_conv_result" in play_df.columns:
            two_pt_failed = (pl.col("two_point_conv_result") == "failure").fill_null(False).or_(two_pt_failed)
            two_pt_good = (
                (pl.col("two_point_conv_result") == "success")
                .fill_null(False)
                .or_(two_pt_good)
                .and_(two_pt_failed.not_())
            )
            # Where the scoreboard settled the result (an 8 or 6, __add_play_category_flags), the
            # result decides, not a text "failed" (sportsdataverse-py#1636).
            _settled = pl.col("pos_score_pts").abs().is_in([6, 8]) & pl.col("two_point_conv_result").is_not_null()
            two_pt_failed = (
                pl.when(_settled).then(pl.col("two_point_conv_result") == "failure").otherwise(two_pt_failed)
            )
            two_pt_good = pl.when(_settled).then(pl.col("two_point_conv_result") == "success").otherwise(two_pt_good)

        play_df = (
            play_df.with_columns(
                EP_start=pl.when(
                    pl.col("type.text").is_in(_TRY_TYPES),
                )
                .then(0.92)
                .otherwise(pl.col("EP_start")),
            )
            .with_columns(
                # End of Half
                EP_end=pl.when(
                    (pl.col("type.text").str.to_lowercase().str.contains(r"end of game")).or_(
                        pl.col("type.text").str.to_lowercase().str.contains(r"end of half"),
                    ),
                )
                .then(0)
                # Defensive 2pt Conversion
                .when(pl.col("type.text").is_in(["Defensive 2pt Conversion"]))
                .then(-2)
                # Safeties
                .when(
                    (pl.col("type.text").is_in(defense_score_vec)).and_(
                        pl.col("text").str.to_lowercase().str.contains(r"(?i)safety"),
                    ),
                )
                .then(-2)
                # Defense TD + Successful Two-Point Conversion
                .when((pl.col("type.text").is_in(defense_score_vec)).and_(two_pt_good))
                .then(-8)
                # Defense TD + Failed Two-Point Conversion
                .when((pl.col("type.text").is_in(defense_score_vec)).and_(two_pt_failed))
                .then(-6)
                # Defense TD + Kick/PAT Missed. Reads __add_xp_suffix_cols: the old text test
                # matched an upper-case "PAT" against lower-cased text, so it never fired.
                .when(
                    (pl.col("type.text").is_in(defense_score_vec))
                    .and_(pl.col("xp_attempt") == True)
                    .and_(pl.col("xp_made") == False),
                )
                .then(-6)
                # Defense TD + Kick/PAT Good
                .when(
                    (pl.col("type.text").is_in(defense_score_vec)).and_(
                        # "(Name KICK)"; xp_made adds the 2025+ vendor "#96 C.Hawkins kick attempt good"
                        pl.col("text").str.to_lowercase().str.contains(r"kick\)").or_(pl.col("xp_made") == True),
                    ),
                )
                .then(-7)
                # Defense TD
                .when(pl.col("type.text").is_in(defense_score_vec))
                .then(-6.92)
                # Offense TD + a try the defense returned for two, folded into the row
                # (defensive_two_point_conv above): 6 - 2
                .when(
                    (pl.col("type.text").is_in(offense_score_vec)).and_(pl.col("defensive_two_point_conv") == True)  # noqa: E712
                )
                .then(4)
                # Offense TD + Failed Two-Point Conversion
                .when((pl.col("type.text").is_in(offense_score_vec)).and_(two_pt_failed))
                .then(6)
                # Offense TD + Successful Two-Point Conversion
                .when((pl.col("type.text").is_in(offense_score_vec)).and_(two_pt_good))
                .then(8)
                # Offense Made FG
                .when(
                    (pl.col("type.text").is_in(offense_score_vec))
                    .and_(pl.col("type.text").str.to_lowercase().str.contains(r"(?i)field goal"))
                    .and_(pl.col("type.text").str.to_lowercase().str.contains(r"(?i)good")),
                )
                .then(3)
                # Offense TD + Kick/PAT Missed (see the defense branch)
                .when(
                    (pl.col("type.text").is_in(offense_score_vec))
                    .and_(pl.col("xp_attempt") == True)
                    .and_(pl.col("xp_made") == False),
                )
                .then(6)
                # Offense TD + Kick/PAT Good
                .when(
                    (pl.col("type.text").is_in(offense_score_vec)).and_(
                        # "(Name KICK)"; xp_made adds the 2025+ vendor "#96 C.Hawkins kick attempt good"
                        pl.col("text").str.to_lowercase().str.contains(r"kick\)").or_(pl.col("xp_made") == True),
                    ),
                )
                .then(7)
                # Offense TD
                .when(pl.col("type.text").is_in(offense_score_vec))
                .then(6.92)
                # Extra Point Good
                .when(pl.col("type.text").is_in(["Extra Point Good"]))
                .then(1)
                # Extra Point Missed
                .when(pl.col("type.text").is_in(["Extra Point Missed"]))
                .then(0)
                # Two-Point Conversion Good
                .when(pl.col("type.text").is_in(["Two-Point Conversion Good"]))
                .then(2)
                # Two-Point Conversion Missed
                .when(pl.col("type.text").is_in(["Two-Point Conversion Missed"]))
                .then(0)
                # Two Point Pass/Rush Missed: 2004-06 "2 point pass from X to Y is no good", and
                # 2019-26 overtime-shootout attempts "Two-Point Conversion failed" / "#1 X pass
                # attempt failed" (14 rows, which read as good and realized 2). A shootout row
                # with no text is read from ESPN's scoringPlay.
                .when(
                    (pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"])).and_(
                        pl.col("text").str.contains(r"(?i)no good|failed").fill_null(pl.col("scoringPlay") != True),  # noqa: E712
                    ),
                )
                .then(0)
                # Two Point Pass/Rush Good
                .when(pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"]))
                .then(2)
                # Blocked PAT
                .when(pl.col("type.text").is_in(["Blocked PAT"]))
                .then(0)
                # Flips for Turnovers that aren't kickoffs. In overtime the possession is over at 0: the other
                # team starts its own from the 25 (or the game is over), never from where this play ended.
                .when(
                    ((pl.col("type.text").is_in(end_change_vec)).or_(pl.col("downs_turnover") == True)).and_(
                        pl.col("type.text").is_in(kickoff_vec) == False,
                    ),
                )
                .then(pl.when(ot_rows).then(0.0).otherwise(pl.col("EP_end") * -1))
                # Flips for Turnovers that are kickoffs
                .when(pl.col("type.text").is_in(kickoff_turnovers))
                .then(pl.col("EP_end") * -1)
                # Onside kicks
                .when((pl.col("kickoff_onside") == True).and_(pl.col("change_of_pos_team") == True))
                .then(pl.col("EP_end") * -1)
                .otherwise(pl.col("EP_end")),
            )
            .with_columns(
                # Nothing follows a play that ends the half (or the game, or regulation before
                # overtime) without a score: the possession is worth 0, as EPA = -EP_start
                # below already books it and as cfbfastR / nflfastR do. EP_end was the model at
                # 0:00 on the 1 (about -0.4), which disagreed with the row's own EPA.
                EP_end=pl.when(
                    (pl.col("end_of_half") == True)
                    & (_SCORED_OR_TWO_POINT_RUSH.not_())
                    # scores_vec leaves out the kickoff return touchdowns, which score by type
                    & ~pl.col("type.text").is_in([*_TRY_TYPES, "Timeout", *offense_score_vec, *defense_score_vec])
                )
                .then(0.0)
                .otherwise(pl.col("EP_end")),
            )
            .with_columns(
                # A try row that repeats a try already realized realizes nothing (EPA 0):
                # the row right after a touchdown whose EP_end already carries its try
                # (2007-13: "... for a TOUCHDOWN. Two-point conversion attempt, Ben Olson
                # pass FAILED." then the same text again as its own row, 272720204; or a
                # two ruled good twice, 282432641), and a try row with no text at all (a
                # 2007-13 phantom: 293182305's second "2pt Conversion" after the real one,
                # ~200 "Extra Point Good/Missed" rows ESPN scored 0). Not a defensive two:
                # that is its own event after a folded "(X PAT BLOCKED)". Not an overtime
                # shootout attempt ("Two Point Pass|Rush", 2019-26) either: in play order
                # the first one follows the last overtime touchdown, but it is a new try.
                # A penalty walked off before a try is dead-ball: the try's 0.92 on both
                # sides (the model scored ESPN's placeholder start, EP ~5.4, EPA -0.7 on
                # average over 2004-13's ~850 such rows).
                # In overtime a try ESPN typed "Penalty" gets the same pin (_penalty_typed_try).
                EP_start=pl.when(_penalty_before_try() | _penalty_typed_try()).then(0.92).otherwise(pl.col("EP_start")),
                EP_end=pl.when(_penalty_before_try() | _penalty_typed_try())
                .then(0.92)
                .when(
                    pl.col("type.text").is_in(_TRY_TYPES)
                    & ~pl.col("type.text").is_in(["Defensive 2pt Conversion", "Two Point Pass", "Two Point Rush"])
                    & (
                        (
                            # a touchdown by its text, or by ESPN's type where the text
                            # never says so ("Dee Wiggins 7 Yd pass from Ryan Montgomery
                            # (Two-Point Run Conversion Failed)", 401525903)
                            ((_prev_play("td_play") == True) | _prev_play("type.text").str.contains("(?i)touchdown"))  # noqa: E712
                            & _prev_play("EP_end").abs().is_in([6.0, 7.0, 8.0])
                        )
                        | (pl.col("text").str.strip_chars().str.len_chars() == 0).fill_null(True)
                    ),
                )
                .then(pl.col("EP_start"))
                .otherwise(pl.col("EP_end")),
            )
            .with_columns(
                # B12: the lag must not read a Timeout row's EP_end. That value is the
                # model scored on whatever state ESPN left on the Timeout row, and the
                # 2025 vendor template leaves a STALE one -- "Timeout TCU" at 4th & 9
                # on the 31 carried 2nd & 5 on the 35 from two plays earlier. The
                # Timeout's own EP_end is overridden to its EP_start further down, but
                # this lag was taken first, so the play after the Timeout saw a phantom
                # +2.3 discontinuity and, being a penalty play, folded it into EPA:
                # 401856766 p76, a safety published at -3.09 against -0.78 real.
                #
                # Across published 2025, penalty plays following a Timeout carried
                # |EP_between| mean 1.88 and p90 4.66 against 0.18 / 0.24 elsewhere,
                # with 25 above |EPA| 3. 2022-24 show 0.16 / 0.24, which is why it went
                # unnoticed until the new template. Forward-filling the last real play's
                # EP_end across any run of Timeouts is the same correction the override
                # below applies to the Timeout row itself.
                lag_EP_end=pl.when(pl.col("type.text") == "Timeout")
                .then(None)
                .otherwise(pl.col("EP_end"))
                .forward_fill()
                .shift(1),
                # EX-3.4-b: like lag_EP_end, the possession change the next play reads is the
                # last real play's, never a Timeout row's (punt, receiver's timeout, receiver's
                # snap is still a change of possession).
                lag_change_of_pos_team=pl.when(pl.col("type.text") == "Timeout")
                .then(None)
                .otherwise(pl.col("change_of_pos_team"))
                .forward_fill()
                .shift(1),
            )
            .with_columns(
                lag_change_of_pos_team=pl.when(pl.col("lag_change_of_pos_team").is_null())
                .then(False)
                .otherwise(pl.col("lag_change_of_pos_team")),
            )
            .with_columns(
                # B8: EP_between measures the UNEXPLAINED discontinuity since the last
                # play ended, and penalty EPA folds it in on the assumption that a gap
                # means someone's end state was wrong. After a score there is no
                # unexplained gap -- the points explain it -- and lag_EP_end is a
                # realized 7.00 rather than a field-position expectation. Adding it (the
                # possession-change branch does add) hands the next play a fictitious
                # swing of about eight points.
                #
                # 23 scrimmage penalties across 2005-2025 fall immediately after a
                # score, and 13 of them (57%) published |EPA| above 4, against a base
                # rate near 5% for scrimmage penalties generally. Zeroing the term there
                # leaves EPA as EP_end - EP_start, which is what the play itself did.
                #
                # lag_scoringPlay, not lag_scoring_play: the derived flag is not built
                # until well after __process_epa, while ESPN's own is set at line 2387.
                # EX-3.4-b: read across a Timeout row, as lag_EP_end and the lagged possession
                # do (score, timeout, kickoff: the kickoff's EP_between is 0, not a turnover).
                EP_between=pl.when(
                    pl.when(pl.col("type.text") == "Timeout")
                    .then(None)
                    .otherwise(pl.col("scoringPlay"))
                    .forward_fill()
                    .shift(1)
                    == True
                )
                .then(0.0)
                # an overtime possession starts fresh from the 25: no gap to the last one's end
                .when(ot_rows & (pl.col("lag_change_of_pos_team") == True))
                .then(0.0)
                .when(pl.col("lag_change_of_pos_team") == True)
                .then(pl.col("EP_start") + pl.col("lag_EP_end"))
                .otherwise(pl.col("EP_start") - pl.col("lag_EP_end")),
                EP_start=pl.when(
                    (pl.col("type.text").is_in(["Timeout", "End Period"])).and_(
                        pl.col("lag_change_of_pos_team") == False,
                    ),
                )
                .then(pl.col("lag_EP_end"))
                .otherwise(pl.col("EP_start")),
            )
            .with_columns(
                EP_start=pl.when(pl.col("type.text").is_in(kickoff_vec))
                .then(pl.col("EP_start_touchback"))
                # N38: the Timeout / End Period inheritance above reads ``lag_EP_end``,
                # which after a scoring play is a REALIZED point value (8.0 for a TD
                # plus a successful two-point conversion, 7.00 for a TD plus a PAT),
                # not a field-position expectation.  The timeout row ESPN emits between
                # the score and the kickoff therefore published ``EP_start = EP_end =
                # 8.0``, outside the documented [-7, 7] band.  0.92 is the post-score
                # state this codebase already uses for exactly this row --
                # ``__process_wpa``'s ``start.ExpScoreDiff`` branch for a Timeout with
                # ``lag_scoringPlay``, and the ensuing kickoff's own
                # ``EP_start_touchback``.  Applied after ``EP_between`` is derived so
                # only the admin row's own EP moves; ``EPA`` stays 0 on it.
                .when((pl.col("type.text").is_in(["Timeout", "End Period"])).and_(lag_of_scoring_play))
                .then(0.92)
                .otherwise(pl.col("EP_start")),
            )
            .with_columns(
                EP_end=pl.when(pl.col("type.text").is_in(["Timeout"]))
                .then(pl.col("EP_start"))
                .otherwise(pl.col("EP_end")),
            )
            .with_columns(
                EPA=pl.when(pl.col("type.text").is_in(["Timeout"]))
                .then(0)
                # A try row realizes its own result, EP_end - EP_start, whatever the clock
                # or the penalty text on it: its start is pinned at 0.92 and its end is the
                # try's points, so neither the end-of-half loss of the possession nor the
                # EP_between of a penalty applies. 2004-13 made kicks at 0:00 booked -0.92
                # through the end-of-half branch, and "X extra point BLOCKED, Navy penalty
                # 35 yard face mask" folded a spot gap in (+0.92).
                .when(pl.col("type.text").is_in(_TRY_TYPES) | _penalty_typed_try())
                .then(pl.col("EP_end") - pl.col("EP_start"))
                .when(
                    (_SCORED_OR_TWO_POINT_RUSH.not_())
                    .and_(pl.col("end_of_half") == True)
                    .and_(~pl.col("type.text").is_in([*offense_score_vec, *defense_score_vec]))
                )
                .then(-1 * pl.col("EP_start"))
                .when((pl.col("type.text").is_in(kickoff_vec)).and_(pl.col("penalty_in_text") == True))
                .then(pl.col("EP_end") - pl.col("EP_start"))
                .when(
                    (pl.col("penalty_in_text") == True)
                    .and_(pl.col("type.text").is_in(["Penalty"]) == False)
                    .and_(pl.col("type.text").is_in(kickoff_vec) == False),
                )
                .then(pl.col("EP_end") - pl.col("EP_start") + pl.col("EP_between"))
                .otherwise(pl.col("EP_end") - pl.col("EP_start")),
            )
            .with_columns(
                def_EPA=pl.col("EPA") * -1,
                # --- EPA Summary flags ----
                EPA_scrimmage=pl.when(pl.col("scrimmage_play") == True).then(pl.col("EPA")).otherwise(None),
                EPA_rush=pl.when((pl.col("rush") == True).and_(pl.col("penalty_in_text") == True))
                .then(pl.col("EPA"))
                .when((pl.col("rush") == True).and_(pl.col("penalty_in_text") == False))
                .then(pl.col("EPA"))
                .otherwise(None),
                EPA_pass=pl.when(pl.col("pass") == True).then(pl.col("EPA")).otherwise(None),
                EPA_explosive=pl.when((pl.col("pass") == True).and_(pl.col("EPA") >= 2.4))
                .then(True)
                .when(((pl.col("rush") == True).and_(pl.col("EPA") >= 1.8)))
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                EPA_non_explosive=pl.when(pl.col("EPA_explosive") == False).then(pl.col("EPA")).otherwise(None),
                EPA_explosive_pass=pl.when((pl.col("pass") == True).and_(pl.col("EPA") >= 2.4))
                .then(True)
                .otherwise(False),
                EPA_explosive_rush=pl.when((pl.col("rush") == True).and_(pl.col("EPA") >= 1.8))
                .then(True)
                .otherwise(False),
                first_down_created=_first_down_created(),
                EPA_success=pl.when(pl.col("EPA") > 0).then(True).otherwise(False),
                EPA_success_early_down=pl.when((pl.col("EPA") > 0).and_(pl.col("early_down") == True))
                .then(True)
                .otherwise(False),
                EPA_success_early_down_pass=pl.when(
                    (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("early_down") == True),
                )
                .then(True)
                .otherwise(False),
                EPA_success_early_down_rush=pl.when(
                    (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("early_down") == True),
                )
                .then(True)
                .otherwise(False),
                EPA_success_late_down=pl.when((pl.col("EPA") > 0).and_(pl.col("late_down") == True))
                .then(True)
                .otherwise(False),
                EPA_success_late_down_pass=pl.when(
                    (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("late_down") == True),
                )
                .then(True)
                .otherwise(False),
                EPA_success_late_down_rush=pl.when(
                    (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("late_down") == True),
                )
                .then(True)
                .otherwise(False),
                EPA_success_standard_down=pl.when((pl.col("EPA") > 0).and_(pl.col("standard_down") == True))
                .then(True)
                .otherwise(False),
                EPA_success_passing_down=pl.when((pl.col("EPA") > 0).and_(pl.col("passing_down") == True))
                .then(True)
                .otherwise(False),
                EPA_success_pass=pl.when((pl.col("EPA") > 0).and_(pl.col("pass") == True)).then(True).otherwise(False),
                EPA_success_rush=pl.when((pl.col("EPA") > 0).and_(pl.col("rush") == True)).then(True).otherwise(False),
                EPA_success_EPA=pl.when(pl.col("EPA") > 0).then(pl.col("EPA")).otherwise(None),
                EPA_success_standard_down_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("standard_down") == True))
                .then(pl.col("EPA"))
                .otherwise(None),
                EPA_success_passing_down_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("passing_down") == True))
                .then(pl.col("EPA"))
                .otherwise(None),
                EPA_success_pass_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("pass") == True))
                .then(pl.col("EPA"))
                .otherwise(None),
                EPA_success_rush_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("rush") == True))
                .then(pl.col("EPA"))
                .otherwise(None),
                EPA_middle_8_success=pl.when((pl.col("EPA") > 0).and_(pl.col("middle_8") == True))
                .then(True)
                .otherwise(False),
                EPA_middle_8_success_pass=pl.when(
                    (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("middle_8") == True),
                )
                .then(True)
                .otherwise(False),
                EPA_middle_8_success_rush=pl.when(
                    (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("middle_8") == True),
                )
                .then(True)
                .otherwise(False),
                # B9: EPA_penalty is meant to isolate the PENALTY's effect, so a flag
                # that had no effect must read zero. A declined penalty leaves the play
                # exactly as it was and an offsetting pair replays the down, yet both
                # were taking the branches below and inheriting the PLAY's EP swing:
                # "Old Dominion Penalty, Defensive Holding (Bryce Duke) declined"
                # published +3.50. Roughly 97% of declined and offsetting rows carried a
                # nonzero value -- 286 of 296 in 2022, 158 of 161 in 2024, 314 of 319 in
                # 2025 -- with a dozen per season above |2|.
                #
                # This is as far as the direct calculation goes for now. The remaining
                # case, an ACCEPTED penalty on a play that stands, needs the counter-
                # factual end spot, which is the actual end spot less the penalty's
                # SIGNED yardage -- and that sign is not available. penalty_yards_signed
                # carries a reliable magnitude (|start - end| matches it on 96.8-97.2% of
                # no-play rows) but not a reliable sign: the text's own sign agreed with
                # the observed direction on only 45% of them, and the sign it now takes
                # from penalized_team gets to 88.8-90.4%. An 11% sign error mirrors the
                # yardage, which is the defect class parts (c) through (e) exist to
                # repair, so it is not built on that.
                #
                # No-play penalties need no counterfactual: the play never happened, so
                # the state that would have stood IS the start state, and EP_end -
                # EP_start already measures exactly the flag.
                EPA_penalty=pl.when(
                    (pl.col("penalty_declined") == True).or_(pl.col("penalty_offset") == True),
                )
                .then(0.0)
                .when(pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]))
                .then(pl.col("EPA"))
                .when(pl.col("penalty_in_text") == True)
                .then(pl.col("EP_end") - pl.col("EP_start"))
                .otherwise(None),
                # B11: the penalty's OWN effect, isolated from the play it rode on.
                # Declined / offsetting: zero. No-play and standalone rows: the flag
                # is the whole change, so EP_end - EP_start already is it. Scrimmage
                # plays that stand: actual end against the counterfactual end. Kicks,
                # returns, turnovers, scoring plays: null -- not yet safe to state.
                EPA_penalty_direct=pl.when(
                    (pl.col("penalty_declined") == True).or_(pl.col("penalty_offset") == True),
                )
                .then(0.0)
                .when(pl.col("EP_penalty_cf").is_not_null())
                .then(pl.col("EP_end") - pl.col("EP_penalty_cf"))
                .when(
                    (pl.col("penalty_flag") == True).and_(
                        (pl.col("penalty_no_play") == True).or_(
                            pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]),
                        ),
                    ),
                )
                .then(pl.col("EP_end") - pl.col("EP_start"))
                .otherwise(None),
                EPA_sp=pl.when(
                    (pl.col("fg_attempt") == True).or_(pl.col("punt") == True).or_(pl.col("kickoff_play") == True),
                )
                .then(pl.col("EPA"))
                .otherwise(False),
                EPA_fg=pl.when(pl.col("fg_attempt") == True).then(pl.col("EPA")).otherwise(None),
                EPA_punt=pl.when(pl.col("punt") == True).then(pl.col("EPA")).otherwise(None),
                EPA_kickoff=pl.when(pl.col("kickoff_play") == True).then(pl.col("EPA")).otherwise(None),
            )
        )
        return play_df

    def __process_cpoe(self, play_df):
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
            return play_df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("cp"),
                pl.lit(None, dtype=pl.Float64).alias("cpoe"),
                pl.lit(None, dtype=pl.Float64).alias("cp_game_state"),
                pl.lit(None, dtype=pl.Utf8).alias("cp_model"),
            )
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
                air_feat = feat.copy()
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
                air_raw = cp_air_yards_model.predict(
                    DMatrix(air_feat[CP_AIR_YARDS_FEATURES], feature_names=CP_AIR_YARDS_FEATURES),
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
            play_df = play_df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("cp"),
                pl.lit(None, dtype=pl.Float64).alias("cpoe"),
                pl.lit(None, dtype=pl.Float64).alias("cp_game_state"),
                pl.lit(None, dtype=pl.Utf8).alias("cp_model"),
            )
        return play_df

    def __process_xpass(self, play_df):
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

    def __process_qb_epa(self, play_df):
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
        features.columns = ep_final_names
        ep = pl.Series("_ep", self.__calculate_ep_exp_val(ep_model.predict(DMatrix(features))), dtype=pl.Float64)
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

    def __process_wpa(self, play_df):
        # ---- prepare variables for wp_before calculations ----
        play_df = (
            play_df.with_columns(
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
            .with_columns(
                (pl.col("start.ExpScoreDiff_touchback") / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                    "start.ExpScoreDiff_Time_Ratio_touchback",
                ),
                (pl.col("start.ExpScoreDiff") / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                    "start.ExpScoreDiff_Time_Ratio",
                ),
                # ---- prepare variables for wp_after calculations ----
                pl.when(
                    ((pl.col("type.text").is_in(end_change_vec)).or_(pl.col("downs_turnover") == True))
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
            )
            .with_columns(
                (pl.col("end.ExpScoreDiff") / (pl.col("end.adj_TimeSecsRem") + 1)).alias("end.ExpScoreDiff_Time_Ratio"),
            )
        )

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

        # ---- derive wp_before / wp_after / wpa (+ home/away/def) for each model ----
        # The spread surface keeps the canonical un-suffixed column names; the
        # spread-free surface mirrors it under the ``_naive`` suffix.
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
        # receiver's margin there is -(lead + the try's points). Where ESPN counts the kick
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
            .then(-_kick_psd.cast(pl.Float64) - _realised)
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
        _ko_df = play_df.with_columns(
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

        def _view(pos_pts, exp_pts):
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

            def _board_at(pos_pts: float, exp_pts: float, model=model, names=names, cols=cols):
                ko = _view(pos_pts, exp_pts).select(cols)
                ko.columns = names
                return _adjust_wp(model.predict(DMatrix(ko)), ko).astype(np.float32)

            w0, w1, w2 = _board_at(0.0, 0.0), _board_at(1.0, 1.0), _board_at(2.0, 2.0)
            board = np.where(two, 0.46 * w2 + 0.54 * w0, 0.92 * w1 + 0.08 * w0).astype(np.float32)
            board = np.where(is_end, board, 1 - board)
            arrays[0][kept_before_try] = board[kept_before_try]
            arrays[1][flipped_before_try] = board[flipped_before_try]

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

    def __add_drive_data(self, play_df):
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

    def __documented_dtypes(self, play_df):
        """Widen the Float32 columns the XGBoost scorers leave (the WP family, ``first_down_prob``,
        ``prob_2pt``, ``drive_start``) to their documented Float64, after every consumer has run.

        Twin of ``NFLPlayProcess.__documented_dtypes`` (the CFB-vs-NFL shared-column dtype test binds
        the two processors). float32 -> float64 is exact, so no value changes. The widened names are
        kept so :meth:`create_box_score` narrows them back when re-run on ``plays_frame``.
        """
        widened = [c for c, dtype in play_df.schema.items() if dtype == pl.Float32]
        self._widened_float32 = tuple(dict.fromkeys((*getattr(self, "_widened_float32", ()), *widened)))
        return play_df.with_columns(pl.col(pl.Float32).cast(pl.Float64))

    def create_box_score(self, play_df):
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

        pass_box = play_df.filter((pl.col("pass") == True) & (pl.col("scrimmage_play") == True))
        # a rush on a scrimmage play, or a run ESPN typed "Penalty" (its carry stands, its yardage is the
        # credited yds_rushed): the rusher box only, never the team's plays / yards / first downs
        _ran = (pl.col("rush") == True) & ((pl.col("scrimmage_play") == True) | (pl.col("type.text") == "Penalty"))
        rush_box = play_df.filter(_ran)
        passer_box = (
            _fill_missing(pass_box)
            .group_by(["pos_team", "passer_player_name"])
            .agg(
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

        # Recompute athlete_name here rather than trusting the copy made during
        # QBR feature setup. That earlier copy is taken before the participants
        # join rewrites passer_player_name / rusher_player_name with cleaned
        # names, so it keeps the raw participant text ("No Huddle-Shotgun #2
        # E.Buehler") while qbs_list holds the cleaned name ("Eddie Buehler").
        # The is_in below then matched nothing and every passer vanished from
        # the box score -- see tests/cfb/test_cfb_box_score.py.
        play_df = play_df.with_columns(
            athlete_name=pl.coalesce([pl.col("passer_player_name"), pl.col("rusher_player_name")])
        )

        pass_qbr_box = play_df.filter(
            (pl.col("athlete_name").is_not_null() == True)
            & (pl.col("scrimmage_play") == True)
            & (pl.col("athlete_name").is_in(qbs_list)),
        )
        pass_qbr = (
            pass_qbr_box.group_by(["pos_team", "athlete_name"])
            .agg(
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
        passer_box = passer_box.join(
            pass_qbr,
            left_on=["passer_player_name", "pos_team"],
            right_on=["athlete_name", "pos_team"],
            how="left",
        ).sort("Att", descending=True)  # 0.36-live: box tables sorted by volume

        # The counting columns (Car / Yds / YPC / Rush_TD here, rushing_attempts / rushing_yards
        # on the team row) follow the NCAA box convention ESPN's CFB box uses: a sack is a rush
        # by the passer for the yards lost, and a kneel-down is a TEAM rush. The EPA / WPA / SR /
        # Fum columns, and the team `rushes` / `rush_yards` the rush rates divide by, stay on
        # designed rushes (`rush_box`).
        # a sack for a safety is `sack` but not `sack_vec`
        box_sack = (pl.col("sack_vec") == True) | ((pl.col("sack") == True) & (pl.col("type.text") == "Safety"))
        rush_count_box = (
            play_df.filter(_ran | (box_sack & (pl.col("scrimmage_play") == True)) | (pl.col("kneel_down") == True))
            .with_columns(
                rusher_player_name=pl.when(pl.col("kneel_down") == True)
                .then(pl.lit("TEAM"))
                .when(box_sack)
                .then(pl.col("passer_player_name"))
                .otherwise(pl.col("rusher_player_name")),
                box_rush_yds=pl.when(box_sack)
                # yds_sacked is null where the text states no loss ("intentional grounding"
                # filed as a Sack); the play's statYardage is then the yards it cost. Not on a
                # fumbled sack: its statYardage can be the return.
                .then(
                    pl.coalesce(
                        pl.col("yds_sacked"),
                        pl.when(pl.col("fumble_vec") == False).then(pl.col("statYardage")),
                    )
                )
                # a kneel whose text states no yardage ("takes a knee") costs its statYardage
                .otherwise(
                    pl.coalesce(pl.col("yds_rushed"), pl.when(pl.col("kneel_down") == True).then(pl.col("statYardage")))
                ),
            )
            .pipe(_fill_missing)
        )
        rusher_count_box = (
            rush_count_box.group_by(["pos_team", "rusher_player_name"])
            .agg(
                Car=pl.len(),
                Yds=pl.col("box_rush_yds").sum(),
                Rush_TD=pl.col("rush_td").sum(),
                YPC=pl.col("box_rush_yds").mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )
        rusher_box = (
            _fill_missing(rush_box)
            .group_by(["pos_team", "rusher_player_name"])
            .agg(
                EPA=pl.col("EPA").sum(),
                EPA_per_Play=pl.col("EPA").mean(),
                WPA=pl.col("wpa").sum(),
                SR=pl.col("EPA_success").mean(),
                Fum=pl.col("fumble_vec").sum(),
                Fum_Lost=pl.col("fumble_lost").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )
        rusher_box = (
            rusher_count_box.join(
                rusher_box, on=["pos_team", "rusher_player_name"], how="full", coalesce=True, nulls_equal=True
            )
            # a sack- or kneel-only line has no designed rush: its sums are 0, its rates null
            .with_columns(pl.col("Car", "Yds", "Rush_TD", "EPA", "WPA", "Fum", "Fum_Lost").fill_null(0))
            .sort("Car", descending=True)  # 0.36-live: box tables sorted by volume
        )

        receiver_box = (
            _fill_missing(pass_box)
            .group_by(["pos_team", "receiver_player_name"])
            .agg(
                Rec=pl.col("completion").sum(),
                Tar=pl.col("target").sum(),
                Yds=pl.col("yds_receiving").sum(),
                Rec_TD=pl.col("pass_td").sum(),
                YPT=pl.col("yds_receiving").mean(),
                EPA=pl.col("EPA").sum(),
                EPA_per_Play=pl.col("EPA").mean(),
                WPA=pl.col("wpa").sum(),
                SR=pl.col("EPA_success").mean(),
                Fum=pl.col("fumble_vec").sum(),
                Fum_Lost=pl.col("fumble_lost").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
            .join(_air_yards_box(pass_box, "receiver_player_name"), on=["pos_team", "receiver_player_name"], how="left")
            .sort("Tar", descending=True)  # 0.36-live: box tables sorted by volume
        )

        team_base_box = (
            play_df.group_by(["pos_team"])
            .agg(
                EPA_plays=pl.col("play").sum(),
                # A3 (0.36-live): exclude interception plays so a pick-six's RETURN
                # yardage isn't attributed to the offense that threw it -- consistent
                # with the off_yards/drive exclusions above.
                total_yards=pl.when(pl.col("int") == False).then(pl.col("statYardage")).otherwise(0).sum(),
                EPA_overall_total=pl.col("EPA").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_pen_box = (
            play_df.filter(pl.col("penalty_flag") == True)
            .group_by(["pos_team"])
            .agg(
                total_pen_yards=pl.col("statYardage").sum(),
                EPA_penalty=pl.col("EPA_penalty").sum(),
                # Only ACCEPTED penalties award a first down; a declined/offsetting penalty
                # whose text mentions "1st down" earned it from the play (counted as a
                # passing/rushing first down), so excluding them avoids double-counting.
                penalty_first_downs_created=(
                    (pl.col("penalty_1st_conv") == True)
                    & (pl.col("penalty_declined") == False)
                    & (pl.col("penalty_offset") == False)
                ).sum(),
                penalty_first_downs_created_rate=(
                    (pl.col("penalty_1st_conv") == True)
                    & (pl.col("penalty_declined") == False)
                    & (pl.col("penalty_offset") == False)
                ).mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_penalized_box = (
            play_df.filter(_penalty_accepted() & pl.col("penalized_team").is_not_null())
            .group_by(["penalized_team"])
            .agg(
                penalties=pl.len(),
                # signed in the offense's frame by the fouling side: the charged team's yards are the magnitude
                penalty_yards=pl.col("penalty_yards_signed").abs().sum(),
            )
            .rename({"penalized_team": "pos_team"})
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_scrimmage_box = (
            play_df.filter(pl.col("scrimmage_play") == True)
            .group_by(["pos_team"])
            .agg(
                scrimmage_plays=pl.col("scrimmage_play").sum(),
                EPA_overall_off=pl.col("EPA").sum(),
                EPA_overall_offense=pl.col("EPA").sum(),
                EPA_per_play=pl.col("EPA").mean(),
                EPA_non_explosive=pl.col("EPA_non_explosive").sum(),
                EPA_non_explosive_per_play=pl.col("EPA_non_explosive").mean(),
                EPA_explosive=pl.col("EPA_explosive").sum(),
                EPA_explosive_rate=pl.col("EPA_explosive").mean(),
                passes_rate=pl.col("pass").mean(),
                # A3 (0.36-live): exclude interception plays so a pick-six's RETURN
                # yardage (carried in statYardage on the offensive INT play) isn't
                # counted as offense. Zeroing keeps the INT as a 0-yard play, so the
                # yards_per_play denominator is unchanged (matches 0.36-live's
                # statYardage zeroing) without mutating the shared statYardage column.
                off_yards=pl.when(pl.col("int") == False).then(pl.col("statYardage")).otherwise(0).sum(),
                total_off_yards=pl.when(pl.col("int") == False).then(pl.col("statYardage")).otherwise(0).sum(),
                yards_per_play=pl.when(pl.col("int") == False).then(pl.col("statYardage")).otherwise(0).mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_sp_box = (
            play_df.filter(pl.col("sp") == True)
            .group_by(["pos_team"])
            .agg(
                special_teams_plays=pl.col("sp").sum(),
                EPA_sp=pl.col("EPA_sp").sum(),
                EPA_special_teams=pl.col("EPA_sp").sum(),
                field_goals=pl.col("fg_attempt").sum(),
                EPA_fg=pl.col("EPA_fg").sum(),
                punt_plays=pl.col("punt_play").sum(),
                EPA_punt=pl.col("EPA_punt").sum(),
                kickoff_plays=pl.col("kickoff_play").sum(),
                EPA_kickoff=pl.col("EPA_kickoff").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_scrimmage_box_pass = (
            play_df.filter((pl.col("pass") == True) & (pl.col("scrimmage_play") == True))
            .pipe(_fill_missing)
            .group_by(["pos_team"])
            .agg(
                passes=pl.col("pass").sum(),
                pass_yards=pl.col("yds_receiving").sum(),
                yards_per_pass=pl.col("yds_receiving").mean(),
                sack_yards=pl.col("yds_sacked").sum(),
                # sack-inclusive, the basis of SDV's `yardsdropback`: (pass_yards + sack_yards)
                # over the same dropbacks. yards_per_pass counts a sack as a 0-yard dropback.
                yards_per_dropback=(pl.col("yds_receiving") + pl.col("yds_sacked")).mean(),
                passing_first_downs_created=pl.col("first_down_created").sum(),
                passing_first_downs_created_rate=pl.col("first_down_created").mean(),
                EPA_passing_overall=pl.col("EPA").sum(),
                EPA_passing_per_play=pl.col("EPA").mean(),
                EPA_explosive_passing=pl.col("EPA_explosive").sum(),
                EPA_explosive_passing_rate=pl.col("EPA_explosive").mean(),
                EPA_non_explosive_passing=pl.col("EPA_non_explosive").sum(),
                EPA_non_explosive_passing_per_play=pl.col("EPA_non_explosive").mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_scrimmage_box_rush = (
            play_df.filter(_ran)
            .pipe(_fill_missing)
            .group_by(["pos_team"])
            .agg(
                rushes=pl.col("rush").sum(),
                rush_yards=pl.col("yds_rushed").sum(),
                yards_per_rush=pl.col("yds_rushed").mean(),
                rushing_power_rate=pl.col("power_rush_attempt").mean(),
                rushing_first_downs_created=pl.col("first_down_created").sum(),
                rushing_first_downs_created_rate=pl.col("first_down_created").mean(),
                EPA_rushing_overall=pl.col("EPA").sum(),
                EPA_rushing_per_play=pl.col("EPA").mean(),
                EPA_explosive_rushing=pl.col("EPA_explosive").sum(),
                EPA_explosive_rushing_rate=pl.col("EPA_explosive").mean(),
                EPA_non_explosive_rushing=pl.col("EPA_non_explosive").sum(),
                EPA_non_explosive_rushing_per_play=pl.col("EPA_non_explosive").mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        # NCAA box totals (sacks and kneels included; see rush_count_box). `rushes` / `rush_yards`
        # above stay designed rushes: the rush rates and EPA divide by them.
        team_rush_count_box = (
            rush_count_box.group_by(["pos_team"])
            .agg(
                rushing_attempts=pl.len(),
                rushing_yards=pl.col("box_rush_yds").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_rush_base_box = (
            play_df.filter((pl.col("scrimmage_play") == True))
            .pipe(_fill_missing)
            .group_by(["pos_team"])
            .agg(
                rushes_rate=pl.col("rush").mean(),
                first_downs_created=pl.col("first_down_created").sum(),
                first_downs_created_rate=pl.col("first_down_created").mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_rush_power_box = (
            play_df.filter((pl.col("power_rush_attempt") == True) & (pl.col("scrimmage_play") == True))
            .pipe(_fill_missing)
            .group_by(["pos_team"])
            .agg(
                EPA_rushing_power=pl.col("EPA").sum(),
                EPA_rushing_power_per_play=pl.col("EPA").mean(),
                rushing_power_success=pl.col("power_rush_success").sum(),
                rushing_power_success_rate=pl.col("power_rush_success").mean(),
                rushing_power=pl.col("power_rush_attempt").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        play_df = play_df.with_columns(
            opp_highlight_yards=pl.col("opp_highlight_yards").cast(pl.Float32),
            highlight_yards=pl.col("highlight_yards").cast(pl.Float32),
            line_yards=pl.col("line_yards").cast(pl.Float32),
            second_level_yards=pl.col("second_level_yards").cast(pl.Float32),
            open_field_yards=pl.col("open_field_yards").cast(pl.Float32),
        )

        team_rush_box = (
            play_df.filter((pl.col("rush") == True) & (pl.col("scrimmage_play") == True))
            .pipe(_fill_missing)
            .group_by(["pos_team"])
            .agg(
                rushing_stuff=pl.col("stuffed_run").sum(),
                rushing_stuff_rate=pl.col("stuffed_run").mean(),
                rushing_stopped=pl.col("stopped_run").sum(),
                rushing_stopped_rate=pl.col("stopped_run").mean(),
                rushing_opportunity=pl.col("opportunity_run").sum(),
                rushing_opportunity_rate=pl.col("opportunity_run").mean(),
                rushing_highlight=pl.col("highlight_run").sum(),
                rushing_highlight_rate=pl.col("highlight_run").mean(),
                rushing_highlight_yards=pl.col("highlight_yards").sum(),
                line_yards=pl.col("line_yards").sum(),
                line_yards_per_carry=pl.col("line_yards").mean(),
                second_level_yards=pl.col("second_level_yards").sum(),
                open_field_yards=pl.col("open_field_yards").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_rush_opp_box = (
            play_df.filter(
                (pl.col("rush") == True) & (pl.col("scrimmage_play") == True) & (pl.col("opportunity_run") == True),
            )
            .pipe(_fill_missing)
            .group_by(["pos_team"])
            .agg(
                rushing_highlight_yards_per_opp=pl.col("opp_highlight_yards").mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )

        team_data_frames = [
            team_rush_opp_box,
            team_pen_box,
            team_penalized_box,
            team_sp_box,
            team_scrimmage_box_rush,
            team_rush_count_box,
            team_scrimmage_box_pass,
            team_scrimmage_box,
            team_base_box,
            team_rush_base_box,
            team_rush_power_box,
            team_rush_box,
            _first_down_box(play_df),
        ]
        team_box = reduce(
            lambda left, right: left.join(right, on=["pos_team"], how="full", coalesce=True),
            team_data_frames,
        )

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

        # One row per drive for the drive-level columns, which repeat on every play of
        # the drive (averaging them over plays weights a drive by its length). ESPN files
        # the snap after a turnover under the drive that just ended, so a drive id can
        # hold the other offense's snaps: keep the drive owner's rows, unless none of the
        # drive's snaps are the owner's (a mislabeled drive team, e.g. game 401634210).
        drive_abbr = pl.col("drive.team.abbreviation") if "drive.team.abbreviation" in play_df.columns else pl.lit(None)
        owned = (
            pl.when(drive_abbr == pl.col("homeTeamAbbrev"))
            .then(pl.col("homeTeamId"))
            .when(drive_abbr == pl.col("awayTeamAbbrev"))
            .then(pl.col("awayTeamId"))
            == pl.col("pos_team")
        ).fill_null(False)
        per_drive = (
            play_df.filter(pl.col("scrimmage_play") == True)
            .filter(owned | ~owned.any().over("drive.id"))
            .group_by(["pos_team", "def_pos_team", "drive.id"])
            .agg(pl.col("drive_start", "drive.yards", "drive.offensivePlays", "drive_stopped").first())
            # ESPN ships start yardLine 0 on ~0.7% of drives: no drive starts in the end zone, so
            # that is a missing start, not 0 available yards. A drive gains at most what it had
            # available (the excess is penalty yardage or a misfiled start spot).
            .with_columns(drive_start=pl.when(pl.col("drive_start") > 0).then(pl.col("drive_start")))
            .with_columns(
                _gained=pl.when(pl.col("drive_start").is_not_null()).then(
                    pl.col("drive.yards").cast(pl.Float32).clip(0, pl.col("drive_start"))
                ),
            )
        )
        def_drive_box = (
            per_drive.group_by(["def_pos_team"])
            .agg(drive_stopped_rate=100 * pl.col("drive_stopped").mean())
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(def_pos_team=pl.col("def_pos_team").cast(pl.Int32))
        )

        def_base_box = (
            play_df.filter(pl.col("scrimmage_play") == True)
            .group_by(["def_pos_team"])
            .agg(
                scrimmage_plays=pl.col("scrimmage_play").sum(),
                TFL=pl.col("TFL").sum(),
                TFL_pass=pl.col("TFL_pass").sum(),
                TFL_rush=pl.col("TFL_rush").sum(),
                havoc_total=pl.col("havoc").sum(),
                havoc_total_rate=pl.col("havoc").mean(),
                fumbles=pl.col("forced_fumble").sum(),
                def_int=pl.col("int").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(
                def_pos_team=pl.col("def_pos_team").cast(pl.Int32),
            )
        )

        def_box_havoc_pass = (
            play_df.filter((pl.col("pass") == True) & (pl.col("scrimmage_play") == True))
            .group_by(["def_pos_team"])
            .agg(
                num_pass_plays=pl.col("pass").sum(),
                havoc_total_pass=pl.col("havoc").sum(),
                havoc_total_pass_rate=pl.col("havoc").mean(),
                sacks=pl.col("sack_vec").sum(),
                sacks_rate=pl.col("sack_vec").mean(),
                pass_breakups=pl.col("pass_breakup").sum(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(
                def_pos_team=pl.col("def_pos_team").cast(pl.Int32),
            )
        )

        def_box_havoc_rush = (
            play_df.filter((pl.col("rush") == True) & (pl.col("scrimmage_play") == True))
            .group_by(["def_pos_team"])
            .agg(
                havoc_total_rush=pl.col("havoc").sum(),
                havoc_total_rush_rate=pl.col("havoc").mean(),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(
                def_pos_team=pl.col("def_pos_team").cast(pl.Int32),
            )
        )

        def_data_frames = [def_base_box, def_drive_box, def_box_havoc_pass, def_box_havoc_rush]
        def_box = reduce(
            lambda left, right: left.join(right, on=["def_pos_team"], how="full", coalesce=True),
            def_data_frames,
        )
        def_box_json = json.loads(_home_first(def_box, "def_pos_team", int(self.homeTeamId)).write_json())

        # Per-side turnover events. `is_pos_team_turnover` / `is_def_pos_team_turnover` are
        # set PER PLAY and a single play can set BOTH -- e.g. an interception returned and
        # fumbled back, or offense fumbles then the recovering defense fumbles it back. Emit
        # one event row per side that fired, keyed by the LOSING team, so team turnovers
        # match the official box's per-event accounting (a play can be a turnover for both).
        pos_ev = play_df.filter(pl.col("is_pos_team_turnover") == True).select(
            team=pl.col("pos_team").cast(pl.Int32),
            is_int=pl.col("int_turnover"),
            is_st=(pl.col("pos_fumble_lost") & pl.col("is_st_turnover")),
        )
        def_ev = play_df.filter(pl.col("is_def_pos_team_turnover") == True).select(
            team=pl.col("def_pos_team").cast(pl.Int32),
            is_int=pl.lit(False),
            is_st=(pl.col("def_fumble_lost") & pl.col("is_st_turnover")),
        )
        to_events = pl.concat([pos_ev, def_ev], how="vertical")

        to_lost = (
            to_events.group_by(["team"])
            .agg(
                turnovers=pl.len(),
                st_turnovers_lost=pl.col("is_st").sum(),
                Int=pl.col("is_int").sum(),
                fumbles_lost=(pl.col("is_int") == False).sum(),
            )
            .rename({"team": "pos_team"})
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )
        to_aux = (
            play_df.filter(pl.col("scrimmage_play") == True)
            .group_by(["pos_team"])
            .agg(
                pass_breakups=pl.col("pass_breakup").sum(),
            )
            .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        )
        # Fumbles on the play set fumbles_lost uses (every play, special teams too),
        # charged to the team that fumbled: on a punt pos_team is the kicking team,
        # so a returner's muff would otherwise land on the wrong side.
        lost_by_fumbler = (
            pl.when(pl.col("fumbling_team") == pl.col("pos_team"))
            .then(pl.col("pos_fumble_lost"))
            .otherwise(pl.col("def_fumble_lost"))
        )
        to_fum = (
            play_df.filter((pl.col("fumble_or_muff") == True) & pl.col("fumbling_team").is_not_null())
            .group_by(["fumbling_team"])
            .agg(
                total_fumbles=pl.len(),
                fumbles_recovered=(lost_by_fumbler == False).sum(),
            )
            .select(pl.col("fumbling_team").cast(pl.Int32).alias("pos_team"), "total_fumbles", "fumbles_recovered")
        )

        team_ids = [int(self.homeTeamId), int(self.awayTeamId)]
        turnover_box = (
            pl.DataFrame({"pos_team": team_ids}, schema={"pos_team": pl.Int32})
            .join(to_lost, on="pos_team", how="left")
            .join(to_aux, on="pos_team", how="left")
            .join(to_fum, on="pos_team", how="left")
            .fill_null(0)
            .with_columns(team_id=pl.col("pos_team"))
        )
        turnover_box_json = json.loads(turnover_box.write_json())

        # identity-keyed margins / luck (never list index).
        # Int and total_fumbles are all-play (to_lost / to_fum); pass_breakups are scrimmage-only (to_aux).
        # Gained-side fields are the opponent's lost-side fields (a 2-team game: every
        # turnover one team loses, the other gains).
        by_id = {int(r["pos_team"]): r for r in turnover_box_json}

        # Source the countable turnover totals DIRECTLY from ESPN's official box where it
        # is available (authoritative). The play-by-play derivation -- which we still
        # compute and validate against ESPN -- is retained under ``*_pbp`` keys and is the
        # fallback for games ESPN does not cover.
        espn_box = self.json.get("boxscore", {}) if isinstance(self.json, dict) else {}
        espn_team_box = _parse_espn_team_box(espn_box)
        for tid, r in by_id.items():
            r["turnovers_pbp"] = r.get("turnovers", 0)
            r["Int_pbp"] = int(r.get("Int", 0))
            r["fumbles_lost_pbp"] = r.get("fumbles_lost", 0)
            e = espn_team_box.get(tid)
            r["espn_sourced"] = bool(e)
            if not e:
                continue
            if isinstance(e.get("turnovers"), int):
                r["turnovers"] = e["turnovers"]
            if isinstance(e.get("interceptions"), int):
                r["Int"] = e["interceptions"]
            if isinstance(e.get("fumblesLost"), int):
                r["fumbles_lost"] = e["fumblesLost"]

        # Passes defended against each team's throws come from the opponent's ESPN box PD.
        # The text pass_breakups follow ESPN's "broken up by" wording, whose coverage swings
        # by season and mid-season (2.2% of 2024 incompletions, 27% from 2025 week 9), and
        # expected_turnovers swung with it. ESPN's college PD excludes interceptions (it equals
        # pass_breakups once the wording is complete; ~70% of 2023-26 interceptors carry PD 0),
        # so add Int. None where the box has no PD (pre-2019, most of 2019-22): text formula.
        box_pd = _espn_passes_defended(espn_box)
        for tid, r in by_id.items():
            r["Int"] = int(r.get("Int", 0))
            pd = box_pd.get(next((x for x in team_ids if x != tid), tid))
            r["passes_defended"] = None if pd is None else pd + r["Int"]
            defended = r["passes_defended"] if pd is not None else r.get("pass_breakups", 0) + r["Int"]
            r["expected_turnovers"] = (0.5 * r.get("total_fumbles", 0)) + 0.22 * defended
        for tid, r in by_id.items():
            others = [x for x in team_ids if x != tid]
            opp = by_id[others[0]] if others else r  # degenerate (home==away id): self as opponent
            r["expected_turnover_margin"] = opp["expected_turnovers"] - r["expected_turnovers"]
            r["turnover_margin"] = opp["turnovers"] - r["turnovers"]
            r["turnover_luck"] = 5.0 * (r["turnover_margin"] - r["expected_turnover_margin"])
            # takeaways gained = turnovers the opponent lost
            r["takeaways"] = opp["turnovers"]
            r["st_turnovers_gained"] = opp["st_turnovers_lost"]
            r["fumble_recoveries_gained"] = opp["fumbles_lost"]
        turnover_box_json = [by_id[t] for t in team_ids]

        drives_data = (
            per_drive.group_by(["pos_team"])
            .agg(
                drive_total_available_yards=pl.col("drive_start").sum(),
                drive_total_gained_yards=pl.col("drive.yards").sum(),
                avg_field_position=pl.col("drive_start").mean(),
                plays_per_drive=pl.col("drive.offensivePlays").mean(),
                yards_per_drive=pl.col("drive.yards").mean(),
                drives=pl.col("drive.id").n_unique(),
                drive_total_gained_yards_rate=pl.when(pl.col("drive_start").sum() > 0).then(
                    100 * pl.col("_gained").sum() / pl.col("drive_start").sum()
                ),
            )
            .with_columns(pl.col(pl.Float32).round(2))
            .with_columns(
                pos_team=pl.col("pos_team").cast(pl.Int32),
            )
        )
        # Drive starts in EP units on the league's field-position curve. On a window of the
        # game (Game on Paper's quarter / half boxes re-run this on a slice of plays_frame),
        # each drive is valued at its first snap of the whole game, not of the window.
        from sportsdataverse.cfb.cfb_field_position import load_fp_curve as _load_curve

        start_ep = _avg_start_ep(play_df, _load_curve(), getattr(self, "plays_frame", None))
        assert drives_data.schema["pos_team"] == start_ep.schema["pos_team"]
        drives_data = drives_data.join(start_ep, on="pos_team", how="left")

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
        # usage / situational splits (player, position group, tackles, team,
        # drive scripting) -- shared across the football processors; the box
        # must never cost the game, so a failure leaves the six sections empty
        try:
            box.update(
                _create_usage_box(
                    play_df,
                    getattr(self, "participants", None),
                    league="cfb",
                    rosters=getattr(self, "game_roster", None),
                )
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"{self.gameId}: usage box failed, its sections are empty -- {exc}")
            box.update({k: [] for k in _USAGE_SECTIONS})
        return box

    def create_drive_summary(self, play_df, drives, periods=None) -> dict | None:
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
        return create_drive_summary(
            drives, play_df, play_df["homeTeamId"][0], play_df["awayTeamId"][0], periods=periods
        )

    def create_situational_stats(self, play_df, window_expr=None) -> dict | None:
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
        return create_situational_stats(
            play_df, play_df["homeTeamId"][0], play_df["awayTeamId"][0], window_expr=window_expr
        )

    def __join_participants(self, play_df):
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

    def __add_player_slots(self, play_df):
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
    def __roster_rows(roster):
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
    def __roster_records(cls, roster):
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

    def __jersey_ids(self, roster):
        """``(jersey + surname key, team_id) -> athlete_id`` from the roster and the box score.

        The key is ``_jersey_key(..., initial=False)``. The roster's surname is ``last_name`` when it has one,
        else its name less the first word ("B. Glenn"); the box score gives ``jersey`` and ``lastName``. A key
        two athletes share on one team is left out.
        """
        from collections import defaultdict

        keys = defaultdict(set)

        def add(jersey, last, team_id, athlete_id):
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

    def __boxscore_records(self):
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

    def __box_sides(self, play_df):
        """Box-score player -> ``"home"`` / ``"away"``, for players on exactly one side.

        Keyed by the normalized full name and by the jersey key (``_jersey_key``), the two ways
        play text names a recoverer. Feeds the recovering-team resolution in
        ``__add_attribution_cols``. A key the box score lists on both teams is left out, so its
        clause keeps the text token.
        """
        if play_df.height == 0 or not {"homeTeamId", "awayTeamId"} <= set(play_df.columns):
            return {}
        side_of = {str(play_df["homeTeamId"][0]): "home", str(play_df["awayTeamId"][0]): "away"}
        sides = {}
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

    def __attach_player_ids(self, play_df):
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
        from collections import defaultdict

        # 1) clean captured names, then null obvious artifacts (always runs)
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

        # 2) resolve a roster (passed in, or live fetch when allowed)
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
        # Roster first, box score second. Both feed the same set-valued lookups
        # below, so order only affects which source seeds a name -- and since the
        # two agree on ids, a name present in both stays unambiguous. A name that
        # genuinely maps to two different ids becomes ambiguous and is dropped,
        # which is the intended conservative behavior.
        records = self.__roster_records(roster) + self.__boxscore_records()
        if not records:
            return play_df

        # 3) team-aware + global-unique lookups (ambiguous names are dropped)
        by_name, by_name_team = defaultdict(set), defaultdict(set)
        for nn, aid, tid in records:
            by_name[nn].add(aid)
            by_name_team[(nn, tid)].add(aid)
        team_lu = {k: next(iter(v)) for k, v in by_name_team.items() if len(v) == 1}
        global_lu = {k: next(iter(v)) for k, v in by_name.items() if len(v) == 1}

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
        initial_lu = {k: next(iter(v)) for k, v in by_initial.items() if len(v) == 1}
        last_lu = {k: next(iter(v)) for k, v in by_last.items() if len(v) == 1}
        full_named = {aid for nn, aid, _ in records if len(nn.split()[0]) > 1}  # not just "B. Glenn"

        def _match(name, team_id, *, allow_fallback=True, prefer_local=True):
            """Exact tiers always; the fuzzy tiers only when ``allow_fallback``.

            The fuzzy tiers key on a bare surname, so they must NOT be run on a
            name that still carries a narrative tail -- the tail word is itself a
            plausible surname. See ``_resolve``.
            """
            nn = _norm_player_name(name)
            if not nn:
                return None
            tid = str(team_id)
            aid = team_lu.get((nn, tid))
            if aid is not None:
                return aid
            # 2021+ text writes "#12 D.Haughton", which normalizes to one token ("dhaughton"); the
            # catcher on a lateral keeps that name (coalesce_participants), so read it as an initial
            parts = _name_parts(name, _norm_player_name)
            local = initial_lu.get((f"{parts[0][0]} {parts[-1]}", tid)) if len(parts) >= 2 and parts[-1] else None
            aid = global_lu.get(nn)
            if aid is not None:
                # a local player known only by initial (a current game's roster) beats the other team's full name
                return local if prefer_local and local is not None and local not in full_named else aid
            if not allow_fallback:
                return None
            return local if local is not None else last_lu.get((parts[-1], tid))

        def _resolve(name, team_id, prefer_local=True):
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
            aid = _match(name, team_id, allow_fallback=not has_tail, prefer_local=prefer_local and not has_tail)
            if aid is not None:
                return {"name": name, "id": aid}
            if has_tail and trimmed:
                aid = _match(trimmed, team_id, prefer_local=prefer_local)
                if aid is not None:
                    return {"name": trimmed, "id": aid}
            # Neither form matched: keep the name as captured. Without a roster
            # hit there is no evidence the tail is narrative bleed rather than
            # part of the name, so trimming here would be a guess.
            return {"name": name, "id": None}

        # 4) attach {type}_player_id (fill nulls only; preserve participant ids)
        _RESOLVED = pl.Struct([pl.Field("name", pl.Utf8), pl.Field("id", pl.Int64)])
        play_df = given = _with_fumbler_team(play_df)
        exprs = []
        for name_col, id_col, team_col in self._PLAYER_ID_TEAM_MAP:
            if name_col not in play_df.columns or team_col not in play_df.columns:
                continue
            local = name_col != "fumble_player_name"  # pos_team only guesses a fumbler's (a punt returner's differs)
            resolved = (
                pl.struct([pl.col(name_col).alias("_n"), pl.col(team_col).cast(pl.Utf8).alias("_t")])
                .map_elements(lambda s, p=local: _resolve(s["_n"], s["_t"], p), return_dtype=_RESOLVED)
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

        box = (getattr(self, "json", None) or {}).get("boxscore")  # step 5: it settles a first name that contradicts
        play_df = _drop_contradicted_ids(play_df, given, self._PLAYER_ID_TEAM_MAP, records, box, _norm_player_name)
        return _fill_sole_passer(self.__attach_jersey_ids(play_df.drop("__fumbler_team", strict=False), roster), box)

    def __attach_jersey_ids(self, play_df, roster):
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

    def __add_actor_jersey_position(self, play_df):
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

    def __add_fourth_down_probs(self, play_df):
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

    def __add_two_pt_probs(self, play_df):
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
    ):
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

            if (pbp_json.get("header").get("competitions")[0].get("playByPlaySource") != "none") and (
                len(pbp_txt["drives"]) > 0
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
                    .pipe(self.__process_epa)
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
                self.plays_json = self.plays_json.pipe(self.__join_participants)
                self.plays_json = self.plays_json.pipe(self.__attach_player_ids)
                self.plays_json = self.plays_json.pipe(self.__add_player_slots)
                self.plays_json = self.plays_json.pipe(self.__add_actor_jersey_position)
                # after the actor positions: CFB's fake punt / field goal reads the passer's or rusher's position
                self.plays_json = self.plays_json.pipe(_add_play_flags)
                if fourth_down_probs:
                    self.plays_json = self.__add_fourth_down_probs(self.plays_json)
                if two_pt_probs:
                    self.plays_json = self.__add_two_pt_probs(self.plays_json)
                self.ran_pipeline = True
                advBoxScore = self.plays_json.pipe(self.create_box_score)
                # play_id: the play id under the name the game-story / win-probability frames use
                self.plays_json = self.plays_json.pipe(self.__documented_dtypes).pipe(_with_play_id)
                # Keep the enriched polars frame: plays_json becomes a list of
                # dicts below (and callers mutate it), so consumers that need
                # to re-aggregate windows (Game on Paper's ?span= boxes filter
                # the frame and re-run create_box_score) read plays_frame.
                self.plays_frame = self.plays_json
                self.plays_json = self.plays_json.to_dicts()
                pbp_json = _pipeline_payload(self.gameId, pbp_txt, self.plays_json, adv_box_score=advBoxScore)
                self.json = pbp_json
            self.ran_pipeline = True
        if validate:
            self.json["validation"] = self._validation_report("cfb")
        return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

    def _validation_report(self, league: str) -> dict:
        """Score ``self.plays_frame`` with the packaged per-game gate (``validate=True``).

        Returns an empty dict when the pipeline produced no frame (corrupt feed,
        ``playByPlaySource == "none"``), so the caller never has to guard.
        """
        from sportsdataverse.validation import validate_game

        frame = getattr(self, "plays_frame", None)
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            return {}
        return validate_game(
            frame,
            league,
            header=self.json.get("header"),
            source=getattr(self, "source", "espn"),
            summary=self.json,
            box=self.json.get("advBoxScore"),
        ).to_dict()

    def add_fourth_down_probs(self):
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

    def add_2pt_probs(self):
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

    def run_cleaning_pipeline(self):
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
                pbp_json.get("header").get("competitions")[0].get("playByPlaySource") != "none"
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

    def corrupt_pbp_check(self):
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
            self.json.get("header").get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logger.debug(
                f"{self.gameId}: appear to be too few plays ({len(self.json['plays'])}) for a completed game. run_processing_pipeline did not run",
            )
            return True
        if (len(self.json["plays"]) > 500) and (
            self.json.get("header").get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logger.debug(
                f"{self.gameId}: appear to be too many plays ({len(self.json['plays'])}) for a completed game. run_processing_pipeline did not run",
            )
            return True
        return False
