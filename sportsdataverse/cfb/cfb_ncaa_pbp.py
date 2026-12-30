"""Parse stats.ncaa.org college-football (NCAA sport code ``MFB``) play-by-play
HTML into a tidy polars frame.

Structured, cfbfastR-style: one row per play with drive context + down/distance/
yard_line + play_type + players (rusher/passer/receiver/kicker/punter/returner/
tacklers, plus the hurriers, pass breakup, fumble forcer, holder and long snapper
the text names) + directions + yards + kick/FG details + scoring/turnover/penalty/first-
down/out-of-bounds flags, keeping the raw ``play_text`` for anything not yet lifted.

**Provenance.** Original sdv-py code (no upstream port). The HTML source is the
Akamai-``bm-verify``-gated ``/contests/{id}/play_by_play`` game page, fetched via
the shared browser transport in :mod:`sportsdataverse.mbb.mbb_ncaa_fetch`
(patchright + ``--headless=new`` + residential IP). This module is the *parser*
half of that pipeline; capture/discovery is a producer concern.

Markup (fixture-verified, contest 5362535): ``div.drives`` holds, per drive, an
``h5.(non_)scoring_play`` title, a header-body ``div`` (team + score), then a
``div`` whose bordered child ``div``s are the plays -- each ``<span>`` bold
down/dist/yardline + ``<span>`` play text. ``scoring_play`` class = drive scored.
"""

from __future__ import annotations

import re
from itertools import pairwise
from typing import TYPE_CHECKING

import polars as pl
from bs4 import BeautifulSoup, Tag
from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.cfb.cfb_ncaa_text_flags import add_ncaa_text_flags

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["DRIVE_TITLES_SCHEMA", "PBP_SCHEMA", "parse_cfb_ncaa_drive_titles", "parse_cfb_ncaa_pbp"]

# A player name, in any of the page generations' forms (case-SENSITIVE inside the
# case-insensitive play regexes: names are capitalized, the narrative is not):
#   * official "Last[ Suffix],First" -- "Wilborn Jr.,James", "Smith, Danny", "McKENZIE, D"; the last name can be
#     several words, the first of them lowercase -- "Van Dyke,Tyler", "SAINT JUSTE, D.", "de Laura,Jayden"
#   * 2019-era "First Last" -- "Joe Burrow", "C. Ed.-Helaire", "K. Duncan Jr.", or a lone
#     surname ("ALEXANDER-STEVE"); anchored by the play verb that follows it
#   * 2025 jersey style -- "#95 K.Kimble"
# A suffix can be space- or comma-separated from the surname: the pages print
# "Brown V,Samuel", "Didio, Jr.,Mark" and (with no first name at all) "GILLIAM, Jr.".
_SUFFIX = r"(?:,?\s(?:Jr|JR|Sr|SR|II|III|IV|V)\.?)?"
# Accented letters are letters: an ASCII class read "Mu\u00f1oz,Richie" as "Richie". \u02bb is the Hawaiian okina.
_UP = r"A-Z\u00c0-\u00d6\u00d8-\u00de" + "".join(c for c in map(chr, range(0x100, 0x180)) if c.isupper())
_LET = r"A-Za-z\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u017f\u02bb"
_TOKEN = rf"[{_UP}][{_LET}.'\u2019\-]*"
_LAST = (
    rf"(?:\b(?:de|la|del|da|di|du|le|van|von|der|den|st\.?)\s){{0,2}}(?:{_TOKEN}\s){{0,2}}[{_UP}][{_LET}.'\u2019\-]+"
)
# The word after "Kalija Lipscomb," in "incomplete to Kalija Lipscomb, QB hurry by" starts the next clause, no first name;
# "Reese,QB" is a player.
_FIRST = rf"(?!(?:QB hurr(?:y|ied)|PENALTY|TEAM|TOUCHDOWN|TIMEOUT|SAFETY|END)\b){_TOKEN}"
# The bare-token form ends on a non-word char: without that guard it reads the side code
# out of a yard-line token ("thrown to NCSU50" -> receiver "NCSU").
_NAME = (
    rf"(?-i:{_LAST}{_SUFFIX},\s?{_FIRST}|#\d{{1,2}}\s{_TOKEN}"
    rf"|{_TOKEN}(?:\s{_TOKEN}){{0,2}}{_SUFFIX}(?!\w))"
)
_LAST_FIRST_RE = re.compile(rf"^{_LAST}{_SUFFIX},\s?{_FIRST}$")
# one tackler, alone in the group: "First Last[ Jr.]", "A. J. Davis", "Maye,Jon Ross"
_FIRST_LAST_RE = re.compile(rf"^(?:[{_UP}]\.\s)?{_TOKEN}(?:\s{_TOKEN})?{_SUFFIX}$")
# the same, and "Hall, P. J.", "Lee,Jalen B.", "Turner, Trey III", "Randle jr., Rod", "OGBURN,Jr., Da", "Dickens,K2"
_ANY_SUFFIX = r"(?:(?:,\s?|\s)(?i:Jr|Sr|II|III|IV|V|ll|lll)\.?)?"
_LAST_TWO_FIRST_RE = re.compile(
    rf"^{_LAST}{_ANY_SUFFIX},\s?{_FIRST}\d?(?:\s[{_UP}][a-z]+|\s[{_UP}]\.?)?(?:(?=,?\s){_ANY_SUFFIX})?$"
)
# "Big Kat Bryant", "Je Ryan Butler", "Robert de Wolff"; not "Simon D. Walker", which can be Simon and D. Walker
_THREE_WORDS_RE = re.compile(
    rf"^(?!(?:Jr|Sr)\b)(?:[{_UP}]{{2}}|[{_UP}][{_LET}'\u2019]*[a-z])\s(?!(?:Jr|Sr)\b)(?:[{_UP}][{_LET}'\u2019]*[a-z]|de|la|van|von|der)"
    rf"\s(?!(?:State|Point|Mines|Tech|College|University)\b)[{_UP}][{_LET}'\u2019\-]*[a-z]{_SUFFIX}$"
)


def _clean_name(name: str | None) -> str | None:
    """Drop the sentence period the regex swallows ("DRAYTON, Matt." / "Hodge, C..") -- an
    initial keeps its own ("Covington, J.")."""
    if not name:
        return name
    while name.endswith(".."):
        name = name[:-1]
    last = re.split(r"[,\s]+", name)[-1]
    letters = re.sub(rf"[^{_LET}]", "", last)
    # count LETTERS, not characters: "D.J." is two initials, not a 3-letter word.
    # "Jr."/"Sr." own their period; a roman-numeral suffix does not, so a
    # terminal one is the sentence's ("Wilbert Boyd IV.").
    # A lone "V." after the comma is a first initial ("Lee, V."), not the fifth.
    keep = len(letters) < 3 and (letters.upper() not in ("II", "IV", "V") or re.search(r",\s?V\.$", name) is not None)
    return name if keep or not name.endswith(".") else name[:-1]


# Yard-line token = side code + yard number (0-50). A code is NOT a fixed character
# class: "Ric25", "W&M25", nicknames ("SPARTANS25"), digits ("SFA2" + 25 is printed
# "SFA225"), hyphens ("SU-ETSU25"), "ST. FRAN20", "MONT_ST25", "HOW(3)30"; and play
# text abbreviates differently from the drive headers ("SDSU00" / "Hawaii15" / "FAU 47"
# against "SDS25" / "HAW25" / "FAU25"). Tokens are therefore captured whole and split
# against the game's own codes (:func:`_side_codes`, :func:`_split_yard_line`) --
# the one side-code rule shared by the parser and ``cfb_ncaa_cfbfastr``.
_SIDE_CHARS = r"[\w&.'~()\-]"
_YL_TOKEN = rf"{_SIDE_CHARS}+(?: [A-Za-z]{_SIDE_CHARS}*)? ?\d{{1,2}}"

# h5 drive title: "{team} {RESULT} {clock},{yardline}, {n} plays, {yards} yards, {top} {a} - {h}".
# RESULT is an OPTIONAL all-caps token (TD/FG/FGA/PUNT/INT/FUMB/DOWNS/HALF/...);
# anchoring on that keeps multi-word team names intact when it is missing (a
# lazy `.+?` team + mandatory result donates "Carolina" -> "East Carolina" = "East").
_DRIVE_RE = re.compile(
    r"^(?P<team>.+?)(?:\s+(?P<result>[A-Z/]{2,10}))?\s+"
    r"(?P<start_clock>\d+:\d+),(?P<start_yard_line>[^,]*\d),\s+"
    r"(?P<n_plays>\d+)\s+plays?,\s+(?P<yards>-?\d+)\s+yards?,\s+(?P<top>\d+:\d+)\s+"
    r"(?P<score_away>\d+)\s*-\s*(?P<score_home>\d+)\s*$"
)
_DD_RE = re.compile(
    r"^(?P<down>1st|2nd|3rd|4th)\s+&\s+(?P<distance>\d+|Goal)\s+at\s+(?P<yard_line>\S.*\d)\s*$",
    re.IGNORECASE,
)
_DOWN = {"1st": 1, "2nd": 2, "3rd": 3, "4th": 4}


def _yl_candidates(token: str) -> list[tuple[str, int]]:
    """(code, yard) splits of a token: the yard is its last 2 or 1 digits (<= 50)."""
    out = []
    for k in (2, 1):
        num = token[-k:]
        code = token[:-k].rstrip()
        if len(token) > k and num.isdigit() and int(num) <= 50 and re.search("[A-Za-z]", code):
            out.append((code, int(num)))
    return out


def _norm_code(code: str) -> str:
    return re.sub(r"[^a-z0-9]", "", code.lower())


def _side_codes(tokens: list[str]) -> list[str]:
    """The game's (up to two) side codes, from its drive-header/down-distance tokens.

    Greedy cover: the code that explains the most tokens wins, then the best code
    among the tokens it leaves (ties -> the shorter code). "SFA225"/"SFA232"/"SFA20"
    all share "SFA2" but not "SFA" (225 > 50) nor "SFA22"/"SFA23".
    """
    remaining = [t for t in tokens if _yl_candidates(t)]
    codes: list[str] = []
    while remaining and len(codes) < 2:
        counts: dict[str, int] = {}
        for t in remaining:
            for c, _ in _yl_candidates(t):
                counts[c] = counts.get(c, 0) + 1
        best = max(counts.items(), key=lambda kv: (kv[1], -len(kv[0])))[0]
        codes.append(best)
        remaining = [t for t in remaining if best not in (c for c, _ in _yl_candidates(t))]
    return codes


def _match_code(code: str, codes: list[str]) -> str | None:
    """The game side code a text code names: the same code (case/punctuation aside) or a
    unique prefix either way ("SDSU" -> "SDS", "Hawaii" -> "HAW")."""
    n = _norm_code(code)
    for c in codes:
        if _norm_code(c) == n:
            return c
    hits = [c for c in codes if n.startswith(_norm_code(c)) or _norm_code(c).startswith(n)]
    return hits[0] if len(hits) == 1 else None


#: plays snapped from the drive offense's own spot -- the only rows that may vote on a
#: team's own yard-line side (see :func:`_own_side_codes`).
_SCRIMMAGE_TYPES = ("rush", "pass", "sack", "kneel", "punt", "field_goal")


def _own_side_codes(rows: list[dict]) -> dict[str, str]:
    """Each offense's own yard-line side code (e.g. Merrimack -> 'MC').

    Drives overwhelmingly start in the offense's own territory, so of the two
    possible (team name -> side code) assignments, pick the one under which more
    first-SNAPS-of-drive sit on the offense's own side. Only scrimmage plays vote: a
    drive's first row is usually the kickoff, which sits in the RECEIVING team's
    drive but is spotted on the KICKING team's side. Drives with no scrimmage play
    cast no vote. Rows need ``offense``, ``yard_line_side``, ``play_type``,
    ``drive_number``.

    A tied vote is broken by that same kickoff geometry: every kickoff votes for the
    assignment under which the drive offense's own side is NOT the kickoff's side.
    With no evidence either way the alphabetical pairing (sorted teams -> sorted
    sides) is returned, so the result never depends on hash order (``PYTHONHASHSEED``).
    """
    teams = sorted({r["offense"] for r in rows if r["offense"]})
    sides = sorted({r["yard_line_side"] for r in rows if r["yard_line_side"]})
    if len(teams) != 2 or len(sides) != 2:
        return {}
    firsts: dict[int, dict] = {}
    for r in rows:
        if r["yard_line_side"] and r["play_type"] in _SCRIMMAGE_TYPES:
            firsts.setdefault(r["drive_number"], r)
    a = {teams[0]: sides[0], teams[1]: sides[1]}
    b = {teams[0]: sides[1], teams[1]: sides[0]}
    score_a = sum(1 for r in firsts.values() if a.get(r["offense"]) == r["yard_line_side"])
    score_b = sum(1 for r in firsts.values() if b.get(r["offense"]) == r["yard_line_side"])
    if score_a == score_b:
        kickoffs = [r for r in rows if r["play_type"] == "kickoff" and r["yard_line_side"] and r["offense"] in a]
        score_a = sum(1 for r in kickoffs if a[r["offense"]] != r["yard_line_side"])
        score_b = sum(1 for r in kickoffs if b[r["offense"]] != r["yard_line_side"])
    return a if score_a >= score_b else b


def _split_yard_line(token: str | None, codes: list[str]) -> tuple[str | None, int] | None:
    """Split a yard-line token into (game side code, yard) -> ``None`` when unresolvable.

    Matches a candidate code against ``codes`` case/punctuation-insensitively, then by a
    unique prefix ("SDSU" -> "SDS", "Hawaii" -> "HAW"). With no ``codes`` the 2-digit
    split wins. Midfield ("50") has no side: ``(None, 50)``.
    """
    if not token:
        return None
    if token.strip() == "50":
        return None, 50
    cands = _yl_candidates(token)
    for c, n in cands:
        for code in codes:
            if _norm_code(c) == _norm_code(code):
                return code, n
    for c, n in cands:
        hits = [
            code
            for code in codes
            if _norm_code(c).startswith(_norm_code(code)) or _norm_code(code).startswith(_norm_code(c))
        ]
        if len(hits) == 1:
            return hits[0], n
    if codes or not cands:
        return None
    return cands[0]


# --- play_text field regexes ----------------------------------------------
# some games prefix each play with "(MM:SS)" / "Clock MM:SS,"
_CLOCK_RE = re.compile(r"^(?:\((\d{1,2}:\d{2})\)|Clock (\d{1,2}:\d{2}),)\s*")
_REVIEW_RE = re.compile(r"\s*(?:The previous play is under|\(Original Play:)")
_RECOVERED_BY_RE = re.compile(r"recovered by (\S+) ")
# "recovered by UNI Friedrich, J. at SDSU39", "recovered by MIN 35 D.LeCaptain at MIN35", "recovered by UM Chris Herndon on DU48"
_RECOVERER_RE = re.compile(rf"recovered by (?P<code>\S+) (?:\d{{1,2}} )?(?P<player>{_NAME})(?= (?:at|on) |[,.;]|$)")
# 2025 words, or the 2019-era codes "SH,"/"SHOT,"/"SG,"/"SGUN,"/"NHSG,"/"NH,"/"PSTL,"
_FORMATION_RE = re.compile(
    r"^(Shotgun, No Huddle|No Huddle, Shotgun|No Huddle(?:-Shotgun)?|Shotgun|Wildcat|Pistol|(?:SHOT|SGUN|NHSG|PSTL|SG|SH|NH),),?\s+"
)
# A timeout noted on the play before it (2013-20): "... to the FAU32, timeout WKU, clock 00:22."
_TIMEOUT_NOTE_RE = re.compile(r",?\s*\btimeout [^,]+, clock \d{1,2}:\d{2}", re.IGNORECASE)
_SNAP_VERB_RE = re.compile(r"\s(?:rush|pass|punt|kickoff|sacked|field goal attempt)\b")
# A run or pass out of punt formation: "PUNT, Trevor Spence rush for 4 yards".
_FAKE_PUNT_RE = re.compile(r"^PUNT,\s(?=[^,]+(?:,[^,]+)? (?:rush|pass) )")
# The play's yardage is its FIRST "for ..." clause: "for 7 yards gain" / "for 5 yards
# loss" (2025), "for loss of 4 yards" / "for 13 yards" (2019-era), "for no gain".
# Leftmost wins, so a later fumble-advance clause ("..., recovered by VU Smith at
# VU36, Smith for 1 yard to the VU37") is not read as the play's gain.
_YARDS_RE = re.compile(
    r"for (?:(?P<n>\d+) yards? (?P<dir>gain|loss)|(?:a )?loss of (?P<loss>\d+) yards?|(?P<plain>\d+) yards?\b|no gain)",
    re.IGNORECASE,
)
# "to the VU37" -- or "to the 50 yardline" (midfield has no side code; emitted as "50")
_END_YL_RE = re.compile(rf"to the (?:(50) yard ?line|({_YL_TOKEN})(?!\w))")


def _end_yard_line(text: str) -> str | None:
    """The last spot the text walks the ball to -- the play's end yard line."""
    return next((a or b for a, b in reversed(_END_YL_RE.findall(text))), None)


_RUSH_RE = re.compile(
    rf"(?P<rusher>{_NAME}) rush(?:es)?(?:\s+(?P<dir>left|right|middle|up the middle))?",
    re.IGNORECASE,
)
_PASS_RE = re.compile(
    rf"(?P<passer>{_NAME})(?-i:(?:\s[a-z]+){{0,2}}) pass (?P<result>complete|incomplete|intercepted)"
    rf"(?:\s+(?P<depth>short|deep))?(?:\s+(?P<dir>left|right|middle))?"
    rf"(?:.*?\bto\s+(?P<receiver>{_NAME}))?",
    re.IGNORECASE,
)
# The kicker is optional ("kickoff 64 yards to the SCSU01 ..." names none), an onside kick reads
# "<kicker> onside kickoff", and a kick can travel "1 yard" or a negative distance.
_KICKOFF_RE = re.compile(
    rf"(?:(?P<kicker>{_NAME}) )?(?:onside )?kickoff -?\d+ yards?(?:.*?(?P<returner>{_NAME}) return)?", re.IGNORECASE
)
_PUNT_RE = re.compile(
    rf"(?:(?P<punter>{_NAME}) )?punt -?\d+ yards?"
    rf"(?:.*?(?:fair catch by (?P<fc>{_NAME})|(?P<returner>{_NAME}) return))?",
    re.IGNORECASE,
)
_SACK_RE = re.compile(rf"(?P<passer>{_NAME}) sacked", re.IGNORECASE)
# "Kneel down by Rogers,Will at MSU01" / "de Laura,Jayden". A name with no comma is the team ("Kneel down by
# Western Ky. at WKU25"), whose kneel the box gives to no player.
_KNEEL_RE = re.compile(r"kneel down by (?P<rusher>(?:(?! at )[^,])+,(?:(?! at ).)+) at ", re.IGNORECASE)
_FG_RE = re.compile(rf"(?P<kicker>{_NAME}) field goal", re.IGNORECASE)
_XP_RE = re.compile(rf"(?P<kicker>{_NAME}) kick attempt", re.IGNORECASE)
#: play kinds by text marker, in tie-break order: the FIRST marker in the text types the
#: play, so a row that prints the touchdown and its PAT together ("... TOUCHDOWN, clock
#: 04:29, HARRIS, Clayton kick attempt good.") is the scoring play, not the kick. A 2-pt
#: "rush attempt" also contains "rush", hence the order; "rush" needs its own spaces so a
#: surname ("Rush,Jarvis pass ...") is not a verb.
_KIND_MARKERS = (
    ("kickoff", ("kickoff",)),
    ("punt", ("punt",)),
    ("field_goal", ("field goal",)),
    ("extra_point", ("kick attempt", "extra point")),
    ("two_point", ("pass attempt", "run attempt", "rush attempt")),
    ("sack", ("sacked",)),
    ("pass", ("pass complete", "pass incomplete", "pass intercepted")),
    ("kneel", ("kneel",)),
    ("rush", (r"(?:^|(?<=\s))rush(?:es)?\s",)),
)


def _play_kind(tl: str) -> str | None:
    best: tuple[int, int, str] | None = None
    for prio, (kind, markers) in enumerate(_KIND_MARKERS):
        hits = [m.start() for m in (re.search(x, tl) for x in markers) if m]
        if hits and (best is None or min(hits) < best[0]):
            best = (min(hits), prio, kind)
    return best[2] if best else None


_POSSESSION_RE = re.compile(r"^[^,]{1,16}? ball on [^,]*\d")  # "AKR ball on AKR20." / "Ore ball on Ore25." drive marker
_TWOPT_RE = re.compile(
    rf"(?P<player>{_NAME}) (?P<kind>pass|run|rush) attempt (?P<result>Successful|failed)",
    re.IGNORECASE,
)
# A negative distance is the page's own error (57 of 129 negative kickoffs say "touchback", "kickoff -50 yards to the
# PVAM0"), so it stays unknown: the kick regexes above read its names, these read only a non-negative distance.
_KICK_YDS_RE = re.compile(r"kickoff (\d+) yards?", re.IGNORECASE)
_PUNT_YDS_RE = re.compile(r"punt (\d+) yards?", re.IGNORECASE)
#: a quoted nickname after a name ('Scott,Jayden "Duke" return', 'Lacey Jr.,Karle "KJ" pass'): no actor regex reads one
#: (only a quote right after a name: a challenge's quoted subject, '- "Fumble"', is not a nickname)
#: (capped and without punctuation, so an unbalanced quote such as 'Drummer,Ja"Mez' cannot swallow a span up to a
#: later quote)
_NICKNAME_RE = re.compile(r'(?<=[A-Za-z.\u2019\']) "[^".()]{1,20}"')
#: 2026: a nickname in brackets, inside a tackler's own ("(Walker,Scott (Tre)).") or before the next words
_BRACKET_NICKNAME_RE = re.compile(r"(,\s?[A-Z][\w.'\u2019-]*) \([A-Z][a-z]{1,11}\)(?=\)| \(| at )")
#: a school's state, not a tackler: "Miami (OH)", "LN(PA)23"; "TM" is the team
_STATE_RE = re.compile(r"(?!TM)[A-Z]{2}")
# NCAA reports both "return 1 yard" and "return -1 yards". Keep the
# sign for punts, kickoffs and the interception returns in cfbfastR.
_RET_YDS_RE = re.compile(r"\breturn (?:(-?\d+)|for loss of (\d+)) yards?\b", re.IGNORECASE)
# "from 24 yards GOOD" (2025) / "from 24 GOOD" (2019-era)
#: 2013-2023 pages print "attempt from 45 GOOD | MISSED | BLOCKED"; 2020 on, "attempt from 34 yards
#: GOOD | NO GOOD". MISSED was left out, so every miss in the older format carried no outcome.
_FG_DETAIL_RE = re.compile(r"field goal attempt from (\d+)(?: yards)?\s+(GOOD|NO GOOD|MISSED|BLOCKED)", re.IGNORECASE)
_PENALTY_RE = re.compile(
    rf"PENALTY (?P<team>{_SIDE_CHARS}{{2,10}}) (?P<type>[A-Za-z][A-Za-z /'\-]*?)"
    rf"(?:\s+\((?P<player>{_NAME})\))?\s+(?P<yards>\d+) yards",
    re.IGNORECASE,
)

#: Defensive / special-teams actors the text names outside the tackler parentheses. All
#: measured on the 2024 + 2025 sample bundles (``ncaa-mfb-football-raw``):
#: "QB hurried by Walker,Jailin." (28 plays; "... by A and B" for two hurriers; "QB hurry by" in the older text),
#: "broken up by Wright,Ceyair." (41), "forced by Walker,Jailin" (3) and the try's
#: "(H: Evans,James, LS: Langston,Mark)" (54).
_HURRY_RE = re.compile(rf"QB hurr(?:ied|y) by (?P<h1>{_NAME})(?: and (?P<h2>{_NAME}))?")
_BROKEN_UP_RE = re.compile(rf"broken up by (?P<p>{_NAME})")
_FORCED_BY_RE = re.compile(rf"forced by (?P<p>{_NAME})")
_HOLDER_RE = re.compile(rf"\(H: (?P<p>{_NAME})")
_LONG_SNAPPER_RE = re.compile(rf"\bLS: (?P<p>{_NAME})")

_DECOMP_KEYS = (
    "play_type",
    "clock",
    "yards_gained",
    "formation",
    "passer",
    "rusher",
    "receiver",
    "kicker",
    "punter",
    "returner",
    "run_direction",
    "pass_complete",
    "pass_depth",
    "pass_direction",
    "tackler_1",
    "tackler_2",
    "hurrier_1",
    "hurrier_2",
    "broken_up_by",
    "forced_by",
    "fumble_recovered_by",
    "fumble_recovery_team",
    "holder",
    "long_snapper",
    "kick_yards",
    "return_yards",
    "punt_yards",
    "fg_distance",
    "fg_made",
    "is_first_down",
    "is_touchdown",
    "is_safety",
    "is_fumble",
    "is_turnover",
    "turnover_type",
    "out_of_bounds",
    "no_play",
    "fair_catch",
    "penalty_flag",
    "penalty_team",
    "penalty_type",
    "penalty_player",
    "penalty_yards",
    "end_yard_line",
)


def _spaces(text: str) -> str:
    return " ".join(text.split())


#: "rush middle for 16 yards gain (3) to the BCE41 ... PENALTY": the carry the box credits, up to the foul's spot.
_CREDITED_RUN_RE = re.compile(r"\bfor \d+ yards? (?:gain|loss) \((-?\d+)\)", re.IGNORECASE)


def _credited_run(text: str, gain: int | None) -> int | None:
    """A run's yards after an enforced foul, as stats.ncaa.org's own box counts them.

    Quarter by quarter, 2021-26, the box takes the number in parentheses 1,151 times to 21 when it is no longer than
    the run, and the whole run 50 times to 3 when it is longer; a number under -20 is penalty yardage, not a carry.
    """
    m = _CREDITED_RUN_RE.search(text)
    return int(m.group(1)) if m and gain is not None and -20 <= int(m.group(1)) <= gain else gain


def _yards_gained(text: str) -> int | None:
    """Signed yards of the play's FIRST ``for N yards`` clause -- the ball carrier's gain.

    After a fumble or lateral the text carries a second clause for the recovering /
    trailing runner; it is deliberately ignored, matching cfbfastR. The published
    cfbfastR pbp parquet carries no ``yards_gained`` column: the column checked was
    ESPN's ``statYardage``, which equals the FIRST clause on 336 of the 363 decisive
    2023-24 scrimmage fumble continuations (92.6%; 18 match the last clause, and the
    remainder are ``statYardage`` adjusted for an enforced penalty).
    """
    m = _YARDS_RE.search(text)
    if not m:
        return None
    if m.group("n"):
        return int(m.group("n")) * (1 if m.group("dir").lower() == "gain" else -1)
    if m.group("loss"):
        return -int(m.group("loss"))
    return int(m.group("plain")) if m.group("plain") else 0


# Two tacklers in one group, as the pages separate them: ";" (2021 on), ":" (2013-20), the ":" mangled into "3a" (2019), or
# nothing: "Smith, JohnDOE, Jane", and after a bare initial "Harold, EDean, D" / "McDonald, DMcCarthy, C".
_SEPARATOR = rf"\s*[;:]\s*|(?<=[\w.,])3a(?=[{_UP}])"
_SEPARATOR_RE = re.compile(_SEPARATOR)
_TACKLER_SPLIT_RE = re.compile(
    rf"(?<=[a-z.])(?=[{_UP}][{_LET}.'\-]*,(?:\s?[{_UP}]|\s*$))"
    rf"|(?:(?<=,[{_UP}])|(?<=, [{_UP}]))(?=(?:Mc|Mac)?[{_UP}][a-z']+(?:-[{_UP}][a-z']+)?,\s?[{_UP}])"
)
# a lone space or a comma does it too: "Jarvis, Richard Banfield, Daryl", "Lawson,Jordan, Narcisse,Mason"
_LAST_FIRST_PAIR_RE = re.compile(
    rf"^({_TOKEN}{_SUFFIX},\s?{_TOKEN})\s({_LAST}{_SUFFIX},\s?{_FIRST})$|^({_LAST}{_SUFFIX},{_FIRST}),\s({_LAST}{_SUFFIX},{_FIRST})$"
)
# in capitals not even an initial parts plain names that run together: "LAMARN. TURNER" is Lamar and N. Turner
_INITIAL_JOIN_RE = re.compile(rf"(?<=[a-z]{{3}})(?=[{_UP}]\.\s?[{_UP}])")
_RUN_TOGETHER_RE = re.compile(rf"^[{_UP}]{{5,}}\.\s")
# elsewhere a capital inside a word can: "Kelvin Ume|Pete Balthrop", "Zach VIGIL|Paul PIUKALA", "Alex Sezer, Jr.|Dan Gray"
_JOIN_RE = re.compile(
    rf"(?:(?<=[a-z])|(?<=[JS]r\.))(?=[{_UP}])|(?:(?<=[{_UP}]{{4}})|(?<=\sI[IV])|(?<=\sIII))(?=[{_UP}][a-z])"
)
_SHORT_END_RE = re.compile(rf"[ ,][{_UP}][a-z]{{1,2}}$")
_SURNAME_OPENING_RE = re.compile(r"(?:^|-)(?:Mc|Mac|De|Di|Du|La|Le|Lo|Van|Von)$")
# a short first name, the next player's surname and that one's suffix or initial: "WASHINGTON, Jes|ALEXANDER III", "Harris,J|Adams III"
_FIRST_AND_NEXT_RE = re.compile(rf",\s?(?:[{_UP}][a-z]+[{_UP}]{{2}}|[{_UP}]\.?[{_UP}])[{_LET}'\-]+(?:\s|,\s?[JS]r)")
_LETTERS_END_RE = re.compile(rf"[{_LET}]*$")
_FUMBLE_RE = re.compile(r"\bfumble", re.IGNORECASE)
# what a cut-off neighbor or a mangled ":" leaves around the names: "3aIsaac, Keenan", ". Williams, Jr."
_STRAY_RE = re.compile(r"^(?:3a(?=[A-Z])|[;:,.\s])+|[;:\s]+$")


def _joins(names: str, opening: int) -> list[int]:
    """Where a capital inside a word of ``names`` starts the next name.

    It doesn't after the letters that only open a name, any of up to ``opening`` of them ("McBride", "DeVante").
    A "Jr" or "IV" ends one.
    """
    found: list[int] = []
    previous = 0
    for m in _JOIN_RE.finditer(names):
        before = _LETTERS_END_RE.search(names[previous : m.start()].rstrip("."))
        letters = before.group() if before else ""
        if letters in ("Jr", "Sr", "II", "III", "IV") or len(letters) > opening:
            found.append(m.start())
        previous = m.start()
    return found


def _is_one_name(name: str) -> bool:
    """Whether ``name`` can be one player's, in any form the groups print."""
    if name.endswith(","):  # the page keeps 15 characters of a name: "MEITZENHEIMER,", "Dexter Lawson,"
        name = name.rstrip(", ")
        return len(name) <= 15 and not _joins(name, 2) and bool(_FIRST_LAST_RE.match(name) or _is_one_name(name))
    if _LAST_TWO_FIRST_RE.match(name):
        # with a second name in it there is a space to spare: "Drew OBryanHicks,Austin", "BUIRGE, AdamJONES-DAVIS A"
        last = re.sub(rf"{_ANY_SUFFIX}$", "", name.split(",")[0])
        spare = (_joins(name, 3) and " " in name.replace(", ", ",")) or (_joins(last, 2) and " " in last)
        return not spare and not _FIRST_AND_NEXT_RE.search(name)
    if _FIRST_LAST_RE.match(name):
        return not _RUN_TOGETHER_RE.match(name)
    return bool(_THREE_WORDS_RE.match(name)) and not _joins(name, 0)


def _cut_at_joins(names: str) -> list[str]:
    """The names in "Kelvin UmePete Balthrop" or "Luke TaffuriSpencer, Steven", or ``[]`` when they cannot be told apart.

    Every name needs a first and a last one, which settles most groups with two readings ("Anthony LaVoyAlex
    Fontaine"). The longer openings are set aside only when that fails ("Titus WallDarQuan McClendon").
    """
    for opening in (2, 3):
        joins = _joins(names, opening)
        cuts = [0, *joins, len(names)]
        pieces = [names[a:b].strip() for a, b in pairwise(cuts)]
        if len(pieces) == 1 or not all(re.search(r"[ ,]\s?\S", n) and _is_one_name(n) for n in pieces):
            continue
        # "Dan DelGrosso Carter Raleigh" is not Dan Del and Grosso Carter Raleigh
        if joins == _joins(names, 3) or not any(_THREE_WORDS_RE.match(n) for n in pieces):
            return pieces
    return []


def _split_part(part: str) -> list[str]:
    """The names in a part of a group that no ";", ":" or "3a" separates, or ``[]`` when they cannot be told apart."""
    if "," not in part:
        pieces = [x.strip() for x in _INITIAL_JOIN_RE.split(part)]
        return pieces if all(map(_is_one_name, pieces)) else _cut_at_joins(part)
    pair = _LAST_FIRST_PAIR_RE.match(part)
    if pair:
        return [n for n in pair.groups() if n]
    pieces = _join_fragments([x.strip() for x in _TACKLER_SPLIT_RE.split(part)])
    return pieces if all(map(_is_one_name, pieces)) else _cut_at_joins(part)


def _join_fragments(cut: list[str]) -> list[str]:
    """``cut`` with every piece that has no comma put back on the name it was cut from.

    That is the surname after it ("Mc|Clellan, Matt", "Ed|Stephens-Mc|Queen, T."), or the first name before
    it when that one has only its opening so far ("GOFF, Tra|Dariu|ADAMS, Blake").
    """
    names: list[str] = []
    fragments: list[str] = []
    for piece in cut:
        if "," not in piece:
            fragments.append(piece)
            continue
        while fragments and names and _SHORT_END_RE.search(names[-1]):
            if _SURNAME_OPENING_RE.search(fragments[0]) or re.match(r"(?:II|III|IV|Jr|Sr)\b", piece):
                break
            names[-1] += fragments.pop(0)
        names.append("".join(fragments) + piece)
        fragments = []
    return names + (["".join(fragments)] if fragments else [])


def _split_tacklers(group: str) -> list[str]:
    """The names in one tackler group, or ``[]`` when it cannot be read name by name."""
    names: list[str] = []
    for part in (_STRAY_RE.sub("", x) for x in _SEPARATOR_RE.split(group)):
        found = _split_part(part) if part else []
        if part and not found:
            return []
        names += found
    return [n.rstrip(", ") for n in names]


def _tackler_match(text: str) -> re.Match[str] | None:
    """The parenthesized group that names who stopped the play (not a kick's crew, a clock or a school's state).

    The last one, except on a fumble that prints one on each side of it: "sacked for loss of 8 yards to the
    KU24 (Smith,K.J.), fumble ... Bonds,Byron for 8 yards to the KU18 (Smithburg,Mike)." is Smith's sack.
    """
    pre = text.split("PENALTY")[0]  # tacklers belong to the play, before any penalty note
    cand = [
        m
        for m in re.finditer(r"\(([^()]+)\)", pre)
        if not m.group(1).startswith(("H:", "LS:"))
        and not m.group(1).strip().isdigit()
        and not _STATE_RE.fullmatch(m.group(1))
    ]
    fumble = _FUMBLE_RE.search(pre)
    first = [m for m in cand if fumble and m.start() < fumble.start()]
    return (first or cand)[-1] if cand else None


def _tackler_group(text: str) -> str | None:
    """The names inside :func:`_tackler_match`'s group."""
    m = _tackler_match(text)
    return re.sub(r"\s+,", ",", m.group(1).strip()) if m else None  # "Murphy ,Brandon"


def _tacklers(text: str) -> tuple[str | None, str | None]:
    """The (up to two) tacklers in the play's tackler group (:func:`_tackler_match`).

    2025 pages separate them with ";", the pages of 2013 to 2020 with ":". Some of the older ones
    arrive damaged: the ":" is mangled ("MORGAN, D.J.3aPAUL, Keyshawn") or gone entirely, one name
    running into the next ("Smith, JohnDOE, Jane", "Kelvin UmePete Balthrop"). "Last, First" names
    are pulled apart at the "Last, " that starts the next one, "First Last" names at the capital that
    does (:func:`_joins`). A group that can be read two ways is left null rather than emitted as garbage.
    """
    group = _tackler_group(text)
    if group is None:
        return None, None
    names = _split_tacklers(group)
    return (names[0], names[1] if len(names) > 1 else None) if names else (None, None)


# a first and a last name: "Smith, J", "Carson Primrose", "CH. SMITH", "Ronald Kent Jr."; not "HUGGINS" or " L."
_WHOLE_NAME_RE = re.compile(
    rf"{_LAST_FIRST_RE.pattern}|^(?:[{_UP}]\.\s)?(?:{_TOKEN}[a-z]|[{_UP}]{{1,2}}\.)\s[{_UP}][{_LET}.'\u2019\-]+{_SUFFIX}$"
)
_LAST_SEP_RE = re.compile(r"\s*(?:[;:,]|3a)?\s*$")
_FIRST_SEP_RE = re.compile(r"^\s*(?:[;:,]|3a)?\s*")
#: rows that are not plays
_MARKER_TYPES = ("drive_start", "period_marker", "timeout", "coin_toss")


def _split_by_known_names(rows: list[dict]) -> None:
    """Pull run-together tacklers apart by the names the same game prints on their own.

    "Dan DelGrosso Carter Raleigh" has two readings by itself, but a game that also credits "Dan DelGrosso"
    elsewhere settles it. One half must be such a name and the other a whole name; a group with more than
    one such reading stays as it was (two known halves come first). A group already read as one name
    ("THOMASFOSTER", "D. TomlinsonDaRon Payne") is only cut where its known half is no lone surname
    or both halves are known.
    """
    known = {r[k] for r in rows for k in ("tackler_1", "tackler_2") if r.get(k)}
    for r in rows:
        if r.get("play_type") in _MARKER_TYPES or r.get("tackler_2") or not r["play_text"]:
            continue
        group = r.get("tackler_1") or _tackler_group(_REVIEW_RE.split(_CLOCK_RE.sub("", r["play_text"]), 1)[0])
        if not group:
            continue
        cuts = {
            (_LAST_SEP_RE.sub("", group[:i]).strip(), _FIRST_SEP_RE.sub("", group[i:]).strip())
            for i in range(3, len(group) - 2)
        }
        both = {c for c in cuts if c[0] in known and c[1] in known}
        one = {
            c
            for c in cuts
            for a, b in (c, c[::-1])
            if a in known and _WHOLE_NAME_RE.match(b) and (not r.get("tackler_1") or _WHOLE_NAME_RE.match(a))
        }
        hits = both or one
        if len(hits) == 1:
            r["tackler_1"], r["tackler_2"] = hits.pop()


def _name_the_breakups(rows: list[dict]) -> None:
    """Move the name after an incompletion from ``tackler_1`` to ``broken_up_by``.

    Pages before 2022 (and some to 2025) write "pass incomplete to JACKSON, L. (Rochell, Robert).": nobody
    was tackled, Rochell broke the pass up. Those names match the official breakup totals of the 2014 to 2019 seasons.
    """
    for r in rows:
        if r.get("pass_complete") is not False or r.get("is_turnover") or r["is_fumble"]:
            continue
        if r["tackler_1"] and not r["tackler_2"] and not r["broken_up_by"]:
            r["broken_up_by"], r["tackler_1"] = r["tackler_1"], None


def _named_actors(text: str) -> dict[str, str | None]:
    """The hurriers, pass breakup, fumble forcer, holder and long snapper the text names.

    Read from the play only, before any penalty note (as :func:`_tacklers` does), so a
    flag's "(Last,First)" never lands here; names are cleaned like every other actor.
    """
    pre = text.split("PENALTY")[0]
    hurry = _HURRY_RE.search(pre)
    found = {
        "hurrier_1": hurry.group("h1") if hurry else None,
        "hurrier_2": hurry.group("h2") if hurry else None,
    }
    for key, pattern in (
        ("broken_up_by", _BROKEN_UP_RE),
        ("forced_by", _FORCED_BY_RE),
        ("holder", _HOLDER_RE),
        ("long_snapper", _LONG_SNAPPER_RE),
    ):
        m = pattern.search(pre)
        found[key] = m.group("p") if m else None
    return {k: _clean_name(v) for k, v in found.items()}


def _play_body(text: str, out: dict) -> str:
    """Extract the header and keep only the ruling in effect after any review."""
    cm = _CLOCK_RE.match(text)
    if cm:
        out["clock"] = cm.group(1)
        text = text[cm.end() :]
    fm = _FORMATION_RE.match(text)
    if fm:
        out["formation"] = fm.group(1)
        text = text[fm.end() :]
    # a replay review appends its note and, when overturned, reprints the ORIGINAL call
    # ("... PLAY OVERTURNED. (Original Play: ... TOUCHDOWN ...)"); only the ruling before
    # the note is the play (play_text keeps the whole string)
    text = _FAKE_PUNT_RE.sub("", _NICKNAME_RE.sub("", _REVIEW_RE.split(text, 1)[0]))
    return _BRACKET_NICKNAME_RE.sub(r"\1", text)


def _recognize_play(text: str) -> tuple[str, str | None]:
    """A timeout note can prefix a real snap. Classify the text left after removing it."""
    tl = text.lower()

    # non-play markers -- classify + return early (no per-play fields apply)
    if "drive start at" in tl or _POSSESSION_RE.match(text):  # "AKR ball on AKR20."
        return text, "drive_start"
    if re.search(r"(start|end) of (1st|2nd|3rd|4th) quarter|end of game|end of (?:the )?half", tl):
        return text, "period_marker"
    if "timeout" in tl:
        play = _TIMEOUT_NOTE_RE.sub("", text)
        if play == text or not _SNAP_VERB_RE.search(play):
            return text, "timeout"
        text, tl = play, play.lower()
    if "will receive" in tl or "will defend" in tl or "won the toss" in tl:
        return text, "coin_toss"
    return text, _play_kind(tl)


def _common_play_fields(text: str, out: dict) -> None:
    tl = text.lower()
    # universal flags (case-sensitive caps markers)
    out["is_first_down"] = "1ST DOWN" in text
    # "TOUCHDOWN nullified by penalty" scored nothing
    out["is_touchdown"] = "TOUCHDOWN" in text and "TOUCHDOWN nullified" not in text
    out["is_safety"] = "SAFETY" in text
    out["is_fumble"] = "FUMBLE" in text.upper()
    out["out_of_bounds"] = "out of bounds" in tl
    out["no_play"] = "NO PLAY" in text
    # "illegal fair catch signal" names a foul on a returned kick, not a catch (10 kicks, 2013-26)
    out["fair_catch"] = "fair catch" in tl.replace("fair catch signal", "")
    if "TURNOVER ON DOWNS" in text:
        out["is_turnover"], out["turnover_type"] = True, "downs"
    elif "INTERCEPT" in text.upper():
        out["is_turnover"], out["turnover_type"] = True, "interception"
    elif out["is_fumble"] and "recovered by" in tl:
        out["turnover_type"] = "fumble"  # settled per game once the side codes are known
    out["tackler_1"], out["tackler_2"] = _tacklers(text)
    out.update(_named_actors(text))
    out["end_yard_line"] = _end_yard_line(text)
    pm = _PENALTY_RE.search(text)
    if pm:
        out.update(
            penalty_flag=True,
            penalty_team=pm.group("team"),
            penalty_type=_spaces(pm.group("type")),
            penalty_player=pm.groupdict().get("player"),
            penalty_yards=int(pm.group("yards")),
        )
    else:
        out["penalty_flag"] = "PENALTY" in text


def _kick_return_fields(kind: str, text: str, out: dict) -> None:
    if kind == "kickoff":
        m = _KICKOFF_RE.search(text)
        if m:
            out["kicker"], out["returner"] = (
                m.group("kicker"),
                m.groupdict().get("returner"),
            )
        ky = _KICK_YDS_RE.search(text)
        out["kick_yards"] = int(ky.group(1)) if ky else None
        out["return_yards"] = _return_yards(text)
    elif kind == "punt":
        m = _PUNT_RE.search(text)
        if m:
            out["punter"] = m.group("punter")
            out["returner"] = m.groupdict().get("returner") or m.groupdict().get("fc")
        py = _PUNT_YDS_RE.search(text)
        out["punt_yards"] = int(py.group(1)) if py else None
        out["return_yards"] = _return_yards(text)


def _scoring_attempt_fields(kind: str, text: str, out: dict) -> None:
    if kind == "field_goal":
        m = _FG_RE.search(text)
        if m:
            out["kicker"] = m.group("kicker")
        fg = _FG_DETAIL_RE.search(text)
        if fg:
            out["fg_distance"], out["fg_made"] = (
                int(fg.group(1)),
                fg.group(2).upper() == "GOOD",
            )
    elif kind == "extra_point":
        m = _XP_RE.search(text)
        if m:
            out["kicker"] = m.group("kicker")
    elif kind == "two_point":
        tm = _TWOPT_RE.search(text)
        if tm:
            out["passer" if tm.group("kind").lower() == "pass" else "rusher"] = tm.group("player")


def _scrimmage_fields(kind: str, text: str, out: dict) -> None:
    if kind == "sack":
        out["yards_gained"] = _yards_gained(text)
        m = _SACK_RE.search(text)
        if m:
            out["passer"] = m.group("passer")
    elif kind == "pass":
        # the result is in the text whether or not the passer's name matches _NAME
        # (2019 pages print "First Last", which the "Last,First" pattern cannot)
        complete = "pass complete" in text.lower()
        out["pass_complete"] = complete
        out["yards_gained"] = _yards_gained(text) if complete else 0
        m = _PASS_RE.search(text)
        if m:
            out["passer"] = m.group("passer")
            out["receiver"] = m.groupdict().get("receiver")
            out["pass_depth"] = (m.groupdict().get("depth") or "").lower() or None
            out["pass_direction"] = (m.groupdict().get("dir") or "").lower() or None
    elif kind == "kneel":
        out["yards_gained"] = _yards_gained(text)
        m = _KNEEL_RE.search(text)
        if m:
            out["rusher"] = m.group("rusher")
    elif kind == "rush":
        out["yards_gained"] = _credited_run(text, _yards_gained(text))
        m = _RUSH_RE.search(text)
        if m:
            out["rusher"] = m.group("rusher")
            out["run_direction"] = (m.groupdict().get("dir") or "").lower() or None


def _return_yards(text: str) -> int | None:
    """Return distance, including signed old-format and explicit new-format losses."""
    match = _RET_YDS_RE.search(text)
    if match is None:
        return None
    return -int(match.group(2)) if match.group(2) else int(match.group(1))


def _decompose_play_text(text: str) -> dict:
    out: dict = dict.fromkeys(_DECOMP_KEYS)
    text, kind = _recognize_play(_play_body(text, out))
    if kind in _MARKER_TYPES:
        out["play_type"] = kind
        return out

    _common_play_fields(text, out)
    out["play_type"] = kind or ("penalty" if out["penalty_flag"] else "unknown")
    if kind in ("kickoff", "punt"):
        _kick_return_fields(kind, text, out)
    elif kind in ("field_goal", "extra_point", "two_point"):
        _scoring_attempt_fields(kind, text, out)
    elif kind is not None:
        _scrimmage_fields(kind, text, out)
    for k in ("passer", "rusher", "receiver", "kicker", "punter", "returner", "penalty_player"):
        out[k] = _clean_name(out[k])
    return out


# base structural columns, then decomposed fields, then raw play_text, then the play-text flags.
PBP_SCHEMA: dict[str, pl.DataType] = {
    "contest_id": pl.Utf8,
    "drive_number": pl.Int64,
    "play_number": pl.Int64,
    "offense": pl.Utf8,
    "drive_result": pl.Utf8,
    "drive_scored": pl.Boolean,
    "down": pl.Int64,
    "distance": pl.Int64,
    "yard_line": pl.Utf8,
    "yard_line_side": pl.Utf8,
    "yard_line_number": pl.Int64,
    "play_type": pl.Utf8,
    "clock": pl.Utf8,
    "yards_gained": pl.Int64,
    "formation": pl.Utf8,
    "passer": pl.Utf8,
    "rusher": pl.Utf8,
    "receiver": pl.Utf8,
    "kicker": pl.Utf8,
    "punter": pl.Utf8,
    "returner": pl.Utf8,
    "run_direction": pl.Utf8,
    # Derived post-parse (NCAA text does NOT label scrambles): a rush by a player
    # who also throws passes in the game = a QB run (conflates designed keepers +
    # true scrambles). Null on non-rush plays.
    "qb_scramble": pl.Boolean,
    "pass_complete": pl.Boolean,
    "pass_depth": pl.Utf8,
    "pass_direction": pl.Utf8,
    "tackler_1": pl.Utf8,
    "tackler_2": pl.Utf8,
    "hurrier_1": pl.Utf8,
    "hurrier_2": pl.Utf8,
    "broken_up_by": pl.Utf8,
    "forced_by": pl.Utf8,
    "fumble_recovered_by": pl.Utf8,
    "fumble_recovery_team": pl.Utf8,
    "holder": pl.Utf8,
    "long_snapper": pl.Utf8,
    "kick_yards": pl.Int64,
    "return_yards": pl.Int64,
    "punt_yards": pl.Int64,
    "fg_distance": pl.Int64,
    "fg_made": pl.Boolean,
    "is_first_down": pl.Boolean,
    "is_touchdown": pl.Boolean,
    "is_safety": pl.Boolean,
    "is_fumble": pl.Boolean,
    "is_turnover": pl.Boolean,
    "turnover_type": pl.Utf8,
    "out_of_bounds": pl.Boolean,
    "no_play": pl.Boolean,
    "fair_catch": pl.Boolean,
    "penalty_flag": pl.Boolean,
    "penalty_team": pl.Utf8,
    "penalty_type": pl.Utf8,
    "penalty_player": pl.Utf8,
    "penalty_yards": pl.Int64,
    "end_yard_line": pl.Utf8,
    "play_text": pl.Utf8,
    # the play-text flags (cfb_ncaa_text_flags), after the raw text
    "air_yards": pl.Int64,
    "pass_breakup": pl.Int8,
    "qb_hurry": pl.Int8,
    "kickoff_onside": pl.Int8,
    "touchback": pl.Int8,
    "muffed": pl.Int8,
    "muffed_player_name": pl.Utf8,
    "kick_blocked": pl.Int8,
    "kick_block_player_name": pl.Utf8,
    "penalty_declined": pl.Int8,
    "penalty_offset": pl.Int8,
    "replay_or_challenge": pl.Int8,
    "replay_or_challenge_result": pl.Utf8,
    "timeout_team": pl.Utf8,
    "qb_spike": pl.Int8,
    "targeting": pl.Int8,
    "lateral": pl.Int8,
}


def _settle_recoveries(rows: list[dict], own: dict[str, str]) -> None:
    """Name who recovered each fumble, and call it a turnover only when the OTHER team did.

    The last "recovered by <code>" names the team (matched to ``own``, the game's side codes per team); a code
    they cannot place falls back to the drive structure (an own recovery keeps the drive alive), except on a
    touchdown, where the scorer is settled downstream.
    """
    team_of = {v: k for k, v in own.items()}
    for i, r in enumerate(rows):
        ruling = _REVIEW_RE.split(r["play_text"] or "", 1)[0]
        recov = _RECOVERED_BY_RE.findall(ruling)
        code = _match_code(recov[-1], list(team_of)) if recov else None
        if r["is_fumble"] and recov:
            who = list(_RECOVERER_RE.finditer(ruling))
            # the last recovery holds; one whose player cannot be read leaves the name null, not an earlier one's
            r["fumble_recovered_by"] = _clean_name(who[-1]["player"]) if who and who[-1]["code"] == recov[-1] else None
            r["fumble_recovery_team"] = team_of[code] if code is not None else None
        if r["turnover_type"] != "fumble":
            continue
        if code is not None:
            turnover = team_of[code] != r["offense"]
        elif r["is_touchdown"]:
            continue
        else:
            nxt = rows[i + 1] if i + 1 < len(rows) else None
            turnover = nxt is not None and nxt["drive_number"] != r["drive_number"] and nxt["offense"] != r["offense"]
        r["is_turnover"] = turnover
        r["turnover_type"] = "fumble" if turnover else None


def _drive_play_rows(child: Tag, drive: dict, cid: str | None) -> list[dict]:
    """Read one NCAA play list. Number only rows carrying both field position and text."""
    rows = []
    play_number = 0
    for play in child.find_all("div", recursive=False):
        spans = play.find_all("span")
        if len(spans) < 2:
            continue
        ddm = _DD_RE.match(_spaces(spans[0].get_text(" ", strip=True)))
        play_number += 1
        dist = ddm.group("distance") if ddm else None
        yl = ddm.group("yard_line") if ddm else None
        play_text = _spaces(spans[1].get_text(" ", strip=True))
        row = {
            "contest_id": cid,
            "drive_number": drive.get("drive_number"),
            "play_number": play_number,
            "offense": drive.get("offense"),
            "drive_result": drive.get("drive_result"),
            "drive_scored": drive.get("drive_scored"),
            "down": _DOWN.get(ddm.group("down").lower()) if ddm else None,
            "distance": int(dist) if dist and dist.isdigit() else None,
            "yard_line": yl,
            "play_text": play_text,
        }
        row.update(_decompose_play_text(play_text))
        rows.append(row)
    return rows


def parse_cfb_ncaa_pbp(
    html: str,
    contest_id: str | int | None = None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse a stats.ncaa.org college-football ``play_by_play`` page into a tidy frame.

    One row per play, cfbfastR-style: drive context (``drive_number``/``offense``/
    ``drive_result``/``drive_scored``), down/distance/yard-line, a classified
    ``play_type``, extracted players/directions/yards/kick-FG details, and a set of
    boolean flags (first-down, touchdown, safety, fumble, turnover, penalty, ...),
    with the raw ``play_text`` retained for anything not yet lifted into a column.

    ``qb_scramble`` is derived frame-wide: NCAA official text does not label
    scrambles, so a rush by a player who also passes in the same game is flagged as
    a QB run.

    After ``play_text`` come 17 play-text flags (``cfb_ncaa_text_flags``): air yards, pass breakups, QB
    hurries, kick events, declined / offsetting fouls, reviews, timeouts, spikes, targeting and
    laterals. The older text (every game before 2020, most 2020 games and
    some through 2024) writes no breakup, spike or review, so those three are null there, not 0.

    Args:
        html: Raw HTML of the ``/contests/{id}/play_by_play`` page (as returned by
            :meth:`sportsdataverse.mbb.mbb_ncaa_fetch.NcaaFetcher.fetch_game_pbp`).
        contest_id: Optional stats.ncaa.org contest id, written to every row's
            ``contest_id`` column. Coerced to ``str``.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of ``polars``.

    Returns:
        A ``polars.DataFrame`` (or ``pandas.DataFrame`` when ``return_as_pandas``)
        with one row per play. Empty/unparseable input returns a **zero-row frame
        carrying the documented schema**, so callers can chain without null-checks.

    Example:
        Quick start::

            from sportsdataverse.cfb import parse_cfb_ncaa_pbp
            df = parse_cfb_ncaa_pbp(open("contest_5362535.html").read(), contest_id=5362535)
            print(df.shape)

        Inspect scoring plays::

            df.filter(pl.col("is_touchdown") == True).select("offense", "play_text")

        See Also:
            * `cfbfastR`_ -- ESPN-sourced college-football pbp (R)

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    soup = BeautifulSoup(html or "", "html.parser")
    rows: list[dict] = []
    drive_number = 0
    cid = str(contest_id) if contest_id is not None else None
    start_tokens: list[str] = []

    for container in soup.select("div.drives"):
        drive: dict = {}
        for child in container.find_all(["h5", "div"], recursive=False):
            classes = child.get("class") or []
            if not ("scoring_play" in classes or "non_scoring_play" in classes):
                continue
            if child.name == "h5":
                drive_number += 1
                m = _DRIVE_RE.match(_spaces(child.get_text(" ", strip=True)))
                if m:
                    start_tokens.append(m.group("start_yard_line"))
                drive = {
                    "drive_number": drive_number,
                    "offense": m.group("team") if m else None,
                    "drive_result": m.group("result") if m else None,
                    "drive_scored": "scoring_play" in classes,
                }
            elif child.select_one(".headerRight") is None:
                # play-list div (the header-body div has .headerRight; skip it)
                rows.extend(_drive_play_rows(child, drive, cid))

    _split_by_known_names(rows)
    _name_the_breakups(rows)
    # split every token against the game's own side codes (drive headers + down/distance)
    codes = _side_codes(start_tokens + [r["yard_line"] for r in rows if r["yard_line"]])
    for r in rows:
        side, num = _split_yard_line(r["yard_line"], codes) or (None, None)
        r["yard_line_side"], r["yard_line_number"] = side, num
    own = _own_side_codes(rows)
    _settle_recoveries(rows, own)
    df = _frame_columns(
        pl.DataFrame(rows, schema=PBP_SCHEMA) if rows else pl.DataFrame(schema=PBP_SCHEMA), rows, codes, own
    )
    return _as_pandas(df) if return_as_pandas else df


def _frame_columns(df: pl.DataFrame, rows: list[dict], codes: list[str], own: dict[str, str]) -> pl.DataFrame:
    """The columns read off the whole game: ``qb_scramble`` and the play-text flags (``cfb_ncaa_text_flags``)."""
    if df.height:
        # qb_scramble = a rush by a player who also passes in this game (QB run).
        # Frame-level derivation because NCAA text does not label scrambles.
        qbs = df.filter(pl.col("passer").is_not_null()).get_column("passer").unique().to_list()
        df = df.with_columns(
            pl.when(pl.col("play_type") == "rush")
            .then(pl.col("rusher").is_in(qbs))
            .otherwise(None)
            .alias("qb_scramble")
        )
    # what the text says beyond the columns (PBU, hurries, air yards, review, kick crew, ...)
    return add_ncaa_text_flags(df, rows=rows, codes=codes, own=own)


# --- drive titles (running-score checkpoints) -----------------------------

DRIVE_TITLES_SCHEMA: dict[str, pl.DataType] = {
    "contest_id": pl.Utf8,
    "drive_number": pl.Int64,
    "team": pl.Utf8,
    "result": pl.Utf8,
    "start_clock": pl.Utf8,
    "start_yard_line": pl.Utf8,
    "n_plays": pl.Int64,
    "yards": pl.Int64,
    "top": pl.Utf8,
    "score_away": pl.Int64,
    "score_home": pl.Int64,
}


def parse_cfb_ncaa_drive_titles(
    html: str,
    contest_id: str | int | None = None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse the drive ``h5`` titles of a ``play_by_play`` page -> one row per drive.

    Each drive header on the stats.ncaa.org pbp page reads
    ``"{team} {RESULT} {clock},{yardline}, {n} plays, {yards} yards, {top} {away} - {home}"``.
    This lifts it into a frame of per-drive team/result/start/length plus the
    game score **after** the drive (``score_away`` / ``score_home``) -- an
    authoritative running-score checkpoint a play-level score can snap to.

    The ``RESULT`` token is optional on some pages and side codes can be mixed
    case (``Ric25``, ``W&M25``); both variants parse. A title that still does not
    match yields a row with only ``drive_number`` populated, so drive numbering
    stays aligned with :func:`parse_cfb_ncaa_pbp`.

    Args:
        html: Raw HTML of the ``/contests/{id}/play_by_play`` page.
        contest_id: Optional stats.ncaa.org contest id, written to every row's
            ``contest_id`` column. Coerced to ``str``.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of ``polars``.

    Returns:
        A ``polars.DataFrame`` (or ``pandas.DataFrame`` when ``return_as_pandas``)
        with one row per drive. Empty/unparseable input returns a **zero-row frame
        carrying the documented schema**.

    Example:
        Quick start::

            from sportsdataverse.cfb import parse_cfb_ncaa_drive_titles
            df = parse_cfb_ncaa_drive_titles(open("contest_6386335.html").read(), contest_id=6386335)
            print(df.shape)

        Running-score checkpoints::

            df.select("drive_number", "team", "result", "score_away", "score_home")

        See Also:
            * `cfbfastR`_ -- ESPN-sourced college-football drives (R)

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    soup = BeautifulSoup(html or "", "html.parser")
    cid = str(contest_id) if contest_id is not None else None
    rows: list[dict] = []
    n = 0
    for container in soup.select("div.drives"):
        for h5 in container.find_all("h5", recursive=False):
            classes = h5.get("class") or []
            if not ("scoring_play" in classes or "non_scoring_play" in classes):
                continue
            n += 1
            m = _DRIVE_RE.match(_spaces(h5.get_text(" ", strip=True)))
            g = m.groupdict() if m else {}
            rows.append(
                {
                    "contest_id": cid,
                    "drive_number": n,
                    "team": g.get("team"),
                    "result": g.get("result"),
                    "start_clock": g.get("start_clock"),
                    "start_yard_line": g.get("start_yard_line"),
                    "n_plays": int(g["n_plays"]) if m else None,
                    "yards": int(g["yards"]) if m else None,
                    "top": g.get("top"),
                    "score_away": int(g["score_away"]) if m else None,
                    "score_home": int(g["score_home"]) if m else None,
                }
            )
    df = pl.DataFrame(rows, schema=DRIVE_TITLES_SCHEMA) if rows else pl.DataFrame(schema=DRIVE_TITLES_SCHEMA)
    return _as_pandas(df) if return_as_pandas else df
