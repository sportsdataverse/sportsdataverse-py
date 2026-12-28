"""CBS NAPI NFL rows -> an ESPN-summary-shaped dict ``NFLPlayProcess`` consumes unchanged.

CBS's NFL feed is ``genius.feed.football.nfl`` -- the NFL's own GSIS feed via Genius Sports
-- so this adapter owns only the re-skin, exactly as the Shield one does:

* the play id is ``{espn_event_id}{cbs play id}``, because a CBS play ``id`` **is** the GSIS
  ``playId``; the drive id is ``{espn_event_id}{cbs drive_id}`` (both 1..N, like ESPN's);
* possession comes from the **drive** (:func:`_drive_teams`: the drives resource, else a
  per-drive majority vote of the rows), with the kickoff row credited to the kicking team --
  the row's own ``team_in_possession`` is the *post-play* team in 2019-2025 and only survives
  as the fallback and as the per-subplay settle team;
* field position is **not** a single flip rule: CBS's own ``yards_to_endzone`` frame moves
  per row, per game and per era, so a kickoff reads its spot out of the GSIS text
  (:func:`_kickoff_to_endzone`), a sack likewise (:func:`_sack_to_endzone`, because CBS
  states the spot the sack *ended* at), and a punt or a turnover picks whichever of ``x`` /
  ``100 - x`` continues its own drive (:func:`_choose_frame`);
* the PAT is its own CBS row and is folded into its touchdown, ESPN's shape;
* CBS emits **no admin rows at all** -- no timeout, no two-minute warning, no end of period
  -- so they are synthesized here from the per-play ``*_timeouts_remaining`` counters and
  the quarter boundaries. Without them the processor charges no timeout all game (an EP / WP
  / 4th-down input) and the lagged end clock is wrong at every period break.

Documented divergences from a real ESPN summary (measured; see ``s2-cbs-nfl/FINDINGS.md``):

* **No air yards, no YAC**: CBS has no such field, so ``air_yards`` / ``yards_after_catch`` /
  ``cp`` / ``cpoe`` are null and ``exp_qbr`` shifts. Declared in the contract's
  ``KNOWN_LOSSY[("nfl", "cbs")]``.
* **No formation prefix**: CBS strips ``(Shotgun)`` / ``(No Huddle)`` from the GSIS text, so
  ``shotgun`` and ``no_huddle`` degrade to whatever the rest of the text implies.
* **No ESPN athlete ids**: ``boxscore`` is empty (CBS's per-play player ids are CBS/STATS
  ids), so ``__attach_player_ids`` fills nothing. The *play* id still joins Shield and
  nflverse for free.
* **Weeks 1 to 5 of 2021 came from another vendor**: 13-digit play ids, which overflowed the
  joined id and stopped the parse, and Fox's sentences instead of the league's. The rows are
  numbered in order (a note says so, and they join nothing by id) and their text goes through
  :mod:`sportsdataverse.nfl.vendor_wording`.
* **A row can carry no drive** (``drive_id`` 0; most of them in 2020): it is read from the row alone, a
  kickoff by the club its sentence says kicked it and an interception by the club that threw it.
* **Play ids only join ESPN's from 2019**: CBS play ids are sequential ``2, 3, 4 ...`` before
  about 2019-01-01 rather than GSIS playIds. The ids stay stable and unique either way -- a
  pre-2019 game just gets a note saying they will not join an ESPN-sourced frame, and the
  parity harness pairs it on :data:`...parity.STATE_KEY` instead.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from sportsdataverse._codegen_runtime import _id_text
from sportsdataverse.football.cbs_common import (
    _admin_row,
    _fetch_cbs_game,
    _int,
    _napi_list,
    _norm_text,
    _register_cbs,
    _status,
    _subplay_body,
    _type_object,
)
from sportsdataverse.football.drive_start import _drive_start_yard_line
from sportsdataverse.nfl.cbs_pbp.subplays import (
    _DEFENSIVE_TRY_RE,
    _INTERCEPTION_SUBPLAYS,
    _NO_PLAY_RE,
    _SACKED_RE,
    _espn_type_id,
    _fouling_club,
    _point_after,
    _stat_yardage,
    _subplays,
    _told_types,
)
from sportsdataverse.nfl.shield_pbp.to_espn_summary import (
    ESPN_PLAY_TYPES,
    _ESPN_TEAMS,
    _clock,
    _down_distance_text,
    _drive_result,
    _quarter_end_type_id,
)
from sportsdataverse.nfl.vendor_wording import _reword_summary

#: CBS team id -> ``(ESPN franchise id, ESPN abbreviation, location, mascot)``.
#: From NAPI ``season/teams`` for league 59 (the 32 clubs; CBS also lists AFC / NFC / HOF /
#: DRF placeholders, which never play a game). Static on purpose: it saves a request on the
#: request path and it is the same 32 rows every season.
# ponytail: a relocation keeps the CBS team id, so only the location/mascot would ever age;
# if that matters, fill the id map's TEAM_SCHEMA ``cbs_team_id`` column instead of growing this.
CBS_TEAMS: Dict[str, Tuple[str, str, str, str]] = {
    "404": ("22", "ARI", "Arizona", "Cardinals"),
    "405": ("1", "ATL", "Atlanta", "Falcons"),
    "406": ("33", "BAL", "Baltimore", "Ravens"),
    "407": ("2", "BUF", "Buffalo", "Bills"),
    "408": ("29", "CAR", "Carolina", "Panthers"),
    "409": ("3", "CHI", "Chicago", "Bears"),
    "410": ("4", "CIN", "Cincinnati", "Bengals"),
    "411": ("6", "DAL", "Dallas", "Cowboys"),
    "412": ("7", "DEN", "Denver", "Broncos"),
    "413": ("8", "DET", "Detroit", "Lions"),
    "414": ("9", "GB", "Green Bay", "Packers"),
    "415": ("11", "IND", "Indianapolis", "Colts"),
    "416": ("30", "JAX", "Jacksonville", "Jaguars"),
    "417": ("12", "KC", "Kansas City", "Chiefs"),
    "418": ("15", "MIA", "Miami", "Dolphins"),
    "419": ("16", "MIN", "Minnesota", "Vikings"),
    "420": ("17", "NE", "New England", "Patriots"),
    "421": ("18", "NO", "New Orleans", "Saints"),
    "422": ("19", "NYG", "New York", "Giants"),
    "423": ("20", "NYJ", "New York", "Jets"),
    "424": ("13", "LV", "Las Vegas", "Raiders"),
    "425": ("21", "PHI", "Philadelphia", "Eagles"),
    "426": ("23", "PIT", "Pittsburgh", "Steelers"),
    "427": ("14", "LAR", "Los Angeles", "Rams"),
    "428": ("24", "LAC", "Los Angeles", "Chargers"),
    "429": ("25", "SF", "San Francisco", "49ers"),
    "430": ("26", "SEA", "Seattle", "Seahawks"),
    "431": ("27", "TB", "Tampa Bay", "Buccaneers"),
    "432": ("10", "TEN", "Tennessee", "Titans"),
    "433": ("28", "WSH", "Washington", "Commanders"),
    "434": ("5", "CLE", "Cleveland", "Browns"),
    "247415": ("34", "HOU", "Houston", "Texans"),
}

#: CBS club codes inside the play text that ESPN spells differently. ESPN's NFL text carries
#: the legacy GSIS codes (``CLV``, ``ARZ``) which ``nfl_pbp._NFL_TEXT_TEAM_ALIASES`` already
#: folds (``JAC`` and ``WAS`` too; they stay here so the text itself reads as ESPN's does).
#: "LARC" is the Chargers' GSIS code in 2020-22 (52 / 90 / 32 CBS foul clauses), which the 2-3 letter foul rules miss.
_TEXT_ABBR_FIXES = {"JAC": "JAX", "WAS": "WSH", "LARC": "LAC"}
#: A GSIS name: "S.Williams", "E.McNeil-Warren", "Tr. Smith" (2018-19), a particle surname ("A.St. Brown",
#: "R.Van Demark", "R.Jean Francois", "L.Vander Esch") and a suffix ("C.Leno Jr", "W.Jackson III", 2018-21).
_GSIS_NAME = (
    r"[A-Z][\w']*\. ?(?:(?:Van|St\.|De|Le|La|Du|Da|Di|Del|Mac|Mc|Jean|Vander) )?[A-Z][\w'\-]*"
    r"(?: (?:Jr|Sr|II|III|IV|V)\.?)?"
)
#: CBS prints ESPN's "PENALTY on CLE-E.Name, Offensive Holding, 10 yards, enforced at ..." without its commas: bare
#: ("... CLE-E.Name Offensive Holding 10 yards enforced at ..."), with dashes ("... BUF-B.Chubb - Roughing the Passer
#: - 15 yards - enforced at ..."), 2021's "... 10 yards accepted." and 2018-19's "Penalty on JAX J.Name False start
#: 5 yards enforced" (2,472 of 2,521 2026 clauses). The processor reads the foul's type, and its first-down /
#: enforcement rules read the foul, between the commas. Only an enforced foul is rewritten: a declined or offsetting
#: one has no type on ESPN either.
_CBS_FOUL_RE = re.compile(
    rf"(?:PENALTY|Penalty|Team penalty) on (?P<team>[A-Z]{{2,4}})(?:-(?P=team)|[- ](?P<name>{_GSIS_NAME}))?(?: - | )"
    r"(?P<type>[A-Z0-9][^,.]*?)(?: - | )(?P<yards>\d{1,2} yards?)(?: - | )(?:enforced|accepted)"
)
#: The words nflverse leaves lowercase inside a foul's name ("Illegal Use of Hands", "Illegal Block in the Back").
_FOUL_SMALL_WORDS = frozenset({"a", "an", "and", "at", "by", "for", "in", "of", "on", "or", "the", "to", "with"})


#: 2018-19 CBS labels that name one ESPN foul under another spelling (nflverse's 2018-19 names; the processor's
#: penalty_detail reads "horse collar tackle").
_CBS_FOUL_NAMES = {
    "Facemasking": "Face Mask",
    "Running Into Kicker": "Running Into the Kicker",
    "Illegal Block in the Back": "Illegal Block Above the Waist",
    "Horse Collar": "Horse Collar Tackle",
}


def _foul_title(foul: str) -> str:
    """2018-19's sentence-case foul ("Illegal use of hands") in ESPN's title case ("Illegal Use of Hands").

    Only a word's first letter is raised, so a type already in title case is left as it is ("Offensive 12 On-field").
    """
    words = foul.split(" ")
    title = " ".join(w if i and w in _FOUL_SMALL_WORDS else w[:1].upper() + w[1:] for i, w in enumerate(words))
    return _CBS_FOUL_NAMES.get(title, title)


def _gsis_penalty_commas(text: str) -> str:
    """CBS's comma-less foul clause in ESPN's punctuation (see ``_CBS_FOUL_RE``)."""

    def fix(m: re.Match) -> str:
        # a team foul (2021's "DAL-DAL") is ESPN's "PENALTY on DAL,"; 2018-19's "JAX J.Name" is "JAX-J.Name"
        who = f"{m.group('team')}-{m.group('name')}" if m.group("name") else m.group("team")
        # 2021 also names the side ("Personal Foul / Defense"), which ESPN's type does not
        foul = _foul_title(re.sub(r" / (?:Offense|Defense)$", "", m.group("type")))
        return f"PENALTY on {who}, {foul}, {m.group('yards')}, enforced"

    return _CBS_FOUL_RE.sub(fix, text)


#: An unresolved jersey placeholder in provisional live text (``"[14] kneels to JAC 27"``).
#: Left in the text on purpose -- no name pattern can match it, so the name column is null,
#: which is the truth until CBS re-sends the play with the name resolved.
_PLACEHOLDER_RE = re.compile(r"\[\d{1,3}\]")

#: CBS ``score_type`` -> (points, ESPN ``scoringType``).
_SCORING = {
    "Touchdown": (6, {"name": "touchdown", "displayName": "Touchdown", "abbreviation": "TD"}),
    "FieldGoal": (3, {"name": "field-goal", "displayName": "Field Goal", "abbreviation": "FG"}),
    "Safety": (2, {"name": "safety", "displayName": "Safety", "abbreviation": "SF"}),
}

#: ESPN ``type.text`` values that are clock stoppages rather than snaps (``nfl.model_vars``).
_CLOCK_STOPPAGE = frozenset(
    {"Timeout", "Official Timeout", "Two-minute warning", "End Period", "End of Half", "End of Game"}
)


#: Subplay types that are a point-after try, not a play of their own (ESPN folds them).
_PAT_SUBPLAYS = frozenset({"PointAfterTouchdown", "MissedPointAfterTouchdown"})
#: A two-point try is a point-after row too, but CBS types it as the ``CompletePass`` or ``Rush``
#: it was run as (even when the pass fell incomplete), so only the text says so.
_TWO_POINT_TRY_RE = re.compile(r"(?i)^\s*(?:\([^)]*formation\)\s*)?TWO-POINT CONVERSION ATTEMPT\b")
#: The first ruling on a try, up to the replay that overturned it, where the whole try is stated again (401326383).
_OVERTURNED_TRY_RE = re.compile(
    r"\b(?i:the play was overturned)\.\s*"
    r"(?=(?i:TWO-POINT CONVERSION ATTEMPT\b.*\bATTEMPT (?:SUCCEEDS|FAILS))|[A-Z][\w.'\- ]* extra point is\b)"
)
#: A kicked try, whatever CBS files it as: one the defense ran back is a ``Penalty`` row (4011280673713).
_KICKED_TRY_RE = re.compile(r"^\s*[A-Z][\w.'\- ]* extra point is\b")

#: The processor reads ``{espn_event_id}{play id}`` as a 64-bit integer, so 18 digits always fit.
_MAX_PLAY_ID_DIGITS = 18

#: Play numbers made up here start above every GSIS play id (the highest on file is 5899), so a made-up
#: id never equals the id ESPN gives a different play of the same game.
_MADE_UP_PLAY_IDS_FROM = 100_000

#: Before this season an interception's row names the club that caught the ball.
_PASSER_NAMED_FROM = 2022

_TOUCHDOWN_RE = re.compile(r"(?i)\bTOUCHDOWN\b")
_TURNOVER_OR_FLAG_RE = re.compile(r"(?i)\b(?:INTERCEPTED|FUMBLES?|PENALTY|MUFFS?|SAFETY)\b")
_SAFETY_RE = re.compile(r"(?i)\bSAFETY\b")
_KICK_SPOT_RE = re.compile(r"\b(?:kicks|punts)\b[^.]*?\bfrom\s+([A-Z]{2,3})\s+\d{1,2}")


_WIPED_OUT_RE = re.compile(r"\bPENALTY on\b(?:(?!extra point|TWO-POINT|SAFETY).)*\bNo Play\b\W*$", re.S)
#: A strip sack run in, told without the club that ran it.
_STRIP_TD_RE = re.compile(r"\bsacked\b.*\bFUMBLES \([^)]*\)\. \S+(?: \S+)? runs \d+ yards? for a touchdown", re.S)
_END_ZONE_FOUL_RE = re.compile(
    r"PENALTY on (?P<club>[A-Z]{2,3})\b(?:(?!PENALTY).)*\benforced in End Zone[ ,.-]*SAFETY\b(?!.*(?:No Play|REVERSED))",
    re.S,
)


def _score_type(play: Mapping[str, Any], types: Sequence[str], text: str) -> Optional[str]:
    """CBS's ``score_type``, or the same label derived from the subplays and the GSIS text.

    ``score_type`` is a **2026-only** key: across the 36-game evidence capture it is present on
    486 of 5,940 plays, all of them 2026. Read literally, every 2019-2025 game scores 0-0 and
    every EP / WP / score-differential column is wrong from the first touchdown on. The text
    is the era-stable signal -- GSIS writes ``TOUCHDOWN`` and ``SAFETY`` in capitals -- and
    ``score_on_play`` gates it, so a nullified touchdown never counts.
    """
    stated = play.get("score_type")
    if stated:
        return str(stated)
    if play.get("score_on_play") != "Yes":
        # intentional grounding in the end zone is a safety CBS doesn't mark as a score (4012201662897)
        return "Safety" if _END_ZONE_FOUL_RE.search(text) else None
    if _WIPED_OUT_RE.search(text):
        return None  # marked a score though the flag took it back (401326388101280)
    first = types[0] if types else ""
    if first in _PAT_SUBPLAYS:
        return "PointAfterTouchdown"
    if _SAFETY_RE.search(text):
        return "Safety"
    if _TOUCHDOWN_RE.search(text):
        return "Touchdown"
    if first == "FieldGoal":
        return "FieldGoal"
    return None


def _receiver_framed(plays: Sequence[Mapping[str, Any]]) -> bool:
    """True when this game states field position from the **receiving** team's side on kicks.

    CBS changed convention: through 2025 a kickoff row's ``side`` names the kicking team (the
    same club the GSIS text says the ball was kicked *from*), and from 2026 it names the
    receiving team, with ``yards_to_endzone`` flipped to match. Hard-coding either one puts
    every kick, punt and turnover 100 - x yards out of place in the other era, so the game
    votes on itself: the text's ``kicks/punts ... from {ABBR} {yd}`` is the oracle, and the
    majority of a game's own kick rows decides. A game with no parsable kick row is treated as
    not flipped, which is the convention of every season measured except 2026.
    """
    agree = disagree = 0
    for play in plays:
        subplays = (play.get("subplays") or {}).get("subplay") or []
        types = [str(s.get("type") or "") for s in subplays]
        if not types or types[0] not in ("Kickoff", "Punt"):
            continue
        match = _KICK_SPOT_RE.search(str(play.get("description") or ""))
        if not match:
            continue
        if str(play.get("side") or "") == match.group(1):
            agree += 1
        else:
            disagree += 1
    return disagree > agree


#: The kickoff spot as GSIS writes it: ``"C.Little kicks 62 yards from JAC 35 to CLE 3."``
_RECOVERED_BY_RE = re.compile(r"(?i:recovered by) ([A-Z]{2,3})-")
_KICKOFF_FROM_RE = re.compile(r"\bkicks\b[^.]*?\bfrom\s+([A-Z]{2,3})\s+(\d{1,2})")

#: Club codes a GSIS play description may use for one ESPN franchise: CBS's own spellings
#: plus the gamebook legacy codes (``CLV``, ``ARZ``, ``BLT``, ``HST``, ``LA``).
_TEXT_ABBRS: Dict[str, frozenset] = {
    "5": frozenset({"CLE", "CLV"}),
    "33": frozenset({"BAL", "BLT"}),
    "22": frozenset({"ARI", "ARZ"}),
    "34": frozenset({"HOU", "HST"}),
    "14": frozenset({"LAR", "LA", "STL"}),
    "13": frozenset({"LV", "OAK"}),
    "24": frozenset({"LAC", "SD"}),
    "28": frozenset({"WAS", "WSH"}),
    "30": frozenset({"JAX", "JAC"}),
}


def _text_abbrs(espn_team_id: str, abbr: str) -> frozenset:
    return _TEXT_ABBRS.get(str(espn_team_id), frozenset({abbr}))


def _kickoff_to_endzone(text: str, kicker_abbrs: frozenset) -> Optional[int]:
    """Yards to the end zone for the **kicking** team, read off the GSIS kickoff text.

    CBS's own field position is not trustworthy on a kick: the same 2026 week measured
    ``yards_to_endzone`` for the kicking team on one game (65 from its own 35) and for the
    receiving team on another (35), with ``side``/``yardline`` flipping with it -- so a
    per-game or per-era rule is wrong on the other half. The GSIS text states the spot
    unambiguously and in every era, so a kickoff reads it instead of guessing.
    """
    if re.search(r"\bkicks\b[^.]*?\bfrom 50\b", text or ""):
        return 50
    match = _KICKOFF_FROM_RE.search(text or "")
    if not match:
        return None
    yards = int(match.group(2))
    return 100 - yards if match.group(1) in kicker_abbrs else yards


#: The sack spot as GSIS writes it: ``"R.Wilson sacked at NYG 14 for -9 yards"`` (``ob`` on an
#: out-of-bounds sack, ``no gain`` instead of ``0 yards``). The club code is the side of the
#: field the ball ENDED on, and the yardage is signed from the offense.
_SACK_SPOT_RE = re.compile(r"(?i)\bsacked\b(?:\s+ob)?\s+at\s+([A-Z]{2,3})\s+(\d{1,2})\s+for\s+(-?\d+|no gain)")


def _sack_to_endzone(text: str, offense_abbrs: frozenset) -> Optional[int]:
    """Pre-snap yards to the end zone on a sack, read off the GSIS text.

    CBS's own ``yards_to_endzone`` on a sack row is the spot the play **ended** at, and from
    2024 it is stated in the defense's frame as well -- measured over the 26-game capture, 24
    sack rows (15 of 16 in 2025, 8 of 30 in 2024) land 3-63 yards out of place, worth up to
    7.5 EPA on the sack and the same again on the play before it, whose end state is the
    sack's start. ``_choose_frame`` cannot repair it: the drive's own continuity picks the
    side but not the yardage. The text states both, in every era, so it is read instead:
    the ball ended at ``ABBR NN`` and the offense lost ``X``, so it was snapped ``X`` closer.
    """
    match = _SACK_SPOT_RE.search(text or "")
    if not match:
        return None
    ended = int(match.group(2))
    to_endzone = (100 - ended) if match.group(1) in offense_abbrs else ended
    gained = 0 if match.group(3).lower() == "no gain" else int(match.group(3))
    return max(min(to_endzone + gained, 100), 0)


#: Where a run or a catch ended and what it gained: "to CHI 34 for 2 yards".
_TOLD_END_RE = re.compile(r"\b(?:to|at) (?:[A-Z]{2,3} )?(\d{1,2}) for (-?[1-9]\d*) yards?\b")


def _with_start_spots(ordered: Sequence[Mapping[str, Any]]) -> Tuple[List[Mapping[str, Any]], bool]:
    """The plays with the spot each was snapped from, and whether CBS stated where they ended instead.

    A few 2018 games state the end: "M.Ryan pass short left to M.Sanu to PHI 10 for 10 yards" has
    ``yards_to_endzone`` 10, and a 10-yard catch from there read as a touchdown. In such a game a
    plain play starts its own gain back from where it ended, and any other play where the one before
    it in the drive ended.
    """
    ended = started = 0
    for play in ordered:
        subplays, text = _subplays(play), str(play.get("description") or "")
        told = _TOLD_END_RE.search(text)
        spot = _int(_subplay_body(subplays[0]).get("yards_to_endzone"), None) if subplays else None
        if told is None or spot is None or re.search(r"FUMBLES|PENALTY|REVERSED|[Ll]ateral|kicks|punts", text):
            continue
        at, gained = int(told[1]), int(told[2])
        ended += spot in (at, 100 - at)
        started += (spot - gained) in (at, 100 - at)
    if ended < 10 or ended < 4 * started:
        return list(ordered), False
    plays: List[Mapping[str, Any]] = []
    left_at: Dict[Tuple[str, str], int] = {}
    for play in ordered:
        subplays = _subplays(play)
        body = _subplay_body(subplays[0]) if subplays else {}
        spot = _int(body.get("yards_to_endzone"), None)
        if spot is None:
            plays.append(play)
            continue
        club = (str(play.get("drive_id") or ""), str(body.get("team_in_possession") or ""))
        kind, start = str(subplays[0].get("type") or ""), left_at.get(club)
        if kind in ("Rush", "CompletePass", "IncompletePass") and len(subplays) == 1:
            start = max(min(spot + (_int(body.get("yards_on_play")) or 0), 99), 1)
        left_at[club] = spot
        if start is None:
            plays.append(play)
            continue
        first = {
            **subplays[0],
            next(k for k, v in subplays[0].items() if v is body): {**body, "yards_to_endzone": start},
        }
        plays.append({**play, "subplays": {"subplay": [first, *subplays[1:]]}})
    return plays, True


def _choose_frame(candidate: int, expected: Optional[int]) -> int:
    """``candidate`` or ``100 - candidate``, whichever continues the drive.

    A punt or a turnover is the same offense's next snap inside its own drive, so its spot
    must be near where the previous play left the ball. CBS flips the spot on some of those
    rows and not others -- inside one season, and inside one game -- so the drive's own
    continuity picks the side rather than an era rule.
    """
    if expected is None:
        return candidate
    return candidate if abs(candidate - expected) <= abs((100 - candidate) - expected) else 100 - candidate


#: A drive's own stated start spot: ``"KC 3"``, ``"DEN 16"``, ``"50"`` at midfield.
_DRIVE_START_RE = re.compile(r"^\s*(?:([A-Z]{2,3})\s+)?(\d{1,2})\s*$")


def _drive_start_spot(starting_yardline: Any, own_abbrs: frozenset) -> Optional[int]:
    """Yards to the end zone at a drive's FIRST snap, read off the drives resource.

    :func:`_choose_frame` has no expectation to vote with on the first play of a drive --
    which is precisely the change-of-possession row whose frame CBS is most likely to state
    backwards, because the drive it belongs to has no earlier play to continue. CBS states
    the answer one resource over: ``drives[].starting_yardline`` is a signed yard line in
    club terms (``"KC 3"``), and it was right on the row this seed was written for -- a punt
    downed at the KC 3, where the play row said ``side DEN / yardline 3 / distance Goal`` and
    the drive chart said ``KC 3``. An unparseable or absent value seeds nothing, which is the
    behavior the adapter had before.
    """
    match = _DRIVE_START_RE.match(str(starting_yardline or ""))
    if not match:
        return None
    yards = int(match.group(2))
    return 100 - yards if match.group(1) and match.group(1) in own_abbrs else yards


def _other_team(cbs_team_id: str, home_cbs_id: str, away_cbs_id: str) -> str:
    """The opposing CBS team id."""
    return away_cbs_id if str(cbs_team_id) == str(home_cbs_id) else home_cbs_id


def _snapping_club(play: Mapping[str, Any], clubs: Sequence[str], season: Optional[int]) -> str:
    """The CBS team id that snapped the ball, from the row alone.

    Through 2021 an interception's row and its subplay both name the club that caught the ball, so the snap
    belongs to the other one; in 2026 the two agree on the club that threw it (326 of 327 and 20 of 20 in the
    sampled games). Only an interception that ended there counts: after a lateral or a fumble the passer's club
    can have the ball back.
    """
    team = str(play.get("team_in_possession") or "")
    settled = [s for s in (play.get("subplays") or {}).get("subplay") or [] if s.get("type") != "Penalty"]
    if (
        settled
        and settled[-1].get("type") in _INTERCEPTION_SUBPLAYS
        and season is not None
        and season < _PASSER_NAMED_FROM
    ):
        if str(_subplay_body(settled[-1]).get("team_in_possession") or "") == team:
            return next((other for other in clubs if other != team), "")
    return team


_SCRIMMAGE_SUBPLAYS = frozenset(
    {"Rush", "CompletePass", "IncompletePass", "Sack", "Punt", "BlockedPunt", "BlockedPuntReturn"}
    | {"FieldGoal", "MissedFieldGoal", "BlockedFieldGoal", "BlockedFieldGoalReturn"}
    | _INTERCEPTION_SUBPLAYS
)

#: Rows that can sit between a touchdown and its try.
_BETWEEN_TRY = _CLOCK_STOPPAGE | {"Penalty"}


def _is_bare_try(play: Mapping[str, Any], types: Sequence[str]) -> bool:
    """A two-point try CBS doesn't call one: a snap on no down, from the 2 ("C.Wentz incomplete. Intended for
    A.Jeffery."). A few games of 2019-20 tell theirs like that."""
    return (
        bool(types)
        and types[0] in ("Rush", "CompletePass", "IncompletePass", "Sack")
        and str(play.get("down")) == "0"
        and _int(play.get("yardline"), None) in (1, 2)
    )


def _drive_teams(
    plays: Sequence[Mapping[str, Any]],
    drives: Optional[Sequence[Mapping[str, Any]]],
    season: Optional[int] = None,
    kicking_club: Callable[[Mapping[str, Any]], str | None] | None = None,
) -> Dict[str, str]:
    """CBS drive id -> the CBS team id that had the ball on that drive.

    The **drive** owns possession, not the play row: CBS's top-level ``team_in_possession`` is
    the snapping team from 2026 but the *post-play* team in 2019-2025, so an interception, a
    lost fumble and a flagged row each credit the wrong club there -- which inverts
    ``pos_team``, ``yardsToEndzone`` and therefore EP / EPA / WP on every one of them. The
    drives resource states it directly; without it (CBS 404s drives for 2018) the drive's own
    plays vote, which is right as long as most of a drive is not a turnover. On a drive of two or three plays the
    kicks settle it: a drive that opens with a kickoff belongs to the club that received it (``kicking_club`` reads
    the kicker's from the text), and a punt's row names the club that punted.
    """
    stated = {str(d.get("id")): str(d.get("team_id")) for d in (drives or []) if d.get("team_id")}
    if stated:
        return stated
    votes: Dict[str, Dict[str, int]] = {}
    # a row with no club names club 0, which is never "the other one"
    clubs = sorted({str(p.get("team_in_possession") or "0") for p in plays} - {"0"})
    for play in plays:
        text = _norm_text(play.get("description"), _TEXT_ABBR_FIXES)
        types = list(_told_types([str(s.get("type") or "") for s in _subplays(play)], text))
        if str(play.get("drive_id") or "0") == "0":
            continue  # CBS numbers a row with no drive 0, and those rows are not one drive between them
        # a kickoff that a flag wiped out is typed as the penalty alone
        kickoff = types[:1] == ["Kickoff"]
        kicked = kicking_club(play) if kicking_club and (kickoff or set(types) == {"Penalty"}) else None
        if kickoff or kicked:
            team = next((club for club in clubs if club != kicked), "") if kicked in clubs else ""
        elif types and types[0] == "Punt":
            team = str(play.get("team_in_possession") or "")
        else:
            # A drive that is only an interception has no other play to outvote it.
            team = _snapping_club(play, clubs, season)
        if team in clubs:
            votes.setdefault(str(play.get("drive_id") or ""), {}).setdefault(team, 0)
            votes[str(play.get("drive_id") or "")][team] += 1
    return {drive: max(counts, key=lambda team: counts[team]) for drive, counts in votes.items() if counts}


def _gave_the_ball_up(types: Sequence[str], down: Any, distance: int | None, gained: Any) -> bool:
    """A missed or blocked field goal, or a fourth-down snap short of the line: the other club has the ball next."""
    if any(kind in {"MissedFieldGoal", "BlockedFieldGoal", "BlockedFieldGoalReturn"} for kind in types):
        return True
    snapped = bool(set(types) - {"Penalty"})
    return snapped and str(down) == "4" and int(gained or 0) < (distance or 0)


def _misfiled_snap(play: Mapping[str, Any], types: Sequence[str], text: str, drive_owner: str) -> Optional[str]:
    """The club that snapped a play CBS filed in the other club's drive, else None.

    CBS leaves the first snaps after some changes of possession in the drive that just ended. The
    row's own ``team_in_possession`` can name the club that had the ball *after* the play, so it is
    believed only where the two are the same: a run or a pass, before fourth down, with no
    penalty, turnover or fumble on it.
    """
    stated = str(play.get("team_in_possession") or "")
    if not stated or stated == drive_owner or not types or set(types) - {"Rush", "CompletePass", "IncompletePass"}:
        return None
    if str(play.get("down")) not in {"1", "2", "3"} or _TURNOVER_OR_FLAG_RE.search(text):
        return None
    return stated


def _competitor(side: str, order: int, espn_team_id: str, cbs_team_id: str, score: Mapping[str, Any]) -> Dict[str, Any]:
    """One ``header.competitions[0].competitors[]`` entry, home first.

    The mascot is never empty and the abbreviation is never invented: both come from
    :data:`CBS_TEAMS`, keyed by CBS's own team id. An empty ``team.name`` makes every Timeout
    row match both clubs, and an invented abbreviation charges none of them.
    """
    _espn, abbreviation, location, mascot = CBS_TEAMS.get(str(cbs_team_id), (espn_team_id, "", "", ""))
    abbreviation = abbreviation or _ESPN_TEAMS.get(str(espn_team_id), ("",))[0]
    _abbr, primary, alternate = _ESPN_TEAMS.get(str(espn_team_id), ("", "000000", "ffffff"))
    quarters = [(score.get("quarter") or {}).get(str(q)) for q in (1, 2, 3, 4)]
    for extra in sorted(k for k in (score.get("quarter") or {}) if (_int(k, 0) or 0) > 4):
        quarters.append((score.get("quarter") or {})[extra])
    return {
        "id": str(espn_team_id),
        "uid": f"s:20~l:28~t:{espn_team_id}",
        "order": order,
        "homeAway": side,
        "team": {
            "id": str(espn_team_id),
            "uid": f"s:20~l:28~t:{espn_team_id}",
            "location": location or abbreviation,
            "name": mascot or abbreviation,
            "nickname": mascot or abbreviation,
            "abbreviation": abbreviation,
            "displayName": f"{location} {mascot}".strip() or abbreviation,
            "shortDisplayName": mascot or abbreviation,
            "color": primary,
            "alternateColor": alternate,
            "logos": [],
        },
        "score": str(_int(score.get("total")) or 0),
        "linescores": [{"displayValue": str(_int(q) or 0)} for q in quarters],
        "record": [],
    }


def _pickcenter(odds: Optional[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """The closing line as a one-provider ``pickcenter`` array; ``[]`` on a partial line."""
    if not odds or odds.get("gameSpread") is None or odds.get("overUnder") is None:
        return []
    return [
        {
            "provider": {"id": "0", "name": "stored closing line", "priority": 0},
            "spread": abs(float(odds["gameSpread"])),
            "overUnder": float(odds["overUnder"]),
            "homeTeamOdds": {"favorite": bool(odds.get("homeFavorite"))},
            "awayTeamOdds": {"favorite": not bool(odds.get("homeFavorite"))},
        }
    ]


def _cbs_odds_override(odds_payload: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """NAPI ``resource/game/odds`` consensus lines -> the processor's ``odds_override``.

    ``spread_current`` is stated for the **home** team (negative = home favored), which is
    the opposite sign convention to nflverse's ``spread_line``; the processor wants a
    magnitude plus ``homeFavorite``. A payload with no consensus block returns None rather
    than a fabricated line -- the 2.5 / 55.5 default is then the processor's own business.
    """
    if not isinstance(odds_payload, Mapping):
        return None
    lines = next((c for c in (odds_payload.get("consensus") or []) if c.get("name") == "lines"), None)
    if not lines:
        return None
    by_name = {c.get("name"): c for c in (lines.get("consensusTypes") or [])}
    try:
        spread = float(by_name["spread_current"]["spread"])
        total = float(by_name["total_current"]["total"])
    except (KeyError, TypeError, ValueError):
        return None
    return {
        "gameSpread": abs(spread),
        "overUnder": total,
        "homeFavorite": spread < 0,
        "gameSpreadAvailable": True,
    }


def _admin_row_between(
    numbers: Sequence[int | None],
    event_id: str,
    index: int,
    template: dict[str, Any],
    type_id: str,
    text: str,
    offset: int,
) -> dict[str, Any] | None:
    """A row numbered ``offset`` past the play before ``index``, or None if no id is free."""
    low = numbers[index - 1] if index else 0
    high = numbers[index] if index < len(numbers) else None
    number = (low or 0) + offset
    if high is not None and number >= high:
        return None
    return {
        **_admin_row(template, _type_object(ESPN_PLAY_TYPES, type_id), text),
        "id": f"{event_id}{number}",
        "sequenceNumber": str(number * 100),
    }


def _synthesize_admin_rows(
    emitted: List[Dict[str, Any]],
    timeouts: List[Tuple[Optional[int], Optional[int]]],
    home_id: str,
    away_id: str,
    abbrs: Mapping[str, str],
    event_id: str,
    notes: List[str],
) -> List[Dict[str, Any]]:
    """Insert the admin rows CBS does not emit: team timeouts and the end of each period.

    CBS ships **no** admin row of any kind, but it states ``home_timeouts_remaining`` /
    ``away_timeouts_remaining`` on every play, so a charged timeout is a decrement between
    consecutive rows. Without these:

    * ``posTeamTimeouts`` / ``defPosTeamTimeouts`` stay at 3 for the whole game -- an EP, WP,
      xpass and 4th-down input, and the same defect the ESPN path has for ``CLV``-style codes;
    * the lagged ``end.TimeSecsRem`` at every quarter break comes from the *next* quarter's
      first snap, and the duplicate-text filter (``nfl_pbp.py:897-919``) can collapse two
      identical kneels that a period-end row would have separated. Period-end rows therefore
      carry ``down = 0``, which is what keeps them out of that filter's state comparison.

    **Only a decrement of exactly 1 is a timeout.** CBS drops both counters to ``0`` on the
    odd row and restores them on the next (2026 week 1 CLE @ JAX play 235: ``3,3 -> 0,0 ->
    3,3`` inside 39 seconds), which read literally invents six timeouts in one gap and takes
    both clubs to zero for the rest of the half. A larger drop is recorded as a note instead.

    Synthetic ids are ``previous play id + n`` and are only emitted while that number stays
    below the next play's -- an id is never allowed to collide or to sort out of order. ESPN
    renumbers its own stoppage rows too, so nothing joins on them.
    """
    out: List[Dict[str, Any]] = []
    numbers = [_int(p["id"][len(event_id) :], None) for p in emitted]
    previous = timeouts[0] if timeouts else (None, None)
    skipped = 0
    glitches = 0
    has_overtime = any(((p.get("period") or {}).get("number") or 0) > 4 for p in emitted)

    offset = 0  # the last number used past the play before, by a period end or a timeout alike
    for index, play in enumerate(emitted):
        home_left, away_left = timeouts[index] if index < len(timeouts) else (None, None)
        for left, before, team_espn_id in ((home_left, previous[0], home_id), (away_left, previous[1], away_id)):
            if left is None or before is None or left >= before:
                continue
            if before - left != 1:
                glitches += 1
                continue
            offset += 1
            row = _admin_row_between(
                numbers,
                event_id,
                index,
                play,
                "21",
                f"Timeout #{4 - before} by {abbrs.get(str(team_espn_id), '')} at {play['clock']['displayValue']}.",
                offset,
            )
            if row is None:
                skipped += 1
                continue
            row["homeTimeoutCalled"] = str(team_espn_id) == str(home_id)
            row["awayTimeoutCalled"] = str(team_espn_id) == str(away_id)
            out.append(row)
        previous = (
            home_left if home_left is not None else previous[0],
            away_left if away_left is not None else previous[1],
        )
        out.append(play)
        # ``split_pat_rows`` files a touchdown's try under the number after it, so leave that one free
        offset = 1 if (play.get("scoringType") or {}).get("abbreviation") == "TD" else 0
        this_period = (play.get("period") or {}).get("number")
        next_period = (emitted[index + 1].get("period") or {}).get("number") if index + 1 < len(emitted) else None
        if this_period and next_period != this_period:
            type_id = _quarter_end_type_id(this_period, has_overtime)
            offset += 1
            end_row = _admin_row_between(
                numbers, event_id, index + 1, play, type_id, _type_object(ESPN_PLAY_TYPES, type_id)["text"], offset
            )
            if end_row is None:
                skipped += 1
            else:
                end_row["clock"] = {"displayValue": "0:00"}
                out.append(end_row)
    if skipped:
        notes.append(f"{skipped} synthesized admin rows had no free play id and were dropped")
    if glitches:
        notes.append(f"{glitches} implausible timeouts-remaining drops (>1 in one gap) ignored as feed glitches")
    return out


def _fill_end_state(
    plays: List[Dict[str, Any]],
    home_id: str,
    scoring_teams: Mapping[str, str],
    took_over: Mapping[str, Tuple[str, int]],
) -> None:
    """Fill every play's ``end`` from the **next** snap, across drive boundaries.

    CBS states the pre-snap situation and nothing else, so the end state is the next snap's
    start -- which is how ESPN builds it too, and why it must not stop at a drive boundary (a
    punt ends in the receiving team's frame, on the next drive's first row). A scoring play
    takes ESPN's own convention instead (``down = -1``, the goal line, zero to the end zone)
    credited to the team the feed says **scored**, which on a return touchdown is the defense
    -- crediting the offense flips the end spot 100 yards. Clock stoppages carry no state of
    their own and are skipped when looking for the next snap; the last row of a live feed has
    no successor and advances its own start by the yardage instead. When that last row is a kickoff its
    yardage is the return, which says nothing about the kicking club's spot: it ends where ``took_over``
    (play id -> the drive's club and stated yards to the end zone) says the new drive starts, or stays at
    the tee when CBS has not stated that yet.
    """
    for i, play in enumerate(plays):
        if play["type"]["text"] in _CLOCK_STOPPAGE:
            play["end"] = {**play["start"]}
            continue
        scored = play["scoringPlay"] and (
            play["type"]["abbreviation"] in ("TD", "FG", "SF") or play["id"] in scoring_teams
        )
        if scored:
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": 10,
                "yardLine": 100 if str(team) == str(home_id) else 0,
                "yardsToEndzone": 0,
                "team": {"id": team},
            }
            continue
        nxt = next((p["start"] for p in plays[i + 1 :] if p["type"]["text"] not in _CLOCK_STOPPAGE), None)
        if nxt is not None:
            play["end"] = {
                "down": nxt["down"],
                "distance": nxt["distance"],
                "yardLine": nxt["yardLine"],
                "yardsToEndzone": nxt["yardsToEndzone"],
                "team": {"id": nxt["team"]["id"]},
            }
            continue
        start = play["start"]
        if play["type"]["text"].startswith("Kickoff"):
            play["end"] = {key: start[key] for key in ("down", "distance", "yardLine", "yardsToEndzone", "team")}
            if play["id"] in took_over:
                team, to_endzone = took_over[play["id"]]
                play["end"] = {
                    "down": 1,
                    "distance": min(10, to_endzone),
                    "yardLine": (100 - to_endzone) if str(team) == str(home_id) else to_endzone,
                    "yardsToEndzone": to_endzone,
                    "team": {"id": team},
                }
            continue
        ungained = play["type"]["text"] == "Pass Incompletion" or "Interception" in play["type"]["text"]
        gain = 0 if ungained else int(play["statYardage"] or 0)
        to_endzone = max(min((start["yardsToEndzone"] or 0) - gain, 100), 0)
        first_down = gain >= (start["distance"] or 0)
        is_home = str(start["team"]["id"]) == str(home_id)
        play["end"] = {
            "down": 1 if first_down else min((start["down"] or 0) + 1, 4),
            "distance": 10 if first_down else max((start["distance"] or 0) - gain, 0),
            "yardLine": (100 - to_endzone) if is_home else to_endzone,
            "yardsToEndzone": to_endzone,
            "team": {"id": start["team"]["id"]},
        }


def _drive(
    event_id: str,
    cbs_drive: Mapping[str, Any],
    plays: List[Dict[str, Any]],
    abbrs: Mapping[str, str],
    espn_team_id: Optional[str],
) -> Dict[str, Any]:
    """One ``drives.previous[]`` entry: ESPN's drive id is ``{espn_event_id}{cbs drive id}``."""
    result = cbs_drive.get("result")
    abbr = abbrs.get(str(espn_team_id), "")
    first, last = (plays[0] if plays else {}), (plays[-1] if plays else {})
    return {
        "id": f"{event_id}{cbs_drive.get('id')}",
        "description": f"{cbs_drive.get('drive_plays')} plays, {cbs_drive.get('yards_on_drive')} yards, "
        f"{cbs_drive.get('time_of_possession')}",
        "team": {
            "id": str(espn_team_id) if espn_team_id else None,
            "abbreviation": abbr,
            "shortDisplayName": abbr,
            "displayName": abbr,
            "name": abbr,
        },
        "start": {
            "period": {
                "number": _int(cbs_drive.get("quarter"), None) or (first.get("period") or {}).get("number"),
                "type": "quarter",
            },
            "clock": {"displayValue": _clock(str(cbs_drive.get("starting_time") or "0:00"))},
            "yardLine": _drive_start_yard_line(plays),
            "text": cbs_drive.get("starting_yardline"),
        },
        "end": {
            "period": {"number": (last.get("period") or {}).get("number"), "type": "quarter"},
            "clock": {"displayValue": _clock(str(cbs_drive.get("ending_time") or "0:00"))},
            "yardLine": (last.get("end") or {}).get("yardLine"),
            "text": cbs_drive.get("ending_yardline"),
        },
        "timeElapsed": {"displayValue": cbs_drive.get("time_of_possession")},
        "yards": _int(cbs_drive.get("yards_on_drive")),
        "isScore": cbs_drive.get("score_on_drive") == "Yes",
        "offensivePlays": _int(cbs_drive.get("drive_plays")),
        "result": _drive_result(result),
        "shortDisplayResult": _drive_result(result),
        "displayResult": result,
        "plays": plays,
    }


def _header(
    event_id: str,
    scoreboard: Mapping[str, Any],
    idmap_row: Mapping[str, Any],
    home_cbs_id: str,
    away_cbs_id: str,
    home_id: str,
    away_id: str,
    period: Optional[int],
) -> Dict[str, Any]:
    """The renderable ``header``: season / week / competitors / status, all from the payload."""
    status_block = scoreboard.get("game_status") or {}
    return {
        "id": event_id,
        "uid": f"s:20~l:28~e:{event_id}",
        "season": {"year": _int(idmap_row.get("season"), None), "type": _int(idmap_row.get("season_type"), None) or 2},
        "week": _int(idmap_row.get("week"), None),
        "timeValid": True,
        "competitions": [
            {
                "id": event_id,
                "uid": f"s:20~l:28~e:{event_id}~c:{event_id}",
                "date": idmap_row.get("kickoff_utc"),
                "neutralSite": bool(idmap_row.get("neutral_site")),
                "conferenceCompetition": False,
                "boxscoreAvailable": False,
                "commentaryAvailable": False,
                "liveAvailable": False,
                "onWatchESPN": False,
                "recent": False,
                "boxscoreSource": "none",
                "playByPlaySource": "full",
                "status": _status(status_block, period),
                "competitors": [
                    _competitor("home", 0, home_id, home_cbs_id, status_block.get("homescore") or {}),
                    _competitor("away", 1, away_id, away_cbs_id, status_block.get("awayscore") or {}),
                ],
            }
        ],
    }


def _ordered_plays(
    plays: Sequence[Mapping[str, Any]], event_id: str, notes: list[str]
) -> tuple[Sequence[Mapping[str, Any]], bool]:
    ordered = sorted((p for p in plays if p.get("id") is not None), key=lambda p: _int(p.get("id")) or 0)
    ordered, ends_stated = _with_start_spots(ordered)
    if ends_stated:
        notes.append("CBS states where each play ended, not where it started: starts worked out from the gains")
    renumbered = any(len(f"{event_id}{p['id']}") > _MAX_PLAY_ID_DIGITS for p in ordered)
    counted = len(ordered) >= 20 and (_int(ordered[-1]["id"]) or 0) < 2 * len(ordered)
    if renumbered or counted:
        # weeks 1-5 of 2021 carry 13-digit ids and a few games of 2018-19 count 1, 2, 3, neither of them GSIS
        # play ids: number those plays in order instead, as far apart as GSIS does, so the timeout and period
        # rows made below, and a touchdown's try, fit between them
        ordered = [{**p, "id": _MADE_UP_PLAY_IDS_FROM + 20 * number} for number, p in enumerate(ordered, 1)]
        notes.append(
            f"CBS play ids {'count 1, 2, 3' if counted else 'are too long to be GSIS play ids'}: plays numbered "
            "in order from 100000, so the ids match no other source's"
        )
    return ordered, renumbered


@dataclass(frozen=True)
class _Game:
    """Identities and kick evidence fixed before the first snap."""

    event_id: str
    home_id: str
    away_id: str
    home_cbs_id: str
    away_cbs_id: str
    espn_team_of: Mapping[str, str]
    abbrs: Mapping[str, str]
    clubs: Mapping[str, str]
    ordered: Sequence[Mapping[str, Any]]
    receiver_framed: bool
    season: int | None

    def club_of(self, code: str | None) -> str | None:
        """The CBS team id a play-text code names, else None."""
        return self.clubs.get(code or "")

    def kicker_of(self, text: str) -> str | None:
        """The club that took a kickoff: it kicks from its own side of the field."""
        kicked = _KICKOFF_FROM_RE.search(text)
        return self.club_of(kicked.group(1)) if kicked else None

    def next_kicker(self, at: int, play: Mapping[str, Any]) -> str | None:
        """The club that kicks off in the few rows after row *at*, in the same half: a half starts its own way."""
        half = ((_int(play.get("quarter")) or 0) + 1) // 2
        for later in self.ordered[at + 1 : at + 5]:
            if ((_int(later.get("quarter")) or 0) + 1) // 2 != half:
                return None
            text = _norm_text(later.get("description"), _TEXT_ABBR_FIXES)
            kicker = self.kicker_of(text)
            if kicker:
                return kicker
            if set(_told_types([str(s.get("type")) for s in _subplays(later)], text)) & _SCRIMMAGE_SUBPLAYS:
                return None  # a later score's kickoff says nothing about this one
        return None

    def kicking_club(self, play: Mapping[str, Any]) -> str | None:
        """The club that kicked off and gave the ball away: not after an onside kick, or its own recovery."""
        text = _norm_text(play.get("description"), _TEXT_ABBR_FIXES)
        kicker, recovered = self.kicker_of(text), _RECOVERED_BY_RE.findall(text)
        kept = "onside" in text or (kicker is not None and bool(recovered) and self.club_of(recovered[-1]) == kicker)
        return None if kept else kicker


@dataclass
class _PlayLog:
    """Rows and their side information, kept in sync through CBS scoring corrections."""

    emitted: list[dict[str, Any]] = field(default_factory=list)
    timeouts: list[tuple[int | None, int | None]] = field(default_factory=list)
    drive_of: list[str] = field(default_factory=list)
    scoring_teams: dict[str, str] = field(default_factory=dict)
    home_points: int = 0
    away_points: int = 0
    last_touchdown: int | None = None
    tried: int | None = None  # the touchdown whose try was good
    last_try: tuple[str, int] = ("", 0)
    placeholders: int = 0

    def duplicate_try(self, text: str) -> bool:
        """A repeated successful try can survive a kickoff, but never a newer touchdown."""
        previous_text, start = self.last_try
        if text != previous_text or (self.last_touchdown is not None and self.last_touchdown >= start):
            return False
        return all(
            row["type"]["text"] in _BETWEEN_TRY or row["type"]["text"].startswith("Kickoff")
            for row in self.emitted[start:]
        )

    def fold_try(self, game: _Game, at: int, play: Mapping[str, Any], text: str, notes: list[str]) -> None:
        # ESPN folds the try into its touchdown: one row, one text, one score step. The
        # try is NOT always the row right before it -- a timeout or a penalty on the try
        # itself sits between them -- so anchor on the newest touchdown and carry the
        # post-try score onto every row in between; the scoreboard never steps back.
        text = _OVERTURNED_TRY_RE.split(text)[-1]  # the ruling a replay took back is no part of the try
        points, after = _point_after(play, text)
        if _NO_PLAY_RE.search(text):
            return  # a penalty wiped the try out; its replay comes later, and only that one counts
        since = self.emitted[self.last_touchdown + 1 :] if self.last_touchdown is not None else self.emitted
        lost = self.last_touchdown is None or any(later["type"]["text"] not in _BETWEEN_TRY for later in since)
        if self.duplicate_try(text):
            return  # CBS told it twice (401030787)
        if points:
            self.last_try = (text, len(self.emitted))
        if self.last_touchdown is None or lost or self.tried == self.last_touchdown:
            # A touchdown gets one good try, so a good one after another snap is of a touchdown CBS lost or doesn't
            # mark (401326412003026). The club that kicks off next scored it.
            notes.append(f"play {play.get('id')}: point-after row with no touchdown to fold into")
            if lost and points:
                scorer = game.next_kicker(at, play) or str(play.get("team_in_possession") or "")
                self.home_points += 6 + points if game.espn_team_of.get(scorer) == game.home_id else 0
                self.away_points += 6 + points if game.espn_team_of.get(scorer) == game.away_id else 0
            return
        target = self.emitted[self.last_touchdown]
        target["text"] = f"{target['text'].rstrip('.')}. {text}".strip()
        if after is not None:
            target["pointAfterAttempt"] = after
        returned = _DEFENSIVE_TRY_RE.split(text)[1:]
        answered = 2 if returned and "attempt succeeds" in returned[-1].lower() else 0
        self.tried = self.last_touchdown if points or answered else self.tried
        home_scored = str(self.scoring_teams.get(target["id"], "")) == game.home_id
        self.home_points += points if home_scored else answered
        self.away_points += answered if home_scored else points
        for later in self.emitted[self.last_touchdown :]:
            later["homeScore"], later["awayScore"] = self.home_points, self.away_points

    def record_score(self, game: _Game, at: int, snap: _Snap, possession: _Possession) -> str | None:
        """Credit one score, replacing the previous row if CBS restates a safety."""
        espn_offense = game.espn_team_of.get(possession.offense)
        points, _scoring_type = _SCORING.get(str(snap.score_type), (0, None))
        if snap.score_type == "Safety" and self.emitted and self.emitted[-1]["type"]["text"] == "Safety":
            # one safety told twice, the second time as the league corrected it: that one stays, as in ESPN's
            told_before = self.scoring_teams.pop(self.emitted.pop()["id"], None)
            self.timeouts.pop()
            self.drive_of.pop()
            self.home_points -= points if told_before == game.home_id else 0
            self.away_points -= points if told_before == game.away_id else 0
        if snap.score_type == "Safety":
            # the club that fouled or was tackled in its own end zone gave it up, the punt returner's when he
            # fumbled. A foul there settles it, whoever ended up with the ball (4018730812014).
            # Else the free kick after it says who did: CBS can name the sacker's club (401772854004094).
            free_kicker = game.next_kicker(at, snap.play)
            foul = _END_ZONE_FOUL_RE.search(snap.text)
            fouled = game.club_of(foul["club"]) if foul else None
            tackled = (
                game.espn_team_of.get(fouled or possession.final_team)
                if fouled or possession.recovered
                else espn_offense
            )
            if free_kicker and not fouled:
                tackled = game.espn_team_of.get(free_kicker)
            credited: str | None = game.away_id if tackled == game.home_id else game.home_id
        elif snap.score_type == "FieldGoal":
            credited = espn_offense
        else:
            credited = game.espn_team_of.get(possession.final_team, espn_offense)
        self.home_points += points if credited == game.home_id else 0
        self.away_points += points if credited != game.home_id else 0
        return credited


@dataclass(frozen=True)
class _Snap:
    play: Mapping[str, Any]
    subplays: Sequence[Mapping[str, Any]]
    types: Sequence[str]
    text: str
    score_type: str | None
    snapping_club: str


@dataclass(frozen=True)
class _Possession:
    offense: str
    final_team: str
    recovered: bool
    drive_owner: str | None
    told_type: str
    kickoff: bool
    kick: bool
    kicker: str | None

    @property
    def possession_changed(self) -> bool:
        return self.final_team != self.offense


@dataclass(frozen=True)
class _Spot:
    to_endzone: int | None
    yard_line: int | None
    spot_stated: bool
    distance: int | None


@dataclass
class _Ball:
    """Track the last known spot and club even when CBS changes the drive id."""

    drive_teams: dict[str, str]
    drive_spot: dict[str, int] = field(default_factory=dict)
    took_over: dict[str, tuple[str, int]] = field(default_factory=dict)
    last_yard_line: int | None = None
    #: Who had the ball after the last row and where (from the home goal line), for a row CBS files under no drive.
    last_club: Optional[str] = None
    last_spot: Optional[int] = None
    #: The drive and club of the last row, when CBS filed it in the other club's drive.
    misfiled: tuple[str, str] | None = None

    def seed(self, game: _Game, drives: Sequence[Mapping[str, Any]] | None) -> None:
        #: Where the previous play of each drive left the ball, in the drive owner's frame --
        #: seeded with the drive's own stated start so its FIRST play has an expectation too.
        for drive in drives or []:
            owner = game.espn_team_of.get(str(self.drive_teams.get(str(drive.get("id"))) or ""), "")
            spot = _drive_start_spot(drive.get("starting_yardline"), _text_abbrs(owner, game.abbrs.get(owner, "")))
            if spot is not None:
                self.drive_spot[str(drive.get("id"))] = spot
                self.took_over[str(drive.get("id"))] = (owner, spot)

    def possession(self, game: _Game, snap: _Snap) -> _Possession:
        """Resolve the snap and recovery clubs before choosing a yard-line frame."""
        play, types, text = snap.play, snap.types, snap.text
        offense = snap.snapping_club
        told_type = next(iter(_told_types(types, text)), "")  # some kicks of 2021-23 list only their return
        kickoff = told_type == "Kickoff"
        kick = told_type in ("Kickoff", "Punt")
        # a kickoff that a flag wiped out is typed as the penalty alone
        kicked_off = kickoff or set(types) == {"Penalty"}
        kicker = game.kicker_of(text) if kicked_off else None
        drive_owner = self.drive_teams.get(str(play.get("drive_id") or ""))
        if kicker:
            # The text says whose kickoff it was, whichever club or drive CBS files it under.
            offense, self.misfiled = kicker, None
        elif drive_owner:
            # ESPN credits a kickoff to the KICKING team; CBS files it under the receiving
            # team's drive, so the kickoff row is the one place the drive's owner is wrong.
            snapped, offense = (
                offense,
                _other_team(drive_owner, game.home_cbs_id, game.away_cbs_id) if kickoff else drive_owner,
            )
            stated = _misfiled_snap(play, types, text, drive_owner)
            if (
                not stated
                and self.misfiled == (str(play.get("drive_id")), snapped)
                and _INTERCEPTION_SUBPLAYS & set(types)
            ):
                stated = snapped  # the same misfiled series, ended by an interception
            self.misfiled = (str(play.get("drive_id")), stated) if stated else None
            if stated:
                offense = stated
        elif types and set(types) == {"Penalty"} and self.last_club and str(play.get("drive_id") or "0") == "0":
            offense = self.last_club  # the row names the penalized club, often the defense
        offense, final_team, recovered = _settled_clubs(game, snap, offense, kick)
        return _Possession(
            offense=offense,
            final_team=final_team,
            recovered=recovered,
            drive_owner=drive_owner,
            told_type=told_type,
            kickoff=kickoff,
            kick=kick,
            kicker=kicker,
        )

    def spot(self, game: _Game, snap: _Snap, possession: _Possession) -> _Spot:
        """Locate the start relative to both the offense and the home goal line."""
        to_endzone, stale_goal = self._framed_spot(game, snap, possession)
        distance_raw = snap.play.get("distance")
        espn_offense = game.espn_team_of.get(possession.offense)
        is_home = espn_offense == game.home_id
        yard_line = None if to_endzone is None else ((100 - to_endzone) if is_home else to_endzone)
        spot_stated = yard_line is not None
        if yard_line is None:
            # A row that states no spot (a CBS aborted/administrative row) carries the ball's
            # last known spot instead of a null. Keeping the column an integer is load-bearing:
            # one null turns pandas' json_normalize column into float64 and the processor's
            # incompletion UDF, declared Int64, raises SchemaError and loses the whole game
            # (3 of the 26 finals in this capture failed exactly that way).
            yard_line = self.last_yard_line
            to_endzone = None if yard_line is None else ((100 - yard_line) if is_home else yard_line)
        else:
            self.last_yard_line = yard_line
        distance: int | None
        if str(distance_raw) != "Goal":
            distance = _int(distance_raw) or 0
        else:
            # goal-to-go: the line to gain IS the goal line, so the distance is the spot --
            # unless the spot was just flipped out of CBS's frame, where the only sane
            # reading left is a fresh set of downs.
            distance = 10 if stale_goal else to_endzone
        return _Spot(to_endzone, yard_line, spot_stated, distance)

    def _framed_spot(self, game: _Game, snap: _Snap, possession: _Possession) -> tuple[int | None, bool]:
        play, types, text, subplays = snap.play, snap.types, snap.text, snap.subplays
        offense, drive_owner = possession.offense, possession.drive_owner
        stale_goal = False
        to_endzone = _int(_subplay_body(subplays[0]).get("yards_to_endzone"), None) if subplays else None
        only_flag = possession.told_type in ("Rush", "CompletePass") and set(types) == {"Penalty"}
        # a flag taken back states where the play ended (401128079001968)
        if to_endzone is not None and only_flag and not re.search(r"(?i)\bpenalty\b", text):
            to_endzone += _stat_yardage(types, subplays, offense, text)
        own_abbrs = _text_abbrs(
            game.espn_team_of.get(offense, ""), game.abbrs.get(game.espn_team_of.get(offense, ""), "")
        )
        expected = self.drive_spot.get(str(play.get("drive_id") or ""))
        if expected is not None and drive_owner and offense != drive_owner:
            expected = 100 - expected  # kept from the drive owner's end
        if possession.kickoff or possession.kicker:
            to_endzone = _kickoff_to_endzone(text, own_abbrs) or (
                (100 - to_endzone) if (to_endzone is not None and game.receiver_framed) else to_endzone
            )
        elif _SACKED_RE.search(text):
            # CBS states the spot the SACK ended at, and from 2024 in the defense's frame; the
            # text states the pre-snap spot in every era, so it wins outright here. A goal-line
            # spot is 0, so the fallback tests for None rather than truthiness.
            from_text = _sack_to_endzone(text, own_abbrs)
            if from_text is not None:
                to_endzone = from_text
            elif to_endzone is not None:
                to_endzone = _choose_frame(to_endzone, expected)
        elif to_endzone is not None and (possession.kick or possession.possession_changed):
            if expected is None and self.last_spot is not None and str(play.get("drive_id") or "0") == "0":
                expected = (100 - self.last_spot) if game.espn_team_of.get(offense) == game.home_id else self.last_spot
            framed = _choose_frame(to_endzone, expected)
            # CBS states down/distance in the same frame as the spot, so a spot it stated
            # backwards carries a backwards "Goal" with it: 97 yards to go is not a down.
            stale_goal, to_endzone = framed != to_endzone, framed
        return to_endzone, stale_goal

    def advance(self, game: _Game, snap: _Snap, possession: _Possession, start: _Spot, row: Mapping[str, Any]) -> None:
        """Carry the resulting spot into the drive and clear stale possession on turnovers."""
        play, types, scored = snap.play, snap.types, row["scoringPlay"]
        offense, drive_owner = possession.offense, possession.drive_owner
        is_home = game.espn_team_of.get(offense) == game.home_id
        to_endzone = start.to_endzone
        gained = 0 if "InterceptionReturn" in types else int(row["statYardage"] or 0)
        if (
            to_endzone is not None
            and not possession.kickoff
            and not possession.kicker
            and str(play.get("drive_id") or "0") != "0"
        ):
            spot = max(min(to_endzone - gained, 100), 0)
            # the drive's spots are its owner's, and a misfiled snap is the other club's
            self.drive_spot[str(play.get("drive_id") or "")] = (
                100 - spot if drive_owner and offense != drive_owner else spot
            )
        gave_up = (
            possession.kicker or possession.kick or _gave_the_ball_up(types, play.get("down"), start.distance, gained)
        )
        self.last_club = (
            possession.final_team if possession.final_team in game.espn_team_of and not scored and not gave_up else None
        )
        if possession.kick or possession.possession_changed or gave_up:
            self.last_spot = None
        elif start.spot_stated and to_endzone is not None:
            left_at = max(min(to_endzone - gained, 100), 0)
            self.last_spot = (100 - left_at) if is_home else left_at


def _settled_clubs(game: _Game, snap: _Snap, offense: str, kick: bool) -> tuple[str, str, bool]:
    subplays, types, text = snap.subplays, snap.types, snap.text
    # The LAST NON-PENALTY subplay says who ended the play with the ball. Reading the last
    # subplay outright calls every flagged snap a change of possession -- a CBS penalty
    # subplay states the penalized club -- which flipped the spot 100 yards on 20+ rows a
    # game and moved EP by up to 3.5 points on each.
    settled = [s for s, t in zip(subplays, types) if t != "Penalty"]
    if len(settled) > 1 and settled[-1].get("type") in _INTERCEPTION_SUBPLAYS:
        passer, picker = (str(_subplay_body(s).get("team_in_possession")) for s in (settled[0], settled[-1]))
        if {passer, picker} == {game.home_cbs_id, game.away_cbs_id}:
            offense = passer  # a drive id shared with the next drive names the picker's club (401326443003994)
    final_team = str(_subplay_body(settled[-1]).get("team_in_possession") or offense) if settled else offense
    if settled and settled[-1].get("type") in _INTERCEPTION_SUBPLAYS:
        final_team = _other_team(offense, game.home_cbs_id, game.away_cbs_id)  # 2026 can still name the passer's club
    elif settled and settled[-1].get("type") == "PuntReturn" and not re.search(r"FUMBLES|MUFFS", text):
        final_team = _other_team(offense, game.home_cbs_id, game.away_cbs_id)  # 401547412001062 names the punter's club
    loose = "FumbleReturn" in types or any(str(t).startswith("Blocked") for t in types)
    recovered = _RECOVERED_BY_RE.findall(text.split("REVERSED")[-1]) if loose else []
    if recovered:
        # the row can name the club that fumbled: a strip sack run back for a score was the passer's touchdown
        final_team = game.club_of(recovered[-1]) or final_team
    elif not kick and final_team == offense and _STRIP_TD_RE.search(text):
        final_team = _other_team(
            offense, game.home_cbs_id, game.away_cbs_id
        )  # a sentence naming no club (401128042100340)
    return offense, final_team, bool(recovered)


def _try_text(log: _PlayLog, play: Mapping[str, Any], types: Sequence[str], text: str) -> str | None:
    after_touchdown = log.last_touchdown is not None and not any(
        later["type"]["text"].startswith("Kickoff") for later in log.emitted[log.last_touchdown + 1 :]
    )
    named_try = _TWO_POINT_TRY_RE.search(text) or _KICKED_TRY_RE.search(text)
    if after_touchdown and _is_bare_try(play, types) and not named_try:
        good = "conversion is good" in text.lower() or play.get("score_on_play") == "Yes"
        text = f"TWO-POINT CONVERSION ATTEMPT. {text} ATTEMPT {'SUCCEEDS' if good else 'FAILS'}."
    if (types and types[0] in _PAT_SUBPLAYS) or _TWO_POINT_TRY_RE.search(text) or _KICKED_TRY_RE.search(text):
        return text
    return None


def _emit(game: _Game, log: _PlayLog, ball: _Ball, at: int, snap: _Snap) -> None:
    play, types, text, subplays, score_type = snap.play, snap.types, snap.text, snap.subplays, snap.score_type
    possession = ball.possession(game, snap)
    start = ball.spot(game, snap, possession)
    offense, possession_changed = possession.offense, possession.possession_changed
    distance, yard_line, to_endzone = start.distance, start.yard_line, start.to_endzone
    espn_offense = game.espn_team_of.get(offense)
    distance_raw = play.get("distance")
    scored = score_type in _SCORING and (play.get("score_on_play") == "Yes" or bool(_END_ZONE_FOUL_RE.search(text)))
    type_id = _espn_type_id(types, score_type, possession_changed, text)
    credited = log.record_score(game, at, snap, possession) if scored else espn_offense
    row: Dict[str, Any] = {
        "id": f"{game.event_id}{play.get('id')}",
        "sequenceNumber": str((_int(play.get("id")) or 0) * 100),
        "type": _type_object(ESPN_PLAY_TYPES, type_id),
        "text": text,
        "awayScore": log.away_points,
        "homeScore": log.home_points,
        "period": {"number": _int(play.get("quarter"), None)},
        "clock": {"displayValue": _clock(str(play.get("time_remaining") or "0:00"))},
        "scoringPlay": scored,
        "priority": False,
        "statYardage": _stat_yardage(types, subplays, offense, text, _fouling_club(subplays, text, game.clubs)),
        "wallclock": play.get("real_clock"),
        "start": {
            "down": _int(play.get("down")) or 0,
            "distance": distance or 0,
            "yardLine": yard_line,
            "yardsToEndzone": to_endzone,
            "downDistanceText": _down_distance_text(
                _int(play.get("down")) or 0, distance or 0, str(distance_raw) == "Goal", None
            ),
            "team": {"id": espn_offense},
        },
        "end": {},
    }
    if scored and _SCORING.get(str(score_type), (0, None))[1] and credited is not None:
        row["scoringType"] = _SCORING[str(score_type)][1]
        log.scoring_teams[row["id"]] = credited
    ball.advance(game, snap, possession, start, row)
    log.emitted.append(row)
    log.timeouts.append(
        (_int(play.get("home_timeouts_remaining"), None), _int(play.get("away_timeouts_remaining"), None))
    )
    log.drive_of.append(str(play.get("drive_id") or ""))
    if score_type == "Touchdown" and scored:
        log.last_touchdown = len(log.emitted) - 1


def _group_drives(
    game: _Game,
    log: _PlayLog,
    ball: _Ball,
    drives: Sequence[Mapping[str, Any]] | None,
    scoreboard: Mapping[str, Any],
    notes: list[str],
) -> tuple[dict[str, Any], int | None]:
    drive_by_play = {p["id"]: d for p, d in zip(log.emitted, log.drive_of)}
    all_rows = _synthesize_admin_rows(
        log.emitted, log.timeouts, game.home_id, game.away_id, game.abbrs, game.event_id, notes
    )
    _fill_end_state(
        all_rows,
        game.home_id,
        log.scoring_teams,
        {p: ball.took_over[d] for p, d in drive_by_play.items() if d in ball.took_over},
    )
    # A synthesized admin row belongs to the drive of the play it follows.
    current_drive = log.drive_of[0] if log.drive_of else ""
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for row in all_rows:
        current_drive = drive_by_play.get(row["id"], current_drive)
        grouped.setdefault(current_drive, []).append(row)

    drives_raw = list(drives or [])
    if not drives_raw:
        notes.append("drives resource absent: drive meta rebuilt from the plays' own drive_id")
    # Every drive the PLAYS name, in play order, whether or not the drives resource lists it:
    # CBS's drives list skips a drive now and then (4 plays of 2020 week 7 CLE @ CIN, one of
    # them a 4th-quarter touchdown), and dropping the group silently lost the score with it.
    meta_by_id = {str(d.get("id")): d for d in drives_raw}
    orphans = [k for k in grouped if k not in meta_by_id]
    if orphans:
        notes.append(f"{sum(len(grouped[k]) for k in orphans)} plays are on drives the drives resource omits")
    drives_raw = [meta_by_id.get(key) or {"id": key} for key in grouped]
    if log.placeholders:
        notes.append(
            f"{log.placeholders} plays carry an unresolved jersey placeholder ([NN]); those name columns are null"
        )
    if game.season is not None and game.season < 2019:
        notes.append(
            f"season {game.season} < 2019: CBS play ids are sequential, not GSIS playIds; "
            "they do not join ESPN's own play ids"
        )

    previous = [
        _drive(
            game.event_id,
            cbs_drive,
            grouped.get(str(cbs_drive.get("id")), []),
            game.abbrs,
            game.espn_team_of.get(
                str(cbs_drive.get("team_id") or ball.drive_teams.get(str(cbs_drive.get("id"))) or "")
            ),
        )
        for cbs_drive in drives_raw
    ]
    completed = str((scoreboard.get("game_status") or {}).get("status") or "").upper().startswith("FINAL")
    current = previous.pop() if (previous and not completed) else None
    if current is not None:
        # An open drive has no outcome yet; leave the outcome columns null rather than
        # inventing "End of Game" from a result CBS has not written.
        current["isScore"] = bool(current.get("isScore"))
        notes.append("game is in progress: the open drive is served as drives.current")
    period = next((p["period"]["number"] for p in reversed(all_rows) if (p.get("period") or {}).get("number")), None)
    return {"previous": previous, **({"current": current} if current else {})}, period


def _game_context(
    plays: Sequence[Mapping[str, Any]], scoreboard: Mapping[str, Any], idmap_row: Mapping[str, Any], notes: list[str]
) -> tuple[_Game, bool]:
    event_id = _id_text(idmap_row["espn_event_id"])
    home_id, away_id = _id_text(idmap_row["home_espn_team_id"]), _id_text(idmap_row["away_espn_team_id"])
    if not (home_id and away_id):
        raise ValueError("id-map row states no ESPN team ids: possession cannot be attributed")
    home_cbs_id = str((scoreboard.get("hometeam") or {}).get("id") or "")
    away_cbs_id = str((scoreboard.get("awayteam") or {}).get("id") or "")
    espn_team_of = {home_cbs_id: home_id, away_cbs_id: away_id}
    abbrs = {
        home_id: CBS_TEAMS.get(home_cbs_id, ("", _ESPN_TEAMS.get(home_id, ("",))[0]))[1],
        away_id: CBS_TEAMS.get(away_cbs_id, ("", _ESPN_TEAMS.get(away_id, ("",))[0]))[1],
    }
    ordered, renumbered = _ordered_plays(plays, event_id, notes)
    receiver_framed = _receiver_framed(ordered)
    season = _int(idmap_row.get("season"), None)

    #: The CBS team id each code a play's text can use names.
    clubs = {code: cbs_id for cbs_id, team in espn_team_of.items() for code in _text_abbrs(team, abbrs.get(team, ""))}

    game = _Game(
        event_id=event_id,
        home_id=home_id,
        away_id=away_id,
        home_cbs_id=home_cbs_id,
        away_cbs_id=away_cbs_id,
        espn_team_of=espn_team_of,
        abbrs=abbrs,
        clubs=clubs,
        ordered=ordered,
        receiver_framed=receiver_framed,
        season=season,
    )
    return game, renumbered


def _cbs_nfl_to_espn_summary(
    plays: Sequence[Mapping[str, Any]],
    drives: Optional[Sequence[Mapping[str, Any]]],
    scoreboard: Mapping[str, Any],
    idmap_row: Mapping[str, Any],
    *,
    odds: Optional[Mapping[str, Any]] = None,
) -> Tuple[Dict[str, Any], List[str]]:
    """Project one CBS NAPI game (any phase) onto an ESPN-summary-shaped dict.

    Args:
        plays: the ``plays`` list of ``resource/game/scoring/plays/{cbs_game_id}``.
        drives: the ``drives`` list of ``resource/game/scoring/drives/{cbs_game_id}``, or
            None -- CBS 404s that resource for 2018 games, and the drives are then rebuilt
            from the plays' own ``drive_id``.
        scoreboard: the ``scoreboard`` block of ``resource/game/scoring/scoreboard/{id}``.
        idmap_row: the game's id-map row (:data:`...idmap.GAME_SCHEMA`): ``espn_event_id``,
            ``home_espn_team_id`` and ``away_espn_team_id`` are required; ``season``,
            ``season_type``, ``week``, ``kickoff_utc`` and ``neutral_site`` fill the header.
        odds: ``{gameSpread, overUnder, homeFavorite, gameSpreadAvailable}`` -- the stored
            closing line or :func:`_cbs_odds_override`. Becomes the one-provider ``pickcenter``.

    Returns:
        ``(summary, notes)``.

        | item | type | description |
        |---|---|---|
        | summary | dict | An ESPN-summary-shaped payload: `header`, `drives.previous` (+ `drives.current` while the game is live), `gameInfo`, `pickcenter` and empty `boxscore` / passthrough arrays. Feed it to `espn_nfl_pbp(summary=)`. |
        | notes | list[str] | Adapter-side degradations worth surfacing in provenance: a PAT with no touchdown to fold into, plays outside the drive chart, dropped synthetic admin ids, unresolved jersey placeholders in live text, an absent drives resource, and (pre-2019) play ids that do not join ESPN's own. |

    Raises:
        KeyError: ``idmap_row`` is missing ``espn_event_id`` or a team id.
        ValueError: a team id is empty, None, NaN or ``pandas.NA`` (possession cannot be attributed).
    """
    notes: List[str] = []
    game, renumbered = _game_context(plays, scoreboard, idmap_row, notes)
    ball = _Ball(_drive_teams(game.ordered, drives, game.season, game.kicking_club))
    ball.seed(game, drives)
    log = _PlayLog()
    for at, play in enumerate(game.ordered):
        subplays = _subplays(play)
        types = [str(s.get("type") or "") for s in subplays]
        text = _gsis_penalty_commas(_norm_text(play.get("description"), _TEXT_ABBR_FIXES))
        log.placeholders += 1 if _PLACEHOLDER_RE.search(text) else 0
        offense = _snapping_club(play, (game.home_cbs_id, game.away_cbs_id), game.season)
        score_type = _score_type(play, types, text)
        attempt = _try_text(log, play, types, text)
        if attempt is not None:
            log.fold_try(game, at, play, attempt, notes)
        else:
            _emit(game, log, ball, at, _Snap(play, subplays, types, text, score_type, offense))

    drive_summary, period = _group_drives(game, log, ball, drives, scoreboard, notes)
    summary = {
        "boxscore": {"teams": [], "players": []},
        "format": {},
        "gameInfo": {"venue": {"id": None, "fullName": None, "address": {}}, "attendance": None},
        "drives": drive_summary,
        "leaders": [],
        "broadcasts": [],
        "predictor": {},
        "pickcenter": _pickcenter(odds),
        "againstTheSpread": [],
        "odds": [],
        "winprobability": [],
        "header": _header(
            game.event_id, scoreboard, idmap_row, game.home_cbs_id, game.away_cbs_id, game.home_id, game.away_id, period
        ),
        "scoringPlays": [],
        "videos": [],
        "standings": {},
    }
    if renumbered:
        # the same five weeks tell their plays in Fox's vendor's sentences, not the league's
        _reword_summary(summary, older=True)
    return summary, notes


def _cbs_row(espn_id: int, ctx: Any) -> tuple[dict[str, Any], str]:
    from sportsdataverse.football.sources.dispatch import SourceUnavailable
    from sportsdataverse.nfl.shield_pbp.to_espn_summary import _idmap_row_from_schedule

    row = dict(ctx.idmap_row or {})
    row.setdefault("espn_event_id", str(espn_id))
    resolved_by = "idmap" if ctx.idmap_row else "none"
    # ids through _id_text first: a NaN id is truthy and pandas.NA raises on truthiness
    if not (_id_text(row.get("home_espn_team_id")) and _id_text(row.get("away_espn_team_id")) and row.get("season")):
        # Game on Paper calls dispatch with the ESPN event id alone, so the row can arrive
        # empty even after dispatch's own cascade. The nflverse schedule closes the gap
        # offline for everything except CBS's game id, which only the scoreboard page has.
        from_schedule = _idmap_row_from_schedule(espn_id)
        if from_schedule:
            resolved_by = "nflverse_schedule" if resolved_by == "none" else "idmap+nflverse_schedule"
            for key, value in from_schedule.items():
                if row.get(key) is None or (key.endswith("_espn_team_id") and not _id_text(row.get(key))):
                    row[key] = value
    if not (_id_text(row.get("home_espn_team_id")) and _id_text(row.get("away_espn_team_id"))):
        raise SourceUnavailable(f"nfl {espn_id}: id-map row carries no ESPN team ids")
    return row, resolved_by


def _cbs_adapter(league: str, espn_id: int, ctx: Any) -> Any:
    """Dispatch adapter for ``source="cbs"`` (NFL). Registered in :mod:`...sources.dispatch`.

    Hands over to the next source (``SourceUnavailable``) when the game has no ESPN team ids,
    when CBS's own game id cannot be resolved from the week scoreboard, when the fetch fails,
    and when CBS answers 200 with no ``plays`` list -- the shape every pre-2017 game and every
    non-enhanced game is in. It never invents a CBS game id.
    """
    from sportsdataverse.football.sources.dispatch import AdaptedGame, SourceUnavailable
    from sportsdataverse.football.sources.idmap import _odds_override_from_row
    from sportsdataverse.nfl.cbs_pbp.game_id import _resolve_cbs_game_id

    row, resolved_by = _cbs_row(espn_id, ctx)

    payload = ctx.payload
    cbs_game_id = (
        str(payload.get("cbs_game_id")) if isinstance(payload, Mapping) and payload.get("cbs_game_id") else None
    )
    cbs_id_source = "payload" if cbs_game_id else None
    if cbs_game_id is None:
        # through _id_text: a NaN id-map cell is truthy and would be fetched as "nan" (#930)
        cbs_game_id = _id_text(row.get("cbs_game_id")) or None
        cbs_id_source = "idmap" if cbs_game_id else None
    scoreboard_provenance: Dict[str, Any] = {}
    if cbs_game_id is None and payload is None:
        if row.get("season") is None or row.get("week") is None:
            raise SourceUnavailable(f"nfl {espn_id}: no season/week to look the CBS game id up with")
        cbs_game_id, scoreboard_provenance = _resolve_cbs_game_id(
            int(row["season"]),
            int(row.get("season_type") or 2),
            int(row["week"]),
            _id_text(row["home_espn_team_id"]),
            _id_text(row["away_espn_team_id"]),
            kickoff_utc=row.get("kickoff_utc"),
        )
        cbs_id_source = "week_scoreboard"
        if not cbs_game_id:
            raise SourceUnavailable(
                f"nfl {espn_id}: no CBS game id resolved (scoreboard unavailable or no matching card)"
            )

    if payload is None:
        # a line the caller already supplies makes CBS's odds unneeded, so a failed odds fetch must
        # not hand the whole game over (the fetch raises on any non-404 failure)
        known_line = ctx.odds_override or _odds_override_from_row(ctx.idmap_row)
        try:
            payload = _fetch_cbs_game(str(cbs_game_id), optional=("drives",) if known_line else ("drives", "odds"))
        except Exception as exc:  # network / JSON -> the next source
            raise SourceUnavailable(f"cbs napi fetch failed: {type(exc).__name__}: {exc}") from exc

    plays = _napi_list(payload.get("plays"), "plays")
    scoreboard = (
        (payload.get("scoreboard") or {}).get("scoreboard") if isinstance(payload.get("scoreboard"), Mapping) else None
    )
    if not plays:
        raise SourceUnavailable(f"nfl {espn_id}: CBS carries no plays for game {cbs_game_id}")
    if not scoreboard:
        raise SourceUnavailable(f"nfl {espn_id}: CBS carries no scoreboard for game {cbs_game_id}")
    odds = (
        ctx.odds_override
        or _odds_override_from_row(ctx.idmap_row)
        or _cbs_odds_override((payload.get("odds") or {}) if isinstance(payload.get("odds"), Mapping) else None)
        or _odds_override_from_row(row)
    )
    summary, notes = _cbs_nfl_to_espn_summary(
        plays, _napi_list(payload.get("drives"), "drives"), scoreboard, row, odds=odds
    )
    return AdaptedGame(
        summary=summary,
        participants=ctx.participants,
        odds_override=odds,
        native_ids={
            "espn_event_id": str(espn_id),
            "cbs_game_id": str(cbs_game_id) if cbs_game_id else None,
            "cbs_game_id_source": cbs_id_source,
            "idmap_resolved_by": resolved_by,
            **({"cbs_scoreboard": scoreboard_provenance} if scoreboard_provenance else {}),
        },
        notes=notes,
    )


_register_cbs("nfl", _cbs_adapter)
