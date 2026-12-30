"""What one CBS NFL row says happened: its subplays, its ESPN play type, its yards and its try."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from sportsdataverse.football.cbs_common import _int, _subplay_body

_DEFENSIVE_TRY_RE = re.compile(r"(?i)\bDEFENSIVE TWO-POINT ATTEMPT\b")
#: Subplay types that mean the pass was intercepted. CBS emits ``Interception`` on its own in
#: 2019-2025 and ``InterceptionReturn`` from 2026; a game can carry either or both.
_INTERCEPTION_SUBPLAYS = frozenset({"Interception", "InterceptionReturn"})
#: "... - No Play", and "enforced. No Play." in early 2021.
_NO_PLAY_RE = re.compile(r"(?i)[-.]\s*No Play\b")
#: GSIS writes every sack as "... sacked at XXX 20 for -7 yards". CBS types a sack as a plain
#: ``IncompletePass`` subplay in 2019-2025 (15 rows across three sampled games), so the text is
#: the only era-stable signal that the play was a sack -- and ESPN types it 7 / 80.
_SACKED_RE = re.compile(r"(?i)\bsacked\b")
_KICKOFF_RE = re.compile(r"\bkicks (?:onside )?-?\d+ yards? from\b")


def _subplays(play: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The row's subplays; on a kickoff the kick, its return, a fumble, then a flag, which CBS can list in any order.

    In 2021-24 it lists some returns before the snap (401671727001496). A strip sack's stays first when it gained
    yards: ESPN books the return there (401547475002660). On a play that counted, a flag CBS lists first goes last:
    ESPN types the play (127 rows, mostly 2021, 2023 and 2024, such as 4016716712216).
    """
    listed = (play.get("subplays") or {}).get("subplay") or []
    if not _NO_PLAY_RE.search(str(play.get("description") or "")):
        listed = sorted(listed, key=lambda subplay: subplay.get("type") == "Penalty")
    kinds = {s.get("type") for s in listed} - {"Penalty"}
    if kinds == {"FumbleReturn"} and _KICKOFF_RE.search(str(play.get("description") or "")):
        return [{"type": "Kickoff"}, *listed]  # two kickoffs list only the fumble that ended them (4013264643117)
    if not any(subplay.get("type") == "Kickoff" for subplay in listed):
        stripped = any(subplay.get("type") == "Sack" for subplay in listed)
        if not listed or not str(listed[0].get("type")).endswith("Return"):
            return list(listed)
        if stripped and _int(_subplay_body(listed[0]).get("yards_on_play")):
            return list(listed)
        return sorted(
            listed, key=lambda s: 2 if s.get("type") == "Penalty" else int(str(s.get("type")).endswith("Return"))
        )
    order = {"Kickoff": 0, "KickReturn": 1, "Penalty": 3}
    return sorted(listed, key=lambda subplay: order.get(str(subplay.get("type")), 2))


#: What a sentence says was snapped, first match first, in CBS's own subplay names.
_TOLD_TYPES: tuple[tuple[re.Pattern[str], tuple[str, ...]], ...] = (
    (_KICKOFF_RE, ("Kickoff",)),
    (re.compile(r"\bpunts -?\d+ yards?\b"), ("Punt",)),
    (re.compile(r"\bfield goal is GOOD\b"), ("FieldGoal",)),
    (re.compile(r"\bfield goal is\b"), ("MissedFieldGoal",)),
    (re.compile(r"\bpass\b.*\bINTERCEPTED\b"), ("IncompletePass", "InterceptionReturn")),
    (re.compile(r"\bpass incomplete\b"), ("IncompletePass",)),
    (re.compile(r"\bpass (?:short|deep)\b.*\bto\b"), ("CompletePass",)),
    (re.compile(r"\bsacked\b"), ("Sack",)),
    (re.compile(r"\b(?:scrambles|kneels|up the middle|(?:left|right) (?:end|guard|tackle))\b"), ("Rush",)),
)


def _told_types(types: Sequence[str], text: str) -> Sequence[str]:
    """``types``, or the sentence's own when CBS lists no snap though the sentence tells one.

    CBS files some onside kicks, fakes and challenged plays with no subplay or only a ``Penalty`` one
    (4010307383464, 4010307662472), in 2021-23 some kicks with only their return (40132641350) or that and a flag
    (4013263941715), and in 2022-23 some touchbacks as ``Undefined`` (401547353662). Every one of the 61 such rows
    without a flag in 605 games counted in the league's file, and so did a flagged one that isn't a "No Play" (seven
    of 2021, mostly grounding throws such as 4013264381804).
    """
    # a return can come before its kick (401326413259), and a foul no sentence tells before the snap (401547353662)
    order = {"KickReturn": 1, "PuntReturn": 1, "Penalty": 2}
    named = (t for t in types if t not in ("", "Undefined", "Touchback"))
    listed = sorted(named, key=lambda t: order.get(t, 0))
    returns = {"KickReturn", "PuntReturn"}
    returned = bool(returns & set(listed)) and set(listed) <= returns | {"Penalty"}
    if returned or (set(listed) <= {"Penalty"} and not re.search(r"(?i)\bno play\b", text)):
        return next((told for pattern, told in _TOLD_TYPES if pattern.search(text)), listed)
    return listed


def _kick_type_id(first: str, touchdown: bool, upper: str) -> str | None:
    if first == "Kickoff":
        return "32" if touchdown else "53"
    if first in ("Punt", "BlockedPunt", "BlockedPuntReturn"):
        if "BLOCKED" in upper:
            return "37" if touchdown else "17"
        return "34" if touchdown else "52"
    if first in ("FieldGoal", "MissedFieldGoal", "BlockedFieldGoal", "BlockedFieldGoalReturn"):
        if "BLOCKED" in upper:
            return "38" if touchdown else "18"
        return "59" if first == "FieldGoal" else "60"
    return None


def _fumble_type_id(first: str, touchdown: bool, sacked: bool, poss_changed: bool) -> str:
    if sacked:
        # ESPN types a strip sack 80 ("Sack Opp Fumble Recovery") only when the ball
        # actually changed hands; a sack the offense recovered itself is a plain 9.
        return "80" if (poss_changed or touchdown) else "9"
    if touchdown:
        if not poss_changed:
            return "67" if first == "CompletePass" else "68"
        return "39"
    return "29" if poss_changed else "9"


def _espn_type_id(types: Sequence[str], score_type: str | None, poss_changed: bool, text: str) -> str:
    """ESPN ``type.id`` for one CBS play, from its subplay types and its scoring type.

    ESPN NFL types a punt/kickoff with a return as the kick itself (``Punt``, not ``Punt
    Return``), and an interception arrives from CBS as ``IncompletePass`` + ``InterceptionReturn``.
    A strip-sack touchdown is ESPN type 80 (``SFOP``), not a plain fumble return -- the
    distinction is load-bearing: the scoring end state keys on it.
    """
    types = _told_types(types, text)
    touchdown = score_type == "Touchdown"
    first = types[0] if types else ""
    upper = text.upper()
    if "Safety" in types or score_type == "Safety":
        return "20"
    if first == "Penalty" or _NO_PLAY_RE.search(text):
        # ESPN types a play wiped out by a flag as the penalty, whatever was snapped. The
        # subplay list does not always carry the Penalty row, so the "- No Play" clause the
        # GSIS text always writes is the test.
        return "8"
    kick_type = _kick_type_id(first, touchdown, upper)
    if kick_type is not None:
        return kick_type
    if _INTERCEPTION_SUBPLAYS.intersection(types):
        return "36" if touchdown else "26"
    sacked = first == "Sack" or bool(_SACKED_RE.search(text))
    if "FumbleReturn" in types:
        return _fumble_type_id(first, touchdown, sacked, poss_changed)
    if sacked:
        return "80" if touchdown else "7"
    if first == "IncompletePass":
        return "3"
    if first == "CompletePass":
        return "67" if touchdown else "24"
    if first == "Rush":
        return "68" if touchdown else "5"
    return "8"


_TOLD_SACK_RE = re.compile(r"\bsacked\b.*? for (-?\d+) yards?\b", re.S)
_TOLD_GAIN_RE = re.compile(r" for (-?\d+) yards?\b")
_TOLD_RETURN_RE = re.compile(r"\b(?:kicks|punts) (?:onside )?-?\d+ yards?\b.*? for (-?\d+) yards?\b", re.S)


def _told_yardage(pattern: re.Pattern[str], text: str) -> int:
    """The yards the standing part of *text* tells before any fumble, muff, lateral or penalty, else 0.

    A returner who muffs the catch and recovers it can still run it back (4017728822260)."""
    text = re.sub(r"\bMUFFS catch\W+(?:touched at [A-Z\d -]+?\W+)?(?:and )?recovers\b", "", text)
    standing = [part for part in text.split("REVERSED") if part.strip(" .")][-1:] or [""]
    told = pattern.search(re.split(r"\b(?:FUMBLES|MUFFS|[Ll]ateral|PENALTY)\b", standing[0], maxsplit=1)[0])
    return int(told[1]) if told else 0


_RETURN_SPOT_RE = re.compile(r" (?:to|ob at) ([A-Z]{2,4}) (\d+) for -?\d+ yards?\b")
_LOOSE_BALL_SPOT_RE = re.compile(r"(?i)\b(?:recovered by \S+|recovers|out of bounds) at ([A-Z]{2,4}) (\d+)\b")


_KICKING_CLUB_RE = re.compile(r"\b(?:kicks|punts) (?:onside )?-?\d+ yards? from ([A-Z]{2,4}) \d+")


def _told_return(text: str) -> int:
    """The return a kickoff or punt sentence tells, less what a fumble lost of it.

    The NFL credits a fumbled return only as far as the spot the ball was recovered or went out, and
    ESPN books the same: "to SF 16 for 15 yards ... FUMBLES ... RECOVERED by ATL-R.Grant at SF 14" is 13.
    """
    told = _told_yardage(_TOLD_RETURN_RE, text)
    run, _, loose = text.split("REVERSED")[-1].partition("FUMBLES")
    kicker = _KICKING_CLUB_RE.search(run)
    fumbled, ended = _RETURN_SPOT_RE.search(run), _LOOSE_BALL_SPOT_RE.search(loose)
    if not (told and kicker and fumbled and ended) or re.search(r"\b[Ll]ateral\b", run):
        return told
    # both spots as yards from the receivers' own goal line, so a ball that rolled on costs nothing
    down, stopped = (100 - int(m[2]) if m[1] == kicker[1] else int(m[2]) for m in (fumbled, ended))
    return told - max(0, down - stopped)


def _fouling_club(subplays: Sequence[Mapping[str, Any]], text: str, clubs: Mapping[str, str | None]) -> str | None:
    """The CBS id of the club the row's penalty is on; *clubs* maps the codes a sentence can name to CBS ids.

    A sixth of 2021's rows have a player's id or 0 there, not the club's (401326442001566): then the first foul the
    sentence tells that was not declined or offset says it.
    """
    stated = str(_subplay_body(subplays[0]).get("team_penalized")) if subplays else ""
    if stated in clubs.values():
        return stated
    told = re.split(r"(?i)\bpenalty on ", text)[1:]
    stood = (foul for foul in told if not re.search(r"(?i)\b(?:declined|offsetting)\b", foul))
    return clubs.get(re.split(r"\W", next(stood, ""), maxsplit=1)[0])


def _stat_yardage(
    types: Sequence[str],
    subplays: Sequence[Mapping[str, Any]],
    offense: str | None,
    text: str = "",
    fouled: str | None = None,
) -> int:
    """ESPN's ``statYardage`` for one CBS row; *fouled* is the club the sentence's penalty is on.

    ESPN books the **return** on a kick, a punt or an interception, zero on an incompletion that stayed an
    incompletion, and a **signed** figure on a penalty-only row (CBS states an unsigned
    magnitude plus ``team_penalized``). Everything else is the first subplay's own yardage.
    CBS files a third of its sacks as incomplete passes for 0 yards, and states 0 for a kick return
    that ended in a fumble: the sentence tells those yards (:func:`_told_return`). (A sack that ended in a fumble stays as
    CBS has it, as ESPN mostly has 0 too.)
    The pick is not cosmetic: ``statYardage`` is the official yardage of a plain play and it
    feeds the ``downs_turnover`` test and the ``qb_epa`` re-spot.
    """
    first = types[0] if types else ""
    if set(types) <= {"Penalty"} and not _NO_PLAY_RE.search(text):
        told = _told_yardage(_TOLD_GAIN_RE, text)  # no subplay has the play's yards (401128079001968)
        if told or not re.search(r"(?i)\bpenalty\b", text):
            return told
    head = _int(_subplay_body(subplays[0]).get("yards_on_play")) if subplays else 0
    if first in ("Kickoff", "Punt"):
        returned = 0
        if len(subplays) > 1 and "Return" in types[1]:
            returned = _int(_subplay_body(subplays[1]).get("yards_on_play")) or 0
        return returned or (_told_return(text) if "FumbleReturn" in types else 0)
    settled = [s for s, t in zip(subplays, types) if t != "Penalty"]
    if first.startswith("Blocked") and str(settled[-1].get("type")).endswith("Return"):
        return _int(_subplay_body(settled[-1]).get("yards_on_play")) or 0
    if "InterceptionReturn" in types:
        return _int(_subplay_body(subplays[list(types).index("InterceptionReturn")]).get("yards_on_play")) or 0
    if first in ("Sack", "IncompletePass") and not head and not re.search(r"\b(?:FUMBLES|PENALTY)\b", text):
        return _told_yardage(_TOLD_SACK_RE, text)
    if first == "IncompletePass":
        return 0
    if first == "Penalty":
        body = _subplay_body(subplays[0])
        return -(head or 0) if (fouled or str(body.get("team_penalized"))) == str(offense) else (head or 0)
    return head or 0


def _point_after(pat: Mapping[str, Any] | None, text: str) -> tuple[int, dict[str, Any] | None]:
    """``(points, ESPN pointAfterAttempt)`` for a folded CBS PAT row."""
    if pat is None:
        return 0, None
    lower = _DEFENSIVE_TRY_RE.split(text)[0].lower()
    good = "is good" in lower or "attempt succeeds" in lower
    if "two-point" in lower or "two point" in lower:
        return (2 if good else 0), {
            "id": 62 if good else 63,
            "text": "Two Point Conversion Good" if good else "Two Point Attempt Failed",
            "abbreviation": "Two Point Conversion Good" if good else "Two Point Attempt Failed",
            "value": 2 if good else 0,
        }
    blocked = "blocked" in lower
    return (1 if good else 0), {
        "id": 61 if good else 64,
        "text": "Extra Point Good" if good else "Extra Point Missed",
        "abbreviation": "Extra Point Good" if good else ("Extra Point Blocked" if blocked else "Extra Point Missed"),
        "value": 1 if good else 0,
    }
