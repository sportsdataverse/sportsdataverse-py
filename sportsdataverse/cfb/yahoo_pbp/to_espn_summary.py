"""Yahoo shangrila playbook rows -> an ESPN-summary-shaped dict ``CFBPlayProcess`` consumes unchanged.

Yahoo states a play's **pre-snap situation** (down, distance, yards to the end zone, clock,
possession, the score, a typed play kind) and nothing about how it ended, so this module owns
the re-skin: ESPN's play-type vocabulary, ESPN's absolute yard line, the end state read off the
next snap, the PAT folded into its touchdown, the drive grouping and a renderable header. The
output is validated by
:func:`sportsdataverse.football.sources.contract._validate_summary` and consumed through
``espn_cfb_pbp(summary=)``; the dispatcher registers it as ``source="yahoo"`` for the CFB
(:mod:`sportsdataverse.football.sources.dispatch`).

Everything here is ``_``-prefixed and nothing is re-exported from ``sportsdataverse.cfb``:
like the Shield adapter this is a private, experimental surface, so no codegen/doc regeneration
is involved and the reference docs stay untouched.

Documented divergences from a real ESPN summary (measured, Stage 2 ``s2-yahoo-cfb`` gate):

* **No ESPN play ids.** Yahoo's ``playId`` is its own sequence, so the emitted id is
  ``{espn_event_id}{playId:04d}``: stable, unique and increasing, but it joins nothing
  ESPN-sourced. A parity comparison has to join on game state.
* **Text grammar is Yahoo's**, not ESPN's ("rushed for 5 yard gain" vs "rush middle for 5
  yards gain to the ALA48"), so every column the processor regexes out of the text degrades.
  The list is :data:`...contract.KNOWN_LOSSY` for ``("cfb", "yahoo")`` and dispatch stamps it
  into provenance; game state, EP, EPA and WP do not depend on it.
* **No FCS-hosted coverage in any era**, and no plays before 2014. Yahoo answers HTTP 200 for
  both with a real game object carrying no ``playByPlay``; the adapter detects that shape and
  hands over (:func:`...fetch._has_plays`).
* ``boxscore`` is empty: ESPN's box is the only source of ESPN athlete ids, and Yahoo carries
  its own player-id space.
* **Participants come from the text's id placeholders** (:mod:`.participants`): the adapter hands
  the processor a ``participants=`` frame of names, jerseys and positions per ESPN role, keyed by
  the play ids above, with every ESPN athlete-id column null.
"""

from __future__ import annotations

import re
from typing import Any
from collections.abc import Mapping, Sequence

from sportsdataverse._codegen_runtime import _id_text
from sportsdataverse.cfb.yahoo_pbp.fetch import _fetch_playbook_boxscore, _game_block, _has_plays, _resolve_game_id
from sportsdataverse.cfb.yahoo_pbp.participants import _unassigned_placeholders, _yahoo_participants
from sportsdataverse.football.drive_start import _drive_start_yard_line
from sportsdataverse.football.yahoo_common import (
    _clock,
    _down_distance_text,
    _provider_drives,
    _lineups,
    _odds_from_game,
    _pickcenter,
    _status,
    _text,
    _venue,
)

#: ESPN CFB ``type.id`` -> ``(type.text, type.abbreviation)``. Enumerated from the 24 real ESPN
#: college-football summaries captured for the Stage 2 parity gate (2024-2026) plus the ESPN NFL
#: table for the scoring variants CFB shares; ESPN itself ships a null ``abbreviation`` on the
#: types mapped to ``None``. Game on Paper dereferences ``type.id`` and ``type.abbreviation``
#: unguarded, so both keys are always emitted.
ESPN_PLAY_TYPES: dict[str, tuple[str, str | None]] = {
    "2": ("End Period", "EP"),
    "3": ("Pass Incompletion", None),
    "5": ("Rush", "RUSH"),
    "7": ("Sack", None),
    "8": ("Penalty", "PEN"),
    "9": ("Fumble Recovery (Own)", None),
    "14": ("Punt Return", None),
    "18": ("Blocked Field Goal", "BFG"),
    "20": ("Safety", "SF"),
    "21": ("Timeout", "TO"),
    "24": ("Pass Reception", "REC"),
    "26": ("Pass Interception Return", "INTR"),
    "29": ("Fumble Recovery (Opponent)", None),
    "32": ("Kickoff Return Touchdown", "TD"),
    "34": ("Punt Return Touchdown", "TD"),
    "36": ("Interception Return Touchdown", "TD"),
    "38": ("Blocked Field Goal Touchdown", "TD"),
    "39": ("Fumble Return Touchdown", "TD"),
    "52": ("Punt", "PUNT"),
    "53": ("Kickoff", "K"),
    "59": ("Field Goal Good", "FG"),
    "60": ("Field Goal Missed", "FGM"),
    "63": ("Interception", "INT"),
    "65": ("End of Half", "EH"),
    "66": ("End of Game", "EG"),
    "67": ("Passing Touchdown", "TD"),
    "68": ("Rushing Touchdown", "TD"),
    "69": ("Fumble", "F"),
}

#: Yahoo ``playTypeId`` values that ESPN folds into the touchdown they follow.
_PAT_TYPES = frozenset({"EXTRA_POINT_ATTEMPT", "TWO_POINT_PASS", "TWO_POINT_RUSH", "TWO_POINT_ATTEMPT"})
#: ESPN ``type.text`` values that stop the clock rather than describing a snap. The end state of
#: the play *before* one of these is the next real snap's spot, not the stoppage row's.
_STOPPAGE = frozenset({"Timeout", "End Period", "End of Half", "End of Game"})
#: ESPN type ids on which the offense keeps the ball where it left it, so a play with no next
#: snap still has a derivable end spot (``start - statYardage``). Every other type either
#: changes possession or is a kick, where the yardage says nothing about the next spot.
_KEEPS_THE_BALL = frozenset({"3", "5", "7", "24"})

_FG_YARDS_RE = re.compile(r"(?i)\b(\d{1,2})[- ]yard field goal")
_RECOVERED_RE = re.compile(r"\[(ncaaf\.p\.\d+)\] recovered fumble")
_PAT_GOOD_RE = re.compile(r"(?i)\bmade PAT\b|\bPAT is good\b")
_TWO_POINT_GOOD_RE = re.compile(r"(?i)2pt attempt converted")


def _end_of_period_type_id(text: str, period: int | None) -> str:
    """Yahoo's five end-of-period texts -> ESPN's three end types."""
    low = text.lower()
    if "game" in low:
        return "66"
    if "half" in low or period == 2:
        return "65"
    return "2"


def _fumble_type_id(play: Mapping[str, Any], text: str, player_team: Mapping[str, str], scoring: bool) -> str:
    """Own vs opponent fumble recovery, from the recovering player's team."""
    match = _RECOVERED_RE.search(str(play.get("text") or ""))
    recovered_by = player_team.get(match.group(1)) if match else None
    own = recovered_by is None or recovered_by == play.get("teamId")
    if scoring:
        return "39"
    return "9" if own else "29"


def _kick_type_id(kind: str, score_type: str, low: str) -> str | None:
    touchdown = score_type == "TOUCHDOWN"
    if kind == "FIELD_GOAL_ATTEMPT":
        if touchdown:
            return "38"
        if score_type == "FIELD_GOAL":
            return "59"
        return "18" if "block" in low else "60"
    if kind == "PUNT":
        return "34" if touchdown else "52"
    if kind == "KICKOFF":
        return "32" if touchdown else "53"
    return None


def _scrimmage_type_id(kind: str, touchdown: bool) -> str:
    if kind == "SACK":
        return "7"
    if kind in ("PASS_INCOMPLETE", "SPIKE"):
        return "3"
    if kind == "PASS":
        return "67" if touchdown else "24"
    if kind == "RUSH":
        return "68" if touchdown else "5"
    # An unmapped Yahoo kind must not silently become a snap: Penalty is the processor's own
    # neutral row (no rush/pass/kick flags fire on it), which is what an unknown row deserves.
    return "8"


def _type_id(play: Mapping[str, Any], text: str, player_team: Mapping[str, str]) -> str:
    """The ESPN ``type.id`` for one Yahoo play row.

    Scoring rows are typed from ``scoringPlayInfo`` rather than the text: a touchdown scored by
    the team that did **not** snap the ball (a pick six, a fumble return) is a different ESPN
    type from the same play kind without the score, and typing it off possession alone would
    both mislabel it and, through :func:`_fill_end_state`, flip its end spot 100 yards.
    """
    kind = str(play.get("playTypeId") or "")
    info = play.get("scoringPlayInfo") or {}
    score_type = str(info.get("scoreTypeId") or "")
    touchdown = score_type == "TOUCHDOWN"
    low = text.lower()
    ruling = _administrative_or_safety_type(kind, score_type, text, play.get("period"))
    if ruling is not None:
        return ruling
    kick = _kick_type_id(kind, score_type, low)
    if kick is not None:
        return kick
    if kind == "PASS_INTERCEPTED":
        return "36" if touchdown else "63"
    if kind == "FUMBLE" or "recovered fumble" in low:
        return _fumble_type_id(play, text, player_team, touchdown)
    return _scrimmage_type_id(kind, touchdown)


def _administrative_or_safety_type(kind: str, score_type: str, text: str, period: int | None) -> str | None:
    """Stoppages take precedence over scores, and a safety overrides a penalty."""
    if kind == "END_OF_PERIOD":
        return _end_of_period_type_id(text, period)
    if kind == "TIMEOUT":
        return "21"
    if score_type == "SAFETY":
        return "20"
    if kind == "PENALTY":
        return "8"
    return None


def _point_after(play: Mapping[str, Any], text: str) -> dict[str, Any]:
    """ESPN's ``pointAfterAttempt`` for a Yahoo PAT row (``abbreviation`` + ``value`` are read)."""
    if str(play.get("playTypeId") or "").startswith("TWO_POINT"):
        good = bool(_TWO_POINT_GOOD_RE.search(text))
        return {
            "id": 62 if good else 63,
            "text": "Two Point Conversion Good" if good else "Two Point Attempt Failed",
            "abbreviation": "Two Point Conversion Good" if good else "Two Point Attempt Failed",
            "value": 2 if good else 0,
        }
    good = bool(_PAT_GOOD_RE.search(text))
    return {
        "id": 61 if good else 64,
        "text": "Extra Point Good" if good else "Extra Point Missed",
        "abbreviation": "Extra Point Good" if good else "Extra Point Missed",
        "value": 1 if good else 0,
    }


def _stat_yardage(play: Mapping[str, Any], type_id: str, text: str) -> int:
    """ESPN's ``statYardage``: Yahoo's ``yards``, except a field goal, which ESPN books as its distance."""
    if type_id in ("59", "60", "18", "38"):
        match = _FG_YARDS_RE.search(text)
        if match:
            return int(match.group(1))
    try:
        return int(play.get("yards") or 0)
    except (TypeError, ValueError):
        return 0


def _trailing_end(play: dict[str, Any], home_id: str) -> dict[str, Any]:
    """The end state of a play the feed states no next snap for, derived from its own yardage.

    Fires on the last row of every final and on the newest row of every live poll. Taking the
    play's own start -- which is what "the next snap, or myself" does -- says the ball never
    moved, so a 19-yard gain ends where it began and its EPA is computed against a spot no feed
    reports. Measured against the 30 captured ESPN summaries, that was 27 of the 89 rows where
    the two feeds put the ball in different places.

    On a plain scrimmage snap (:data:`_KEEPS_THE_BALL`) the offense keeps the ball, so the end
    spot is ``start - statYardage``. On a turnover or a kick the yardage says nothing about
    where the next team starts and the start spot is still the least-wrong answer, so those are
    left alone rather than guessed at.
    """
    start = play["start"]
    gained = int(play.get("statYardage") or 0) if play["type"]["id"] in _KEEPS_THE_BALL else 0
    to_endzone = start["yardsToEndzone"]
    if to_endzone is not None and gained:
        to_endzone = max(0, min(100, int(to_endzone) - gained))
    is_home = str(start["team"]["id"]) == str(home_id)
    return {
        "down": start["down"],
        "distance": start["distance"],
        "yardLine": start["yardLine"] if to_endzone is None else ((100 - to_endzone) if is_home else to_endzone),
        "yardsToEndzone": to_endzone,
        "team": {"id": start["team"]["id"]},
    }


def _fill_end_state(plays: list[dict[str, Any]], home_id: str, scoring_teams: Mapping[str, str]) -> None:
    """Fill every play's ``end`` from the **next** snap's start, across drive boundaries.

    Yahoo states no end state at all, so the next snap is it -- which is how ESPN builds its
    own, and why the search must not stop at a drive boundary: a punt ends in the receiving
    team's frame, on the first row of the next drive. Clock stoppages carry no state of their
    own and are skipped, so the end spot of the play before a timeout is the ball's real spot.

    Two rows instead take ESPN's own scoring convention, measured on the captured ESPN
    summaries: a **touchdown** ends at the goal line the scoring team was attacking
    (``down -1``, ``yardsToEndzone 0``) credited to **the team the feed says scored** -- the
    defense on a pick six, where crediting the offense would flip the spot 100 yards -- and a
    **made field goal** ends where it was kicked from (``down -1``, ``distance -1``, the kick's
    own spot) credited to the kicking team -- not at the ensuing kickoff, which is what the next
    snap would say. Read off the raw captured summaries: every made field goal in ESPN's own
    ``401628414`` payload carries ``end.yardsToEndzone == start.yardsToEndzone``.
    """
    for i, play in enumerate(plays):
        nxt = next((p["start"] for p in plays[i + 1 :] if p["type"]["text"] not in _STOPPAGE), None)
        type_id = play["type"]["id"]
        if play["scoringPlay"] and play["type"]["abbreviation"] == "TD":
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": 0,
                "yardLine": 100 if str(team) == str(home_id) else 0,
                "yardsToEndzone": 0,
                "team": {"id": team},
            }
            continue
        if type_id == "59":
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": -1,
                "yardLine": play["start"]["yardLine"],
                "yardsToEndzone": play["start"]["yardsToEndzone"],
                "team": {"id": team},
            }
            continue
        if nxt is None:
            play["end"] = _trailing_end(play, home_id)
            continue
        play["end"] = {
            "down": nxt["down"],
            "distance": nxt["distance"],
            "yardLine": nxt["yardLine"],
            "yardsToEndzone": nxt["yardsToEndzone"],
            "team": {"id": nxt["team"]["id"]},
        }


def _competitor(
    side: str,
    order: int,
    espn_team_id: str,
    team: Mapping[str, Any],
    score: Any,
    linescore: Sequence[Mapping[str, Any]],
    winner: bool,
) -> dict[str, Any]:
    """One ``header.competitions[0].competitors[]`` entry, home first.

    ``team.name`` is the mascot, and it must not be empty: the processor charges a ``Timeout``
    row to whichever club's name parts the text contains, and ``""`` is contained in every
    string, so an empty mascot charges every timeout to both clubs.
    """
    full_name = str(team.get("fullName") or "").strip()
    location = str(team.get("location") or team.get("displayName") or "").strip()
    mascot = full_name[len(location) :].strip() if full_name.startswith(location) else ""
    mascot = mascot or location or str(team.get("abbreviation") or "")
    return {
        "id": str(espn_team_id),
        "uid": f"s:20~l:23~t:{espn_team_id}",
        "order": order,
        "homeAway": side,
        "winner": bool(winner),
        "team": {
            "id": str(espn_team_id),
            "uid": f"s:20~l:23~t:{espn_team_id}",
            "location": location or mascot,
            "name": mascot,
            "nickname": team.get("displayName") or location,
            "abbreviation": team.get("abbreviation") or (mascot[:3].upper() if mascot else None),
            "displayName": full_name or location,
            "shortDisplayName": team.get("displayName") or mascot,
            "color": team.get("primaryColor"),
            "alternateColor": team.get("secondaryColor"),
            "logos": [],
        },
        "score": str(score if score is not None else 0),
        "linescores": [{"displayValue": str((q or {}).get("score") or 0)} for q in linescore or []],
        "record": [],
    }


def _drive(
    event_id: str, index: int, drive: Mapping[str, Any], plays: list[dict[str, Any]], abbr: str | None
) -> dict[str, Any]:
    """One ``drives.previous[]`` / ``drives.current`` entry; ESPN's drive id is ``{event}{1-based index}``."""
    result = drive.get("result")
    return {
        "id": f"{event_id}{index}",
        "description": f"{drive.get('numPlays')} plays, {drive.get('yards')} yards, {drive.get('duration')}",
        "team": {
            "shortDisplayName": abbr,
            "displayName": abbr,
            "name": abbr,
            "abbreviation": abbr,
        },
        "start": {
            "period": {"number": (plays[0]["period"]["number"] if plays else None), "type": "quarter"},
            "clock": {"displayValue": plays[0]["clock"]["displayValue"] if plays else "0:00"},
            "yardLine": _drive_start_yard_line(plays),
            "text": drive.get("yardLine"),
        },
        "end": {
            "period": {"number": (plays[-1]["period"]["number"] if plays else None), "type": "quarter"},
            "clock": {"displayValue": plays[-1]["clock"]["displayValue"] if plays else "0:00"},
            "yardLine": plays[-1]["end"]["yardLine"] if plays else None,
        },
        "timeElapsed": {"displayValue": drive.get("duration")},
        "yards": drive.get("yards"),
        "isScore": str(result or "").upper() in ("TD", "FG", "TOUCHDOWN", "FIELD GOAL"),
        "offensivePlays": drive.get("numPlays"),
        "result": result,
        "shortDisplayResult": result,
        "displayResult": result,
        "plays": plays,
    }


def _ordered_plays(game: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The game's play rows in ``playId`` order, without Yahoo's duplicate end-of-regulation row."""
    plays_raw = sorted(
        (p for p in (game.get("playByPlay") or []) if isinstance(p, dict) and p.get("playId") is not None),
        key=lambda p: p["playId"],
    )
    # Yahoo repeats the last regulation row as both "End of Regulation" and "End of Game"; ESPN
    # emits one. Drop the first of the pair so the play counts line up.
    texts = [str(p.get("text") or "") for p in plays_raw]
    return [
        p
        for i, p in enumerate(plays_raw)
        if not (
            texts[i].strip().lower() == "end of regulation"
            and i + 1 < len(texts)
            and texts[i + 1].strip().lower() == "end of game"
        )
    ]


def _fold_try(
    play: Mapping[str, Any],
    text: str,
    emitted: list[dict[str, Any]],
    last_touchdown: int | None,
    notes: list[str],
    play_ids: dict[str, str] | None,
) -> None:
    """Fold a PAT / two-point row into the touchdown it follows (text, ``pointAfterAttempt``, score)."""
    kind = str(play.get("playTypeId") or "")
    # ESPN folds the try into its touchdown: same play id, one text, one score step.
    # The try is NOT always the row right after the touchdown -- a timeout, a penalty
    # on the try or a replay review sits between them -- so this anchors on the newest
    # touchdown rather than on ``emitted[-1]``, which would hang ``pointAfterAttempt``
    # off a Timeout row and leave the touchdown stepping the scoreboard by 6.
    if last_touchdown is None:
        notes.append(f"play {play.get('playId')}: {kind} with no touchdown to fold into")
        return
    target = emitted[last_touchdown]
    if play_ids is not None:
        play_ids[str(play["playId"])] = target["id"]
    if text and text not in target["text"]:
        target["text"] = f"{target['text']} ({text})"
    target["pointAfterAttempt"] = _point_after(play, text)
    # the try's own score is the post-try one; carry it onto the touchdown and any row
    # between them, so the scoreboard never steps backwards
    for later in emitted[last_touchdown:]:
        later["homeScore"], later["awayScore"] = play.get("homeScore"), play.get("awayScore")


def _espn_play(
    play: Mapping[str, Any],
    text: str,
    type_id: str,
    team_id: str | None,
    home_id: str,
    event_id: str,
    scores: tuple[int, int],
) -> dict[str, Any]:
    """One ESPN ``drives[].plays[]`` row; ``end`` is filled later from the next snap (:func:`_fill_end_state`)."""
    label, abbreviation = ESPN_PLAY_TYPES[type_id]
    home_score, away_score = scores
    scoring = bool(play.get("isScoring"))
    to_endzone = play.get("yardsToEndzone")
    yard_line = None
    if to_endzone is not None and team_id is not None:
        yard_line = (100 - int(to_endzone)) if team_id == home_id else int(to_endzone)
    down = int(play.get("down") or 0)
    distance = int(play.get("distance") or 0)
    return {
        "id": f"{event_id}{int(play['playId']):04d}",
        "sequenceNumber": str(play["playId"]),
        "type": {"id": type_id, "text": label, "abbreviation": abbreviation},
        "text": text,
        "awayScore": away_score,
        "homeScore": home_score,
        "period": {"number": play.get("period")},
        "clock": {"displayValue": _clock(play.get("clock"))},
        "scoringPlay": scoring,
        "priority": scoring,
        "statYardage": _stat_yardage(play, type_id, text),
        "start": {
            "down": down,
            "distance": distance,
            "yardLine": yard_line,
            "yardsToEndzone": to_endzone,
            "downDistanceText": _down_distance_text(down, distance, to_endzone, play.get("yardLine")),
            "team": {"id": team_id},
        },
        "end": {},
    }


def _emit_plays(
    plays_raw: Sequence[Mapping[str, Any]],
    names: Mapping[str, str],
    player_team: Mapping[str, str],
    espn_by_yahoo: Mapping[str, str],
    ids: tuple[str, str],
    notes: list[str],
    play_ids: dict[str, str] | None,
) -> dict[Any, dict[str, Any]]:
    """Yahoo ``playId`` -> its ESPN play row, end state filled; a try is folded into its touchdown's row."""
    event_id, home_id = ids
    emitted: list[dict[str, Any]] = []
    by_play_id: dict[Any, dict[str, Any]] = {}
    scoring_teams: dict[str, str] = {}
    last_touchdown: int | None = None
    # Carried state. A single null in one of these turns pandas' json_normalize column into
    # float64 (the processor's incompletion UDF is declared Int64) and makes the processor
    # forward-fill possession itself, silently; carrying the last known value keeps every
    # column an integer, exactly as ESPN's own feed does on its stateless rows.
    last_team: str | None = None
    last_home_score, last_away_score = 0, 0
    unmapped_team_rows = 0
    for play in plays_raw:
        text = _text(play.get("text"), names)
        info = play.get("scoringPlayInfo") or {}
        if str(play.get("playTypeId") or "") in _PAT_TYPES:
            _fold_try(play, text, emitted, last_touchdown, notes, play_ids)
            continue
        type_id = _type_id(play, text, player_team)
        team_id = espn_by_yahoo.get(str(play.get("teamId")))
        if team_id is None:
            # Yahoo ships an occasional row credited to the placeholder club ``ncaaf.t.0``
            # ("Player incomplete pass"). Carry the previous row's possession rather than
            # emitting a null: a null start.team.id is what the processor forward-fills
            # anyway, but on the way it nulls start.yardLine and floats the whole column.
            team_id = last_team
            unmapped_team_rows += 1
        last_team = team_id or last_team
        scoring = bool(play.get("isScoring"))
        # The row's own score is the score BEFORE the try; scoringPlayInfo states the score
        # after the whole scoring sequence, which is what ESPN puts on the folded row.
        home_score = info.get("homeScore") if scoring and info else play.get("homeScore")
        away_score = info.get("awayScore") if scoring and info else play.get("awayScore")
        home_score = last_home_score if home_score is None else int(home_score)
        away_score = last_away_score if away_score is None else int(away_score)
        last_home_score, last_away_score = home_score, away_score
        espn_play = _espn_play(play, text, type_id, team_id, home_id, event_id, (home_score, away_score))
        scoring_team = espn_by_yahoo.get(str(info.get("scoringTeamId") or ""))
        if scoring_team:
            scoring_teams[espn_play["id"]] = scoring_team
        emitted.append(espn_play)
        by_play_id[play["playId"]] = espn_play
        if play_ids is not None:
            play_ids[str(play["playId"])] = espn_play["id"]
        if str(info.get("scoreTypeId") or "") == "TOUCHDOWN":
            last_touchdown = len(emitted) - 1

    if unmapped_team_rows:
        notes.append(
            f"{unmapped_team_rows} plays name a team id the header does not carry "
            "(Yahoo's ncaaf.t.0 placeholder): possession carried from the preceding play"
        )
    _fill_end_state(emitted, home_id, scoring_teams)
    return by_play_id


def _drive_owners(
    drives_raw: Sequence[Mapping[str, Any]], plays_raw: Sequence[Mapping[str, Any]], notes: list[str]
) -> dict[Any, Any]:
    # drives: Yahoo's own playList, with any row it lists nowhere (a PAT's neighbors, a
    # between-drives administrative row) attached to the drive that precedes it.
    owner: dict[Any, Any] = {}
    for drive in drives_raw:
        for pid in drive.get("playList") or []:
            owner[pid] = drive.get("driveId")
    last_owner = drives_raw[0].get("driveId") if drives_raw else None
    orphans = 0
    for play in plays_raw:
        pid = play["playId"]
        if pid not in owner:
            owner[pid] = last_owner
            orphans += 1
        last_owner = owner[pid]
    if orphans:
        notes.append(f"{orphans} plays fell outside the drive chart and were attached to the preceding drive")
    return owner


def _drive_chart(
    game: Mapping[str, Any],
    plays_raw: Sequence[Mapping[str, Any]],
    by_play_id: Mapping[Any, dict[str, Any]],
    ids: tuple[str, str, str],
    notes: list[str],
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """``(drives.previous, drives.current)`` from Yahoo's drive chart; ``current`` only while the game is live."""
    event_id, home_id, away_id = ids
    drives_raw = _provider_drives(game)
    owner = _drive_owners(drives_raw, plays_raw, notes)

    abbr_by_espn = {
        home_id: (game.get("homeTeam") or {}).get("abbreviation"),
        away_id: (game.get("awayTeam") or {}).get("abbreviation"),
    }
    grouped: dict[Any, list[dict[str, Any]]] = {}
    for play in plays_raw:
        emitted_play = by_play_id.get(play["playId"])
        if emitted_play is not None:
            grouped.setdefault(owner.get(play["playId"]), []).append(emitted_play)
    final = str(game.get("status") or "").upper().startswith("FINAL")
    drives: list[dict[str, Any]] = []
    for index, drive in enumerate(drives_raw, start=1):
        plays = grouped.get(drive.get("driveId")) or []
        if not plays:
            continue
        drives.append(_drive(event_id, index, drive, plays, abbr_by_espn.get(str(plays[0]["start"]["team"]["id"]))))
    current: dict[str, Any] | None = None
    if drives and not final:
        # a live payload's last drive is still open: it becomes ``drives.current`` so Game on
        # Paper renders it as the current drive and the processor still sees its plays. Its
        # last play keeps its own start as its end (there is no next snap yet).
        current = drives.pop()
        # the open drive has not ended, so it states no outcome -- whatever a stored payload
        # says. Nulled here rather than at build time, because the drive that becomes ``current``
        # is the last one that HAS plays, which is not always the last entry in the chart.
        current["result"] = current["shortDisplayResult"] = current["displayResult"] = "In Progress"
        current["isScore"] = False
        notes.append(f"game is {game.get('status')}: the open drive was moved to drives.current")
    return drives, current


def _yahoo_to_espn_summary(
    payload: Mapping[str, Any],
    idmap_row: Mapping[str, Any],
    *,
    odds: Mapping[str, Any] | None = None,
    play_ids: dict[str, str] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Project one Yahoo CFB game (final or in progress) onto an ESPN-summary-shaped dict.

    Args:
        payload: A shangrila ``playbookBoxscore`` / ``playbookBoxscorePoll`` body (the
            ``{"data": {"games": [...]}}`` envelope) or the game object itself.
        idmap_row: The game's id-map row
            (:data:`sportsdataverse.football.sources.idmap.GAME_SCHEMA`). ``espn_event_id``,
            ``home_espn_team_id`` and ``away_espn_team_id`` are required -- Yahoo's team ids are
            its own, and ``CFBPlayProcess`` casts ``team.id`` to ``int`` and uses it for logos,
            possession and the box score, so they must be ESPN's.
        odds: ``{gameSpread, overUnder, homeFavorite, gameSpreadAvailable, overUnderAvailable}`` (a stored closing
            line). Becomes the summary's one-provider ``pickcenter``; when None, Yahoo's own
            pregame line is used if it states one.
        play_ids: When given, filled with Yahoo ``playId`` (as text) -> the ESPN play id emitted for
            that row; a try maps to the touchdown it is folded into. The participants frame
            (:func:`.participants._yahoo_participants`) is keyed through it.

    Returns:
        ``(summary, notes)``.

        | item | type | description |
        |---|---|---|
        | summary | dict | An ESPN-summary-shaped payload: `header`, `drives.previous` (+ `drives.current` while the game is live), `gameInfo`, `pickcenter` and empty `boxscore` / passthrough arrays. Feed it to `espn_cfb_pbp(summary=)`. |
        | notes | list[str] | Adapter-side degradations worth surfacing in provenance: an unresolved player-name map, a PAT with no touchdown to fold into, plays credited to Yahoo's `ncaaf.t.0` placeholder whose possession was carried forward, plays outside the drive chart, and the open drive synthesized for a live game. |

    Raises:
        KeyError: ``idmap_row`` is missing ``espn_event_id`` or a team id.
        ValueError: the payload carries no game object, or states no home/away team id
            (possession could not be attributed to either club).

    Example:
        Adapt a stored Yahoo final and process it::

            import json
            from sportsdataverse.cfb import CFBPlayProcess
            from sportsdataverse.cfb.yahoo_pbp.to_espn_summary import _yahoo_to_espn_summary

            with open("yahoo_ncaaf.g.202609120069.json") as fh:
                payload = json.load(fh)
            row = {"espn_event_id": "401856674", "home_espn_team_id": "96", "away_espn_team_id": "333"}
            summary, notes = _yahoo_to_espn_summary(payload, row)
            proc = CFBPlayProcess(gameId=401856674, join_participants=False)
            proc.espn_cfb_pbp(summary=summary)
            result = proc.run_processing_pipeline()
    """
    game = dict(payload) if isinstance(payload, Mapping) and "playByPlay" in payload else _game_block(payload)
    if game is None:
        raise ValueError("payload carries no shangrila game object")
    notes: list[str] = []

    event_id = _id_text(idmap_row["espn_event_id"])
    home_id, away_id = _id_text(idmap_row["home_espn_team_id"]), _id_text(idmap_row["away_espn_team_id"])
    espn_by_yahoo = {str(game.get("homeTeamId")): home_id, str(game.get("awayTeamId")): away_id}
    if len(espn_by_yahoo) < 2 or "None" in espn_by_yahoo:
        # A null Yahoo team id must not become a dict KEY: with both sides null the mapping
        # collapses to one entry, every play's start.team.id is the same club and the whole
        # scoreboard is credited to one side -- silently, since the contract's all-null test
        # only fires at a null rate of 1.0.
        raise ValueError("payload states no home/away team id: possession cannot be attributed")

    names, player_team = _lineups(game)
    if not names:
        notes.append("no lineups in the payload: play text keeps Yahoo's [ncaaf.p.N] placeholders")

    plays_raw = _ordered_plays(game)
    by_play_id = _emit_plays(plays_raw, names, player_team, espn_by_yahoo, (event_id, home_id), notes, play_ids)
    drives, current = _drive_chart(game, plays_raw, by_play_id, (event_id, home_id, away_id), notes)

    return {
        "boxscore": {"teams": [], "players": []},
        "format": {"regulation": {"periods": int(len(game.get("regulationPeriods") or []) or 4)}},
        "gameInfo": {"venue": _venue(game), "attendance": None},
        "drives": {"previous": drives, **({"current": current} if current else {})},
        "leaders": [],
        "broadcasts": [],
        "predictor": {},
        "pickcenter": _pickcenter(odds or _odds_from_game(game, espn_by_yahoo, home_id)),
        "againstTheSpread": [],
        "odds": [],
        "winprobability": [],
        "header": _header(game, event_id, home_id, away_id),
        "scoringPlays": [],
        "videos": [],
        "standings": {},
    }, notes


def _header(game: Mapping[str, Any], event_id: str, home_id: str, away_id: str) -> dict[str, Any]:
    """The renderable ``header``: season / week / competitors / status, all from the payload."""
    home_score, away_score = game.get("homeScore"), game.get("awayScore")
    final = str(game.get("status") or "").upper().startswith("FINAL")
    return {
        "id": event_id,
        "uid": f"s:20~l:23~e:{event_id}",
        "season": {"year": game.get("season"), "type": 3 if str(game.get("seasonPhase") or "") == "POSTSEASON" else 2},
        "week": game.get("week"),
        "timeValid": True,
        "competitions": [
            {
                "id": event_id,
                "uid": f"s:20~l:23~e:{event_id}~c:{event_id}",
                "date": game.get("startTime"),
                "neutralSite": False,
                "conferenceCompetition": False,
                "boxscoreAvailable": False,
                "commentaryAvailable": False,
                "liveAvailable": False,
                "onWatchESPN": False,
                "recent": False,
                "boxscoreSource": "none",
                "playByPlaySource": "full",
                "status": _status(game),
                "competitors": [
                    _competitor(
                        "home",
                        0,
                        home_id,
                        game.get("homeTeam") or {},
                        home_score,
                        game.get("homeLineScore") or [],
                        final and (home_score or 0) > (away_score or 0),
                    ),
                    _competitor(
                        "away",
                        1,
                        away_id,
                        game.get("awayTeam") or {},
                        away_score,
                        game.get("awayLineScore") or [],
                        final and (away_score or 0) > (home_score or 0),
                    ),
                ],
            }
        ],
    }


def _current_cfb_seasons() -> tuple[int, ...]:
    """``(previous, current)`` CFB seasons -- the window the crosswalk asset is read over."""
    from sportsdataverse.cfb.cfb_schedule import most_recent_cfb_season

    season = int(most_recent_cfb_season())
    return (season - 1, season)


def _yahoo_adapter(league: str, espn_id: int, ctx: Any) -> Any:
    """Dispatch adapter for ``source="yahoo"`` (CFB). Registered in :mod:`...sources.dispatch`.

    Hands over to the next source (:class:`...dispatch.SourceUnavailable`) when the Yahoo game
    id cannot be resolved without inventing one, when the id map states no ESPN team ids, when
    the fetch fails or comes back without the shangrila envelope (a rate limit answers with a
    23-byte ``text/html`` body), when the body Yahoo serves echoes a **different** ``gameId``
    than the one asked for, and -- the case three of the five CFB sources answer with
    HTTP 200 -- when Yahoo returns a real game object carrying **no plays**: every FCS-hosted
    game, in every era, and every game before Yahoo's 2014 play floor.
    """
    from sportsdataverse.football.sources.dispatch import AdaptedGame, SourceUnavailable
    from sportsdataverse.football.sources.idmap import _odds_override_from_row

    row = dict(ctx.idmap_row or {})
    row.setdefault("espn_event_id", str(espn_id))
    payload = ctx.payload
    if payload is None:
        # Resolution runs only on the fetch path: an injected payload already IS the game, and
        # resolving anyway would make an offline replay read a release asset over the network.
        game_id, resolved_by = _resolve_game_id(espn_id, ctx.idmap_row, _current_cfb_seasons())
        if not game_id:
            raise SourceUnavailable(f"cfb {espn_id}: no yahoo_game_id in the id map and none computable")
        live = str((ctx.idmap_row or {}).get("status") or "").upper() not in ("FINAL", "FINAL_OVERTIME")
        try:
            payload = _fetch_playbook_boxscore(game_id, live=live)
        except Exception as exc:  # network / JSON -> the next source
            raise SourceUnavailable(f"yahoo playbookBoxscore fetch failed: {type(exc).__name__}: {exc}") from exc
    else:
        game_id, resolved_by = None, "payload"
    game = payload if isinstance(payload, Mapping) and "playByPlay" in payload else _game_block(payload)
    if game is None:
        # not a game payload at all: a 429's 23-byte text/html body, an error envelope, a
        # truncated response. Worth another try later; never parsed as an empty game.
        raise SourceUnavailable(f"cfb {espn_id}: yahoo returned no shangrila game object (rate limit or error body)")
    if not _has_plays(game):
        # checked BEFORE the id-map fields: "Yahoo does not cover this game" is a fact about
        # the source and is true whatever the row holds, and it is the message the fall-through
        # log should carry for every FCS-hosted game.
        raise SourceUnavailable(
            f"cfb {espn_id}: yahoo game {game_id or game.get('gameId')} carries no play-by-play "
            "(FCS-hosted, or before Yahoo's 2014 play floor)"
        )
    expected_id = game_id or _id_text(row.get("yahoo_game_id"))
    served_id = game.get("gameId")
    if expected_id and served_id and str(served_id) != str(expected_id):
        # On the fetch path the Yahoo id is a FORMULA, so a stale team number or a moved
        # kickoff resolves to a real game that is not this one; on the injected path the
        # caller picked the payload. Yahoo echoes the id it served, so either way the mismatch
        # is checkable -- and serving it would file another game's plays under this ESPN event.
        raise SourceUnavailable(f"cfb {espn_id}: yahoo served game {served_id}, not {expected_id}")
    # through _id_text first: a NaN id is truthy and pandas.NA raises on truthiness
    if not (_id_text(row.get("home_espn_team_id")) and _id_text(row.get("away_espn_team_id"))):
        raise SourceUnavailable(f"cfb {espn_id}: id-map row carries no ESPN team ids")

    odds = ctx.odds_override or _odds_override_from_row(ctx.idmap_row)
    play_ids: dict[str, str] = {}
    summary, notes = _yahoo_to_espn_summary(game, row, odds=odds, play_ids=play_ids)
    served = summary["drives"]["previous"] + [d for d in (summary["drives"].get("current"),) if d]
    if not any(d.get("plays") for d in served):
        # every play fell outside the drive chart, or the chart is empty: the contract would
        # fail on ``drives[].plays[]``; say why instead. Checked over BOTH groupings, since a
        # live game's only drive is the open one, which lives under ``current``.
        raise SourceUnavailable(f"cfb {espn_id}: yahoo drive chart carries no plays yet")
    participants = ctx.participants
    if participants is None:
        participants, part_notes = _participants_or_none(game, play_ids, int(espn_id))
        notes.extend(part_notes)
    return AdaptedGame(
        summary=summary,
        participants=participants,
        odds_override=ctx.odds_override,
        native_ids={
            "espn_event_id": str(espn_id),
            "yahoo_game_id": game_id or game.get("gameId"),
            "yahoo_id_resolved_by": resolved_by,
        },
        notes=notes,
    )


def _participants_or_none(
    game: Mapping[str, Any], play_ids: Mapping[str, str], espn_id: int
) -> tuple[Any | None, list[str]]:
    """The Yahoo participants frame (None when the text names no actor) and a note on what it could not read.

    A caller-supplied ``ctx.participants`` (ESPN athlete-id space) always wins over this one; the
    frame's ``{type}_player_id`` columns are null, since Yahoo ids are not ESPN ids. The frame is
    additive -- the game processes on the resolved text without it -- so a failure to build it is
    a note, never a lost game.
    """
    try:
        frame = _yahoo_participants(game, play_ids, espn_id)
        missed = _unassigned_placeholders(game, play_ids)
    except Exception as exc:  # noqa: BLE001 - additive frame; the text-only game still processes
        return None, [f"participants not built ({type(exc).__name__}: {exc}): names come from the text alone"]
    notes: list[str] = []
    if missed:
        notes.append(
            f"{missed} player placeholders matched no participant-role rule: their roles are not in participants"
        )
    return (frame if frame.height else None), notes


def _register_yahoo() -> None:
    """Register :func:`_yahoo_adapter` with the dispatcher (called on import)."""
    from sportsdataverse.football.sources.dispatch import _register

    _register("cfb", "yahoo")(_yahoo_adapter)


_register_yahoo()
