"""Shield play rows -> an ESPN-summary-shaped dict ``NFLPlayProcess`` consumes unchanged.

The second projection of the one Shield fetch and the one Shield parse (the first is
:func:`sportsdataverse.nfl.shield_pbp.build.shield_nfl_pbp`'s nflverse-shape frame). ESPN's
NFL play-by-play *is* the GSIS feed re-skinned -- the play ids are
``{espn_event_id}{shield playId}``, the text is Shield's ``playDescription`` minus its
``(mm:ss) `` prefix -- so this module owns only the re-skin: ESPN's play-type vocabulary,
ESPN's absolute yard line, the PAT folded into its touchdown, a renderable header, and the
drive grouping. Possession, field position, the running score and the drive bounds are read
off the parsed frame and the payload's own drive chart; nothing is re-derived here.

The output is validated by :func:`sportsdataverse.football.sources.contract._validate_summary`
and consumed through ``espn_nfl_pbp(summary=)``; the dispatcher registers it as
``source="shield"`` for the NFL (:mod:`sportsdataverse.football.sources.dispatch`).

Documented divergences from a real ESPN summary (measured, see the Stage 2 Phase 3 gate):

* Shield emits no separate PAT row, so ``pointAfterAttempt`` rides on the touchdown play --
  which is exactly what ESPN does.
* ``yardsAfterCatch`` sits on the same plays as ESPN's (every charted completion, 2015 on in the committed
  games, but not one with a lateral) but is Shield's own charting:
  on 2026 CLE-JAX 28 of 34 are equal, and the rest are 1 to 7 yards apart.
* Shield renumbers no timeouts, so timeout play ids are Shield's, not ESPN's (ESPN's own
  timeout ids do not line up with the GSIS ones either).
* The play id is **always** ``{espn_event_id}{shield playId}`` and is never null, but it only
  *equals* ESPN's id from the **2014** season on. The Stage 3 coverage study measured the
  id-join rate against ESPN at ~1.00 for 2014+, 0.46-0.76 for 2005-2013 (ESPN truncates its
  own play list) and ~0.04 for 2002-2004 (ESPN used its own sequence there). A pre-2014 game
  therefore gets a note saying so: the ids stay stable and unique for Game on Paper, they just
  cannot be joined to an ESPN-sourced frame.
* ``boxscore`` is filled from Shield's own player/team statistics endpoints when the caller
  supplies them (``player_stats=`` / ``team_stats=``; see :mod:`...shield_pbp.box`), and is
  empty otherwise. ESPN athlete ids come from the ``gsis_id -> espn_id`` players crosswalk; a
  gsis id the crosswalk does not carry keeps a **null** athlete id, so
  ``__attach_player_ids`` skips it rather than resolving it to the wrong player.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import polars as pl

from sportsdataverse._codegen_runtime import _id_text
from sportsdataverse.nfl.shield_pbp.game_id import _RELOCATED
from sportsdataverse.nfl.shield_pbp.live import game_phase, is_final
from sportsdataverse.nfl.shield_pbp.parse import _GAMEBOOK_TO_NFLVERSE, _SCORING_POINTS, _impute_clock

#: ESPN NFL ``type.id`` -> ``(type.text, type.abbreviation)``. Enumerated from every ESPN
#: NFL summary in ``nfl-raw/nfl/espn`` for 2025-2026 (582 crosswalked games, 33 distinct
#: types); ESPN itself ships a null ``abbreviation`` on the six types mapped to ``None``.
ESPN_PLAY_TYPES: Dict[str, Tuple[str, Optional[str]]] = {
    "2": ("End Period", "EP"),
    "3": ("Pass Incompletion", None),
    "5": ("Rush", "RUSH"),
    "7": ("Sack", None),
    "8": ("Penalty", "PEN"),
    "9": ("Fumble Recovery (Own)", None),
    "17": ("Blocked Punt", "BP"),
    "18": ("Blocked Field Goal", "BFG"),
    "20": ("Safety", "SF"),
    "21": ("Timeout", "TO"),
    "24": ("Pass Reception", "REC"),
    "26": ("Pass Interception Return", "INTR"),
    "29": ("Fumble Recovery (Opponent)", None),
    "30": ("Muffed Punt Recovery (Opponent)", None),
    "32": ("Kickoff Return Touchdown", "TD"),
    "34": ("Punt Return Touchdown", "TD"),
    "36": ("Interception Return Touchdown", "TD"),
    "37": ("Blocked Punt Touchdown", "TD"),
    "38": ("Blocked Field Goal Touchdown", "TD"),
    "39": ("Fumble Return Touchdown", "TD"),
    "52": ("Punt", "PUNT"),
    "53": ("Kickoff", "K"),
    "59": ("Field Goal Good", "FG"),
    "60": ("Field Goal Missed", "FGM"),
    "65": ("End of Half", "EH"),
    "66": ("End of Game", "EG"),
    "67": ("Passing Touchdown", "TD"),
    "68": ("Rushing Touchdown", "TD"),
    "74": ("Official Timeout", "Off TO"),
    "75": ("Two-minute warning", "2Min Warn"),
    "79": ("End of Regulation", "ER"),
    "80": ("Sack Opp Fumble Recovery", "SFOP"),
}

#: ESPN team id -> (nflverse abbreviation, primary, alternate hex color). The colors style
#: Game on Paper's header; the abbreviation is the reverse lookup that turns an nflverse
#: schedule row into ESPN team ids when no id map is available (Game on Paper calls dispatch
#: with the ESPN event id alone).
# ponytail: static snapshot of the 32 franchises keyed by ESPN's own franchise id, which is
# stable across relocations. If a rebrand ever moves a color, add the column to the id map's
# TEAM_SCHEMA rather than growing this table.
_ESPN_TEAMS: Dict[str, Tuple[str, str, str]] = {
    "1": ("ATL", "a71930", "000000"),
    "2": ("BUF", "00338d", "d50a0a"),
    "3": ("CHI", "0b162a", "c83803"),
    "4": ("CIN", "fb4f14", "000000"),
    "5": ("CLE", "311d00", "ff3c00"),
    "6": ("DAL", "002a5c", "b0b7bc"),
    "7": ("DEN", "0a2343", "fc4c02"),
    "8": ("DET", "0076b6", "b0b7bc"),
    "9": ("GB", "204e32", "ffb612"),
    "10": ("TEN", "002c5f", "a71930"),
    "11": ("IND", "003b75", "ffffff"),
    "12": ("KC", "e31837", "ffb81c"),
    "13": ("LV", "000000", "a5acaf"),
    "14": ("LAR", "003594", "ffd100"),
    "15": ("MIA", "008e97", "fc4c02"),
    "16": ("MIN", "4f2683", "ffc62f"),
    "17": ("NE", "002a5e", "c60c30"),
    "18": ("NO", "d3bc8d", "000000"),
    "19": ("NYG", "0b2265", "a71930"),
    "20": ("NYJ", "115740", "ffffff"),
    "21": ("PHI", "004c54", "a5acaf"),
    "22": ("ARI", "97233f", "000000"),
    "23": ("PIT", "ffb612", "101820"),
    "24": ("LAC", "0080c6", "ffc20e"),
    "25": ("SF", "aa0000", "b3995d"),
    "26": ("SEA", "002244", "69be28"),
    "27": ("TB", "d50a0a", "34302b"),
    "28": ("WSH", "5a1414", "ffb612"),
    "29": ("CAR", "0085ca", "101820"),
    "30": ("JAX", "007487", "d7a22a"),
    "33": ("BAL", "29126f", "9e7c0c"),
    "34": ("HOU", "03202f", "a71930"),
}

#: nflverse (and historical) club abbreviation -> ESPN franchise id. Relocations keep the id.
#: ``_ESPN_TEAMS`` holds **ESPN's** abbreviation, which is not always nflverse's (``LAR`` vs
#: ``LA``, ``WSH`` vs ``WAS``), so both spellings are listed here explicitly -- the values this
#: map is looked up with come from the nflverse schedule.
_ESPN_TEAM_ID_BY_ABBR: Dict[str, str] = {
    **{abbr: espn_id for espn_id, (abbr, _p, _a) in _ESPN_TEAMS.items()},
    "OAK": "13",
    "LV": "13",
    "STL": "14",
    "LA": "14",
    "LAR": "14",
    "SD": "24",
    "LAC": "24",
    "WSH": "28",
    "WAS": "28",
}


def _espn_abbr(idmap_row: Mapping[str, Any], side: str, espn_team_id: str) -> Optional[str]:
    """The club's **ESPN** abbreviation: the id map's era-correct one, else the franchise table.

    The Data API's id-map row is :data:`...idmap.GAME_SCHEMA` and carries no ``home_team`` /
    ``away_team`` sub-row, so without a fallback that leg of dispatch's cascade reached
    :func:`_competitor`'s ``mascot[:3]`` and put an invented abbreviation ("BIL", "LIO") in the
    header -- and, worse, handed ``_nfl_timeout_side`` a name tuple with no abbreviation in it,
    which charges no timeout to either club (measured: 0 of 8 timeout rows charged, against 8 of
    8 with the sub-rows). ``_ESPN_TEAMS`` is keyed by ESPN's franchise id, which survives a
    relocation, so the fallback is only ever out of date on the club's *era* name.
    """
    stated = ((idmap_row.get(f"{side}_team") or {}) or {}).get("espn_abbr")
    return stated or _ESPN_TEAMS.get(str(espn_team_id), (None,))[0]


#: Shield ``seasonType`` -> ESPN ``header.season.type``.
_SEASON_TYPE = {"PRE": 1, "REG": 2, "POST": 3, "PRO": 4}

#: Shield ``playType`` values that never become an ESPN play row: the feed's synthetic
#: game marker, a free-text note, and the PAT tries ESPN folds into the touchdown.
_SKIP_PLAY_TYPES = frozenset({"GAME_START", "COMMENT"})
_PAT_PLAY_TYPES = frozenset({"XP_KICK", "PAT2"})

_CLOCK_PREFIX_RE = re.compile(r"^\(\d{0,2}:\d{2}\)\s*")
_WHITESPACE_RE = re.compile(r"\s+")
#: ESPN ``type.text`` values that are clock stoppages, not snaps (``nfl.model_vars``).
_CLOCK_STOPPAGE = frozenset(
    {"Timeout", "Official Timeout", "Two-minute warning", "End Period", "End of Half", "End of Game"}
)
_TIMEOUT_CHARGED_RE = re.compile(r"(?i)\btimeout\s*#\s*\d+\s*(?:by\s+)?[A-Z]{2,3}\b")
_TWO_MINUTE_RE = re.compile(r"(?i)^\s*(?:two|2)[- ]minute warning\.?\s*$")
_ORDINAL = {1: "1st", 2: "2nd", 3: "3rd", 4: "4th"}
_CLOCK_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def _clock(clock: Optional[str]) -> str:
    """Shield ``"05:55"`` -> ESPN ``"5:55"`` -- ESPN never zero-pads the minutes."""
    match = _CLOCK_RE.match((clock or "").strip())
    return f"{int(match.group(1))}:{match.group(2)}" if match else "0:00"


def _text(description: Optional[str]) -> str:
    """Shield ``playDescription`` -> ESPN ``text``: drop the ``(mm:ss) `` prefix, flatten whitespace."""
    # ESPN drops the feed's newline outright ("...(N.Smith).PENALTY on PHI-..."), it does not
    # turn it into a space -- and the duplicate-text filter compares whole strings.
    flat = _WHITESPACE_RE.sub(" ", (description or "").replace("\r", "").replace("\n", "")).strip()
    return _CLOCK_PREFIX_RE.sub("", flat).strip()


def _abs_yard_line(yard_line: Optional[str], home_abbr: Optional[str]) -> Optional[int]:
    """Shield ``"JAX 28"`` -> ESPN ``yardLine``: yards from the **home** team's goal line.

    ESPN's ``yardLine`` is one absolute field coordinate shared by both teams (verified on
    every 2025 crosswalked game), while ``yardsToEndzone`` is relative to ``start.team``.
    The side abbreviation is normalized out of the feed's gamebook scheme first
    (``LAR`` -> ``LA``), exactly as the parser does for ``yardline_100``.
    """
    if not yard_line or not home_abbr:
        return None
    text = yard_line.strip()
    if text == "50":
        return 50
    parts = text.rsplit(" ", 1)
    if len(parts) != 2:
        return None
    side, number = parts
    side = _GAMEBOOK_TO_NFLVERSE.get(side, side)
    side = _RELOCATED.get(side, side)  # the parsed home_team is the current abbreviation, the text the old one
    try:
        yards = int(number)
    except ValueError:
        return None
    return yards if side == home_abbr else 100 - yards


def _to_endzone(yard_line: Optional[int], team_id: Optional[str], home_id: str) -> Optional[int]:
    """ESPN ``yardsToEndzone`` for ``team_id`` from the absolute ``yardLine``."""
    if yard_line is None or team_id is None:
        return None
    return 100 - yard_line if str(team_id) == str(home_id) else yard_line


def _down_distance_text(down: int, distance: int, goal_to_go: bool, yard_line: Optional[str]) -> Optional[str]:
    """``"1st & 10 at JAX 30"`` -- the only ``downDistanceText`` the processor reads (its ``goal`` test)."""
    if not down:
        return None
    label = _ORDINAL.get(int(down), f"{int(down)}th")
    togo = "Goal" if goal_to_go else str(int(distance or 0))
    return f"{label} & {togo}" + (f" at {yard_line}" if yard_line else "")


#: ESPN ``drive.result``: the uppercase abbreviation of ``displayResult``, comma-joined.
_DRIVE_RESULT_ABBR = {
    "Touchdown": "TD",
    "Field Goal": "FG",
    "Interception": "INT",
    "Safety": "SF",
}


def _drive_result(display_result: Optional[str]) -> Optional[str]:
    """``"Interception"`` -> ``"INT"``; a comma-joined result abbreviates each part."""
    if not display_result:
        return None
    parts = [p.strip() for p in display_result.split(",")]
    return ", ".join(_DRIVE_RESULT_ABBR.get(p, p.upper()) for p in parts)


def _stat_yardage(play_type: str, play: Mapping[str, Any], row: Mapping[str, Any]) -> int:
    """ESPN's ``statYardage`` for one row, from whichever Shield field ESPN actually mirrors.

    Measured over 25 crosswalked 2025-2026 games, agreement with ESPN per play type: the
    **return** yards on a kickoff (.873) or punt (.901) -- ESPN books the return, not the
    kick -- and on an interception; the parser's stat-summed yardage on a scrimmage play (pass/rush/sack, .98); the
    feed's own ``yardsGained`` on a field goal (.83), a penalty-only row (.97) and everything
    else. The wrong pick is not cosmetic: ``statYardage`` is the official yardage for a plain
    play, the ``downs_turnover`` test and the ``qb_epa`` re-spot.
    """
    if play_type in ("KICK_OFF", "PUNT"):
        return int(row.get("return_yards") or 0)
    if row.get("interception"):
        return int(row.get("return_yards") or 0)
    if row.get("incomplete_pass") and row.get("penalty"):
        # mostly intentional grounding: the parser's yardage is nflfastR's 0, the feed's is the loss ESPN books
        return int(play.get("yardsGained") or 0)
    if play_type in ("PASS", "RUSH", "SACK") and row.get("yards_gained") is not None:
        return int(row["yards_gained"])
    return int(play.get("yardsGained") or 0)


def _timeout_type_id(text: str) -> str:
    """``21`` (team timeout), ``75`` (two-minute warning) or ``74`` (official timeout)."""
    if _TWO_MINUTE_RE.match(text):
        return "75"
    return "21" if _TIMEOUT_CHARGED_RE.search(text) else "74"


def _quarter_end_type_id(quarter: Optional[int], has_overtime: bool) -> str:
    """``END_QUARTER`` -> ESPN's three different end-of-period types."""
    if quarter == 2:
        return "65"  # End of Half
    if quarter == 4:
        return "79" if has_overtime else "66"  # End of Regulation / End of Game
    return "2"  # End Period


def _touchdown_type_id(play_type: str, row: Mapping[str, Any], text: str) -> str:
    """ESPN ``type.id`` for a Shield row whose ``scoringPlayType`` is ``TOUCHDOWN``."""
    if play_type == "PUNT":
        return "37" if "BLOCKED" in text.upper() else "34"
    if play_type == "KICK_OFF":
        return "39" if row.get("fumble_lost") else "32"
    if play_type == "FIELD_GOAL":
        return "38"
    if play_type == "SACK":
        return "80"
    if row.get("interception"):
        return "36"
    if row.get("fumble_lost"):
        return "39"
    if row.get("rush_touchdown") or play_type == "RUSH":
        return "68"
    return "67"


def _kick_type_id(play_type: str, row: Mapping[str, Any], text: str) -> str | None:
    fumble_lost, fumble = row.get("fumble_lost"), row.get("fumble")
    if play_type == "FIELD_GOAL" or row.get("field_goal_attempt"):
        if row.get("field_goal_made"):
            return "59"
        return "18" if row.get("field_goal_blocked") else "60"
    if play_type == "PUNT" or row.get("punt_attempt"):
        if "BLOCKED" in text.upper():
            return "17"
        if fumble_lost:
            return "30" if "MUFF" in text.upper() else "29"
        return "9" if fumble else "52"
    if play_type == "KICK_OFF" or row.get("kickoff_attempt"):
        return "53"
    return None


def _scrimmage_type_id(play_type: str, row: Mapping[str, Any], text: str) -> Optional[str]:
    """ESPN ``type.id`` for a non-scoring scrimmage / special-teams row, or None if undecidable."""
    kick_type = _kick_type_id(play_type, row, text)
    if kick_type is not None:
        return kick_type
    fumble_lost, fumble = row.get("fumble_lost"), row.get("fumble")
    if play_type == "SACK" or row.get("sack"):
        if fumble_lost:
            return "80"
        return "9" if fumble else "7"
    if row.get("interception"):
        return "26"
    if row.get("pass_attempt"):
        if fumble_lost:
            return "29"
        if fumble:
            return "9"
        return "24" if row.get("complete_pass") else "3"
    if row.get("rush_attempt"):
        if fumble_lost:
            return "29"
        return "9" if fumble else "5"
    return None


def _espn_type(play: Mapping[str, Any], row: Mapping[str, Any], text: str, has_overtime: bool) -> dict[str, Any]:
    """The ESPN ``type`` object (``id`` / ``text`` / ``abbreviation``) for one Shield play.

    Game on Paper dereferences ``type.id`` and ``type.abbreviation`` unguarded, so both keys
    are always present -- ``abbreviation`` is null on the six types ESPN itself leaves null.
    """
    play_type = play.get("playType") or "UNSPECIFIED"
    scoring = play.get("scoringPlayType") or "UNSPECIFIED"
    if play_type == "TIMEOUT":
        type_id = _timeout_type_id(text)
    elif play_type == "END_GAME":
        type_id = "66"
    elif play_type == "END_QUARTER":
        type_id = _quarter_end_type_id(play.get("quarter"), has_overtime)
    elif scoring == "SAFETY":
        type_id = "20"
    elif scoring == "TOUCHDOWN":
        type_id = _touchdown_type_id(play_type, row, text)
    else:
        type_id = _scrimmage_type_id(play_type, row, text) or "8"
    label, abbreviation = ESPN_PLAY_TYPES[type_id]
    return {"id": type_id, "text": label, "abbreviation": abbreviation}


def _point_after(row: Mapping[str, Any]) -> Optional[dict[str, Any]]:
    """ESPN's ``pointAfterAttempt`` for a folded PAT row (``abbreviation`` + ``value`` are what is read)."""
    if row.get("two_point_attempt"):
        good = row.get("two_point_conv_result") == "success"
        return {
            "id": 62 if good else 63,
            "text": "Two Point Pass Good" if good else "Two Point Attempt Failed",
            "abbreviation": "Two Point Conversion Good" if good else "Two Point Attempt Failed",
            "value": 2 if good else 0,
        }
    result = row.get("extra_point_result")
    if result is None and not row.get("extra_point_attempt"):
        return None
    good = result == "good"
    blocked = result == "blocked"
    return {
        "id": 61 if good else 64,
        "text": "Extra Point Good" if good else "Extra Point Missed",
        "abbreviation": "Extra Point Good" if good else ("Extra Point Blocked" if blocked else "Extra Point Missed"),
        "value": 1 if good else 0,
    }


def _team_names(shield_team: Mapping[str, Any], abbreviation: Optional[str]) -> tuple[str, str, str, str]:
    """``(abbreviation, location, mascot, name_alt)`` -- the tuple the timeout-side parser wants."""
    location, mascot = _split_name(shield_team, abbreviation)
    return (abbreviation or mascot, location, mascot, location)


def _split_name(shield_team: Mapping[str, Any], abbreviation: Optional[str]) -> tuple[str, str]:
    """``"Jacksonville Jaguars"`` -> ``("Jacksonville", "Jaguars")``.

    Every NFL club's mascot is a single token ("49ers", "Commanders"), so the split is exact.
    A payload with no ``fullName`` degrades to the abbreviation rather than an empty mascot --
    an empty ``team.name`` makes every Timeout row match both teams (contract ``_check_values``).
    """
    full_name = str(shield_team.get("fullName") or "").strip()
    location, _, mascot = full_name.rpartition(" ")
    mascot = mascot or (abbreviation or "")
    return location or mascot, mascot


def _competitor(
    side: str,
    order: int,
    espn_team_id: str,
    shield_team: Mapping[str, Any],
    abbreviation: Optional[str],
    score: Mapping[str, Any],
    winner: Optional[bool],
    has_possession: bool,
) -> dict[str, Any]:
    """One ``header.competitions[0].competitors[]`` entry, home first."""
    full_name = str(shield_team.get("fullName") or "").strip()
    location, mascot = _split_name(shield_team, abbreviation or espn_team_id)
    _abbr, primary, alternate = _ESPN_TEAMS.get(str(espn_team_id), ("", "000000", "ffffff"))
    quarters = [score.get(f"q{q}") for q in (1, 2, 3, 4)]
    if score.get("ot"):
        quarters.append(score.get("ot"))
    return {
        "id": str(espn_team_id),
        "uid": f"s:20~l:28~t:{espn_team_id}",
        "order": order,
        "homeAway": side,
        "winner": bool(winner),
        "team": {
            "id": str(espn_team_id),
            "uid": f"s:20~l:28~t:{espn_team_id}",
            "location": location,
            "name": mascot,
            "nickname": mascot,
            "abbreviation": abbreviation or mascot[:3].upper(),
            "displayName": full_name or f"{location} {mascot}".strip(),
            "shortDisplayName": mascot,
            "color": primary,
            "alternateColor": alternate,
            "logos": [],
        },
        "score": str(score.get("total") if score.get("total") is not None else 0),
        "linescores": [{"displayValue": str(q if q is not None else 0)} for q in quarters],
        "possession": bool(has_possession),
        "record": [],
    }


_STATUS_BY_PHASE = {
    "FINAL": ("3", "STATUS_FINAL", "post", True, "Final"),
    "FINAL_OVERTIME": ("3", "STATUS_FINAL", "post", True, "Final/OT"),
    "HALFTIME": ("23", "STATUS_HALFTIME", "in", False, "Halftime"),
    "INGAME": ("2", "STATUS_IN_PROGRESS", "in", False, "In Progress"),
    "PREGAME": ("1", "STATUS_SCHEDULED", "pre", False, "Scheduled"),
}


def _status(summary: Mapping[str, Any], phase: Optional[str], period: Optional[int]) -> dict[str, Any]:
    """``header.competitions[0].status`` -- the only freshness signal Shield gives is ``summary.phase``."""
    type_id, name, state, completed, description = _STATUS_BY_PHASE.get(
        str(phase or ""), ("1", "STATUS_SCHEDULED", "pre", False, "Scheduled")
    )
    clock = _clock(summary.get("clock")) if summary.get("clock") else None
    detail = description
    if state == "in" and name != "STATUS_HALFTIME" and period:
        detail = f"{clock} - {_ORDINAL.get(period, str(period))}" if period <= 4 else f"{clock} - OT"
    return {
        "clock": 0.0,
        "displayClock": clock or "0:00",
        "period": period or 0,
        "type": {
            "id": type_id,
            "name": name,
            "state": state,
            "completed": completed,
            "description": description,
            "detail": detail,
            "shortDetail": detail,
        },
        # Shield's own phase, verbatim: a live consumer needs HALFTIME and FINAL_OVERTIME,
        # neither of which survives the ESPN status vocabulary.
        "shieldPhase": phase,
    }


def _pickcenter(odds: Optional[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The stored closing line as a one-provider ``pickcenter`` array (the offline odds path)."""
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


def _drive_index(sequences: Sequence[float], play_seq: Optional[float]) -> int:
    """1-based ESPN drive index for a play: the last drive that started at or before it.

    Exact on every crosswalked 2025 play that exists in both feeds (6,323/6,323): ESPN's
    drive id is ``{espn_event_id}{index}`` and its grouping is this rule, which puts a
    kickoff at the head of the receiving team's drive and a PAT at the tail of the
    scoring one.
    """
    index = 1
    for i, start in enumerate(sequences):
        if play_seq is not None and start <= play_seq:
            index = i + 1
    return index


@dataclass(frozen=True)
class _Game:
    """Chronological Shield rows and the crosswalks used to project a single game."""

    event_id: str
    home_id: str
    away_id: str
    abbrs: Mapping[str, str | None]
    rows: Mapping[Any, dict[str, Any]]
    home_abbr: str | None
    away_abbr: str | None
    drives_raw: Sequence[Mapping[str, Any]]
    drive_starts: Sequence[float]
    plays_raw: Sequence[Mapping[str, Any]]
    has_overtime: bool
    shield_team_ids: Mapping[Any, str]
    home_names: tuple[str, str, str, str]
    away_names: tuple[str, str, str, str]

    def clock(self, index: int) -> str:
        # ESPN stamps a scoring play with the clock the score went up at -- the *next* row's
        # snap clock -- while every other row carries its own. (Measured on the crosswalked
        # 2025 finals: the only rows whose clock disagrees are the scoring ones.)
        play = self.plays_raw[index]
        clock = play.get("clockTime")
        if play.get("playScored") and index + 1 < len(self.plays_raw):
            following = self.plays_raw[index + 1]
            if following.get("clockTime") and following.get("quarter") == play.get("quarter"):
                clock = following["clockTime"]
        return _clock(_impute_clock(clock, play.get("playDescription")))


def _game_context(
    game_detail: Mapping[str, Any],
    game: Mapping[str, Any],
    idmap_row: Mapping[str, Any],
    parsed: pl.DataFrame | None,
    notes: list[str],
) -> _Game:
    event_id = _id_text(idmap_row["espn_event_id"])
    home_id, away_id = _id_text(idmap_row["home_espn_team_id"]), _id_text(idmap_row["away_espn_team_id"])
    if not (home_id and away_id):  # a "" abbrs key would credit both clubs' plays to one
        raise ValueError("id-map row states no ESPN team ids: possession cannot be attributed")
    abbrs = {
        home_id: _espn_abbr(idmap_row, "home", home_id),
        away_id: _espn_abbr(idmap_row, "away", away_id),
    }

    if parsed is None:
        from sportsdataverse.nfl.shield_pbp.build import shield_nfl_pbp

        parsed = shield_nfl_pbp(game_detail=dict(game_detail), enrich=False)
    rows: dict[Any, dict[str, Any]] = {}
    home_abbr = away_abbr = None
    if parsed is not None and parsed.height:
        home_abbr, away_abbr = parsed.item(0, "home_team"), parsed.item(0, "away_team")
        rows = {r["play_id"]: r for r in parsed.to_dicts() if r.get("play_id") is not None}

    summary_block = game.get("summary") or {}
    drive_chart = game.get("driveChart") or {}
    drives_raw = [d for d in (drive_chart.get("drives") or []) if d.get("startedPlaySequenceNumber") is not None]
    drives_raw.sort(key=lambda d: d["startedPlaySequenceNumber"])
    drive_starts = [float(d["startedPlaySequenceNumber"]) for d in drives_raw]

    plays_raw = [p for p in (drive_chart.get("plays") or []) if not p.get("playDeleted")]
    plays_raw.sort(key=lambda p: p.get("playSequenceNumber") or 0)
    has_overtime = any((p.get("quarter") or 0) >= 5 for p in plays_raw)

    # A null ``teamId`` must not become a dict KEY: with both sides null the mapping collapses
    # to one entry, every play's ``start.team.id`` is None (the processor then forward-fills them
    # all to the home club) and the whole scoreboard is credited to the away side -- silently,
    # since the contract's all-null test only fires at a rate of 1.0. Skip the side instead and
    # say so in the notes.
    shield_team_ids = {
        shield_id: espn_id
        for shield_id, espn_id in (
            ((summary_block.get("homeTeam") or {}).get("teamId"), home_id),
            ((summary_block.get("awayTeam") or {}).get("teamId"), away_id),
        )
        if shield_id is not None
    }
    if len(shield_team_ids) < 2:
        notes.append("summary.homeTeam/awayTeam teamId missing: possession and scoring cannot be attributed")

    # (abbreviation, location, mascot, name_alt) per side -- what ``_nfl_timeout_side`` matches.
    home_names, away_names = (
        _team_names(game.get("homeTeam") or {}, abbrs.get(home_id)),
        _team_names(game.get("awayTeam") or {}, abbrs.get(away_id)),
    )
    return _Game(
        event_id=event_id,
        home_id=home_id,
        away_id=away_id,
        abbrs=abbrs,
        rows=rows,
        home_abbr=home_abbr,
        away_abbr=away_abbr,
        drives_raw=drives_raw,
        drive_starts=drive_starts,
        plays_raw=plays_raw,
        has_overtime=has_overtime,
        shield_team_ids=shield_team_ids,
        home_names=home_names,
        away_names=away_names,
    )


def _pass_yardage(espn_play: dict[str, Any], row: Mapping[str, Any]) -> None:
    # ESPN ships ``yardsAfterCatch`` on a completion and on nothing else; the processor reads its
    # air yards, YAC and CP off it. ``airYards`` is Shield's own extra: the depth of every charted
    # throw, incompletions included, which ESPN never states.
    after_catch, air_yards = row.get("yards_after_catch"), row.get("air_yards")
    if air_yards is not None:
        espn_play["airYards"] = int(air_yards)
    # A lateral's ``statYardage`` is the last runner's and its yards after the catch are the receiver's, so
    # the two don't add up to the throw: the processor would read 26 air yards off a 5-yard one.
    adds_up = air_yards is None or espn_play["statYardage"] - (after_catch or 0) == air_yards
    if after_catch is not None and adds_up and not row.get("lateral_reception"):
        espn_play["yardsAfterCatch"] = int(after_catch)


@dataclass
class _PlayLog:
    """Track the score and last known yard line across drives and administrative rows."""

    emitted: list[tuple[int, dict[str, Any]]] = field(default_factory=list)
    scoring_teams: dict[str, str] = field(default_factory=dict)
    home_points: int = 0
    away_points: int = 0
    last_touchdown: int | None = None
    last_yard_line: int | None = None

    def fold_try(
        self, play: Mapping[str, Any], row: Mapping[str, Any], text: str, play_type: str, notes: list[str]
    ) -> None:
        # ESPN folds the try into its touchdown: same play id, one text, one score step.
        # The try is NOT always the row right before it: a timeout or a penalty on the
        # try itself sits between them on 735 of the 30,279 PAT rows in nfl-raw (459 of
        # them from 2014 on, 424 games), and folding onto ``self.emitted[-1]`` there hangs
        # ``pointAfterAttempt`` off a Timeout row and leaves the touchdown stepping the
        # scoreboard by 6. Anchor on the newest touchdown instead, and carry the
        # post-try score onto the rows in between -- the scoreboard never steps back.
        if self.last_touchdown is None:
            notes.append(f"play {play.get('playId')}: {play_type} with no touchdown to fold into")
            return
        target = self.emitted[self.last_touchdown][1]
        target["text"] = f"{target['text']} {text}".strip()
        for _drive_ix, later in self.emitted[self.last_touchdown :]:
            later["homeScore"], later["awayScore"] = self.home_points, self.away_points
        after = _point_after(row)
        if after is not None:
            target["pointAfterAttempt"] = after

    def emit(self, context: _Game, raw_index: int, play: Mapping[str, Any], notes: list[str]) -> None:
        """Update the score before deciding whether this play belongs to a prior touchdown."""
        play_type = play.get("playType") or "UNSPECIFIED"
        if play_type in _SKIP_PLAY_TYPES:
            return
        row = context.rows.get(play.get("playId")) or {}
        text = _text(play.get("playDescription"))
        scoring_type = play.get("scoringPlayType") if play.get("playScored") else None
        points = _SCORING_POINTS.get(scoring_type, 0) if scoring_type is not None else 0
        scored_home = context.shield_team_ids.get(play.get("scoringTeamId")) == context.home_id
        self.home_points += points if scored_home else 0
        self.away_points += points if points and not scored_home else 0

        if play_type in _PAT_PLAY_TYPES:
            self.fold_try(play, row, text, play_type, notes)
            return

        clock = context.clock(raw_index)
        quarter = play.get("quarter")
        admin = play_type in ("TIMEOUT", "END_QUARTER", "END_GAME")
        down = 0 if admin else int(play.get("down") or 0)
        distance = 0 if admin else int(play.get("yardsRemaining") or 0)
        # A clock-stoppage row states no yard line; ESPN carries the ball's spot onto it.
        # Carrying it keeps the column an integer -- one null turns pandas' json_normalize
        # column into float64, and the processor's incompletion UDF is declared Int64.
        yard_line = _abs_yard_line(play.get("yardLine"), context.home_abbr)
        if yard_line is None:
            yard_line = self.last_yard_line
        else:
            self.last_yard_line = yard_line
        team_id = context.shield_team_ids.get(
            _possession_team_id(
                play,
                row,
                context.shield_team_ids,
                context.home_id,
                context.away_id,
                context.drives_raw,
                (context.home_abbr, context.away_abbr),
            )
        )
        goal_to_go = bool(play.get("playIsGoalToGo"))
        espn_play: Dict[str, Any] = {
            "id": f"{context.event_id}{play.get('playId')}",
            "sequenceNumber": str(int((play.get("playSequenceNumber") or 0) * 100)),
            "type": _espn_type(play, row, text, context.has_overtime),
            "text": text,
            "awayScore": self.away_points,
            "homeScore": self.home_points,
            "period": {"number": quarter},
            "clock": {"displayValue": clock},
            "scoringPlay": bool(play.get("playScored")),
            "priority": False,
            "statYardage": _stat_yardage(play_type, play, row),
            "start": {
                "down": down,
                "distance": distance,
                "yardLine": yard_line,
                "yardsToEndzone": _to_endzone(yard_line, team_id, context.home_id),
                "downDistanceText": _down_distance_text(down, distance, goal_to_go, play.get("yardLine")),
                "team": {"id": team_id},
            },
            "end": {},
        }
        _pass_yardage(espn_play, row)
        scoring_team = context.shield_team_ids.get(play.get("scoringTeamId"))
        if scoring_team:
            self.scoring_teams[espn_play["id"]] = scoring_team
        if play.get("scoringPlayType") not in (None, "UNSPECIFIED"):
            espn_play["scoringType"] = _SCORING_TYPES.get(play["scoringPlayType"], {})
        if espn_play["type"]["text"] == "Timeout":
            # A Shield timeout row carries no team id -- the charged club is only in the text,
            # exactly as it is in ESPN's. Reuse the processor's own parser (imported here, not
            # at module scope: it pulls nfl_pbp, which loads the EP/WP models) so the adapter
            # and the pipeline can never disagree about who was charged.
            from sportsdataverse.nfl.nfl_pbp import _nfl_timeout_side

            side = _nfl_timeout_side(text, context.home_names, context.away_names)
            espn_play["homeTimeoutCalled"] = side == "home"
            espn_play["awayTimeoutCalled"] = side == "away"
        self.emitted.append((_drive_index(context.drive_starts, play.get("playSequenceNumber")), espn_play))
        if play.get("scoringPlayType") == "TOUCHDOWN":
            # the anchor the next PAT row folds into (Shield's own scoring type, not the
            # ESPN type: a sack-fumble-recovery touchdown is typed "SFOP", not "TD")
            self.last_touchdown = len(self.emitted) - 1


def _drives(
    game: Mapping[str, Any], context: _Game, phase: str | None, notes: list[str]
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    log = _PlayLog()
    for raw_index, play in enumerate(context.plays_raw):
        log.emit(context, raw_index, play, notes)
    emitted, scoring_teams = log.emitted, log.scoring_teams
    summary_block = game.get("summary") or {}
    _order_stoppages(emitted, context.event_id)
    _fill_end_state(emitted, context.home_id, scoring_teams)

    season = game.get("season")
    if season is not None and int(season) < 2014:
        # Stage 3 coverage study: ESPN's own play ids only line up with the GSIS ones from
        # 2014. The id emitted here is still stable and unique -- it just will not join an
        # ESPN-sourced frame, which a shadow-mode comparison has to know.
        notes.append(
            f"season {season} < 2014: play ids are Shield-native "
            f"({{espn_event_id}}{{playId}}); they do not join ESPN's own play ids"
        )
    if not (summary_block.get("homeTeam") or {}).get("timeouts"):
        notes.append("summary.timeouts absent: live timeouts-remaining fall back to the play-derived count")

    grouped: dict[int, list[dict[str, Any]]] = {}
    for index, play in emitted:
        grouped.setdefault(index, []).append(play)

    previous = [
        _drive(
            context.event_id,
            i + 1,
            drive,
            grouped.get(i + 1, []),
            context.shield_team_ids,
            context.home_abbr,
            context.home_id,
            context.abbrs,
        )
        for i, drive in enumerate(context.drives_raw)
    ]
    orphans = sorted(k for k in grouped if k > len(context.drives_raw))
    if orphans:
        notes.append(f"{sum(len(grouped[k]) for k in orphans)} plays fell outside the drive chart")
    current = previous.pop() if (previous and not is_final(game) and phase is not None and phase != "PREGAME") else None
    return previous, current


def shield_to_espn_summary(
    game_detail: Mapping[str, Any],
    idmap_row: Mapping[str, Any],
    *,
    parsed: Optional[pl.DataFrame] = None,
    odds: Optional[Mapping[str, Any]] = None,
    player_stats: Optional[Mapping[str, Any]] = None,
    team_stats: Optional[Mapping[str, Any]] = None,
) -> Tuple[Dict[str, Any], List[str]]:
    """Project one Shield game (any phase) onto an ESPN-summary-shaped dict.

    Args:
        game_detail: A Shield ``experience/v2/gamedetails`` payload (raw body or a
            ``{"data": ...}`` envelope) -- the same object
            :func:`sportsdataverse.nfl.shield_pbp.build.shield_nfl_pbp` consumes.
        idmap_row: The game's pre-kickoff id-map row
            (:data:`sportsdataverse.football.sources.idmap.GAME_SCHEMA`): ``espn_event_id``,
            ``home_espn_team_id`` and ``away_espn_team_id`` are required; the optional
            ``home_team`` / ``away_team`` sub-dicts supply the era-correct ``espn_abbr``.
        parsed: The frame ``shield_nfl_pbp(game_detail, enrich=False)`` already produced.
            Built here when None -- pass it to parse the payload once for both projections.
        odds: ``{gameSpread, overUnder, homeFavorite, gameSpreadAvailable}`` (the stored
            closing line, :func:`sportsdataverse.football.sources.idmap._odds_override_from_row`).
            Becomes the summary's one-provider ``pickcenter``.
        player_stats: A Shield ``/football/v2/stats/live/player-statistics/{gameId}`` body.
            Becomes ``boxscore.players`` in ESPN's exact shape (ten categories, athletes
            carrying ESPN ids from the players crosswalk). Omitted -> the box stays empty
            and no ESPN athlete id is attached to any play.
        team_stats: A Shield ``/football/v2/stats/live/team-statistics/{gameId}`` body.
            Becomes ``boxscore.teams`` -- the authoritative countable team totals
            ``NFLPlayProcess.create_box_score`` prefers over its play-by-play derivation.

    Returns:
        ``(summary, notes)``.

        | item | type | description |
        |---|---|---|
        | summary | dict | An ESPN-summary-shaped payload: `header` (season/week/competitions/competitors/status), `drives.previous` (+ `drives.current` while the game is live), `gameInfo`, `pickcenter`, `boxscore` (filled when `player_stats`/`team_stats` are given) and passthrough arrays. Feed it to `espn_nfl_pbp(summary=)`. |
        | notes | list[str] | Adapter-side degradations worth surfacing in provenance: a missing `summary.timeouts` block, a missing `summary.homeTeam`/`awayTeam` team id, a PAT with no touchdown to fold into, plays outside the drive chart, and (pre-2014) play ids that do not join ESPN's own. |

    Raises:
        KeyError: ``idmap_row`` is missing ``espn_event_id`` or a team id.
        ValueError: a team id is empty, None, NaN or ``pandas.NA`` (possession cannot be attributed).

    Example:
        Adapt a stored final and process it::

            import json
            from sportsdataverse.nfl import NFLPlayProcess, shield_to_espn_summary

            # any Shield gamedetails body -- here the copy nfl-raw keeps
            with open("nfl/raw/2025/2025_07_LA_JAX.json") as fh:
                game = json.load(fh)
            row = {"espn_event_id": "401772635", "home_espn_team_id": "30", "away_espn_team_id": "14"}
            summary, notes = shield_to_espn_summary(game, row)
            proc = NFLPlayProcess(gameId=401772635, join_participants=False)
            proc.espn_nfl_pbp(summary=summary)
            result = proc.run_processing_pipeline()
    """
    game = game_detail.get("data") if ("driveChart" not in game_detail and "data" in game_detail) else game_detail
    game = game or {}
    notes: list[str] = []
    context = _game_context(game_detail, game, idmap_row, parsed, notes)
    summary_block = game.get("summary") or {}
    phase = game_phase(game)
    previous, current = _drives(game, context, phase, notes)
    header = _header(
        game, summary_block, phase, context.event_id, context.home_id, context.away_id, context.abbrs, previous, current
    )
    # Shield says neutralSite False for most neutral games before 2023 (Super Bowls, the 2021 Ida
    # relocation). ``_nfl_roof`` resolves the venue uuids it knows first; for one it does not, the
    # id map's flag keeps a neutral game off the home team's roof. Compared as text so a pandas NA
    # never reaches ``bool()``.
    if str(idmap_row.get("neutral_site")).lower() in ("true", "1"):
        header["competitions"][0]["neutralSite"] = True
    summary = {
        "boxscore": _boxscore(header, player_stats, team_stats, previous + ([current] if current else []), notes),
        "format": {},
        "gameInfo": {"venue": _venue(game), "attendance": summary_block.get("attendance")},
        "drives": {"previous": previous, **({"current": current} if current else {})},
        "leaders": [],
        "broadcasts": [],
        "predictor": {},
        "pickcenter": _pickcenter(odds),
        "againstTheSpread": [],
        "odds": [],
        "winprobability": [],
        "header": header,
        "scoringPlays": [],
        "videos": [],
        "standings": {},
    }
    return summary, notes


def _boxscore(
    header: Mapping[str, Any],
    player_stats: Optional[Mapping[str, Any]],
    team_stats: Optional[Mapping[str, Any]],
    drives: Sequence[Mapping[str, Any]],
    notes: list[str],
) -> dict[str, list[dict[str, Any]]]:
    """``summary.boxscore`` from Shield's player/team statistics, or ESPN's empty shape.

    The ESPN team blocks are taken straight off the header's competitors, so the box and
    the header can never disagree about a club's id, abbreviation or colors.
    """
    if not (player_stats or team_stats):
        return {"teams": [], "players": []}
    competitors = ((header.get("competitions") or [{}])[0]).get("competitors") or []
    teams = {f"{c.get('homeAway')}Team": (c.get("team") or {}) for c in competitors}
    drive_counts: dict[str, int] = {}
    for drive in drives:
        tid = (drive.get("team") or {}).get("id")
        if tid:
            drive_counts[str(tid)] = drive_counts.get(str(tid), 0) + 1
    try:
        from sportsdataverse.nfl.shield_pbp.box import shield_boxscore

        box = shield_boxscore(player_stats, team_stats, teams, drive_counts)
    except Exception as exc:  # noqa: BLE001 -- the box is an enrichment, never the game
        notes.append(f"shield box projection failed ({type(exc).__name__}): boxscore left empty")
        return {"teams": [], "players": []}
    if player_stats and not box["players"]:
        notes.append("shield player-statistics carried no team side: boxscore.players left empty")
    return box


#: Shield ``scoringPlayType`` -> ESPN ``scoringType`` (``displayName`` is the only field read:
#: it relabels ``type.text`` to "Field Goal Good" / "Extra Point Good").
_SCORING_TYPES: Dict[str, Dict[str, str]] = {
    "TOUCHDOWN": {"name": "touchdown", "displayName": "Touchdown", "abbreviation": "TD"},
    "FIELD_GOAL": {"name": "field-goal", "displayName": "Field Goal", "abbreviation": "FG"},
    "SAFETY": {"name": "safety", "displayName": "Safety", "abbreviation": "SF"},
    "PAT": {"name": "extra-point", "displayName": "Extra Point", "abbreviation": "PAT"},
    "PAT2": {"name": "two-point-conversion", "displayName": "Two Point Conversion", "abbreviation": "2PT"},
}


def _possession_team_id(
    play: Mapping[str, Any],
    row: Mapping[str, Any],
    shield_team_ids: Mapping[Any, str],
    home_id: str,
    away_id: str,
    drives_raw: Sequence[Mapping[str, Any]],
    abbrs: tuple[Optional[str], Optional[str]],
) -> Any:
    """The Shield team id ESPN would put in ``start.team`` (the kicking team on a kickoff).

    Possession comes from the parsed frame -- the drive-range assignment, including the live
    open drive's synthetic end -- so it is resolved once, in the parser. A kickoff and a PAT
    fall between drives and have no ``posteam``; ESPN credits the kickoff to the kicking team,
    which is the side its own ``yardLine`` names.
    """
    posteam = None if play.get("playType") == "KICK_OFF" else row.get("posteam")
    if posteam is not None:
        for shield_id, espn_id in shield_team_ids.items():
            if (espn_id == home_id and posteam == abbrs[0]) or (espn_id == away_id and posteam == abbrs[1]):
                return shield_id
    side = str(play.get("yardLine") or "").rsplit(" ", 1)
    if len(side) == 2:
        want = _GAMEBOOK_TO_NFLVERSE.get(side[0], side[0])
        want = _RELOCATED.get(want, want)
        if want == abbrs[0]:
            return next((k for k, v in shield_team_ids.items() if v == home_id), None)
        if want == abbrs[1]:
            return next((k for k, v in shield_team_ids.items() if v == away_id), None)
    seq = play.get("playSequenceNumber")
    for drive in reversed(list(drives_raw)):
        if seq is not None and drive["startedPlaySequenceNumber"] <= seq:
            return drive.get("teamId")
    return drives_raw[0].get("teamId") if drives_raw else None


_STOPPAGE_MOVES = frozenset({"Timeout", "Official Timeout", "Two-minute warning"})


def _order_stoppages(emitted: list[tuple[int, dict[str, Any]]], event_id: str) -> None:
    """Move a timeout row ahead of the plays that snapped at its clock, and renumber it.

    Shield emits a stoppage *after* the play it interrupted; ESPN emits it *before* -- an
    official timeout sits between the touchdown and the kickoff, not after the kickoff. The
    order is load-bearing: the processor sorts by play id and reads the next row's snap clock
    as this row's end clock, so a stoppage in the wrong slot moves ``end.TimeSecsRem`` and the
    timeouts-remaining cumsum. The row walks back past plays that share its clock and stops at
    the scoring play that put the clock there (or at another stoppage).

    Stoppage ids are the only ones renumbered, and ESPN renumbers them too -- its timeout ids
    match no GSIS play id, so nothing joins on them.
    """
    for i in range(len(emitted)):
        if emitted[i][1]["type"]["text"] not in _STOPPAGE_MOVES:
            continue
        j = i
        while j > 0:
            prev = emitted[j - 1][1]
            if (
                prev["clock"]["displayValue"] != emitted[j][1]["clock"]["displayValue"]
                or prev["scoringPlay"]
                or prev["type"]["text"] in _CLOCK_STOPPAGE
            ):
                break
            emitted[j - 1], emitted[j] = emitted[j], emitted[j - 1]
            j -= 1
    numbers = [int(p["id"][len(event_id) :]) for _, p in emitted]
    for i, (_, play) in enumerate(emitted):
        if play["type"]["text"] not in _STOPPAGE_MOVES:
            continue
        low = numbers[i - 1] if i else 0
        high = numbers[i + 1] if i + 1 < len(numbers) else low + 2
        if not low < numbers[i] < high:
            numbers[i] = high - 1 if high - 1 > low else low + 1
            play["id"] = f"{event_id}{numbers[i]}"


def _fill_end_state(emitted: list[tuple[int, dict[str, Any]]], home_id: str, scoring_teams: Mapping[str, str]) -> None:
    """Fill every play's ``end`` from the **next** play's start, across drive boundaries.

    Shield states a play's pre-snap situation and nothing else, so the end state is the next
    snap's start -- which is how ESPN builds it too, and why it must not stop at a drive
    boundary (a punt ends in the receiving team's frame, on the next drive's first row).
    A scoring play instead takes ESPN's own convention (``down = -1``, the goal line, zero to
    the end zone, credited to the team the feed says scored -- the defense on a return
    touchdown); the last play of a live feed has no next
    snap and keeps its own start. Clock-stoppage rows carry no state of their own, so they
    are skipped when looking for the next snap -- ESPN's end spot on the play before a
    timeout is the ball's real spot, not the timeout row's.
    """
    for i, (_, play) in enumerate(emitted):
        nxt = next(
            (p["start"] for _, p in emitted[i + 1 :] if p["type"]["text"] not in _CLOCK_STOPPAGE),
            play["start"],
        )
        # ``type.abbreviation`` alone misses a strip-sack touchdown, which ESPN types 80
        # ("Sack Opp Fumble Recovery", abbreviation "SFOP") -- 323 of the 32,985 touchdowns in
        # nfl-raw, 155 of them from 2014 on. Those rows took the next-snap branch, i.e. the
        # ENSUING KICKOFF's spot, which is the 100-yard flip the comment below warns about.
        scored = play["type"]["abbreviation"] in ("TD", "FG", "SF") or (play.get("scoringType") or {}).get(
            "abbreviation"
        ) in ("TD", "FG", "SF")
        if play["scoringPlay"] and scored:
            # the team **credited with the score**, not the team that snapped it: on a return
            # touchdown they are opposite sides, and crediting the offense flips the end spot
            # 100 yards and re-types the play ("Punt Return Touchdown" became "Punt Team Fumble
            # Recovery Touchdown", worth 14 EPA on the row).
            team = scoring_teams.get(play["id"]) or play["start"]["team"]["id"]
            goal_line = 100 if str(team) == str(home_id) else 0
            play["end"] = {
                "down": -1,
                "distance": 10,
                "yardLine": goal_line,
                "yardsToEndzone": 0,
                "team": {"id": team},
            }
            continue
        play["end"] = {
            "down": nxt["down"],
            "distance": nxt["distance"],
            "yardLine": nxt["yardLine"],
            "yardsToEndzone": nxt["yardsToEndzone"],
            "team": {"id": nxt["team"]["id"]},
        }


def _venue(game: Mapping[str, Any]) -> dict[str, Any]:
    """``gameInfo.venue`` -- Shield never states ``indoor``; ``_nfl_roof`` reads the roof off the venue
    uuid, and for a uuid it does not know, the home team's roof (outdoors at a neutral site)."""
    venue = game.get("venue") or {}
    return {
        "id": venue.get("id"),
        "fullName": venue.get("name"),
        "address": {"city": venue.get("city"), "country": venue.get("country")},
    }


def _drive(
    event_id: str,
    index: int,
    drive: Mapping[str, Any],
    plays: list[dict[str, Any]],
    shield_team_ids: Mapping[Any, str],
    home_abbr: Optional[str],
    home_id: str,
    abbrs: Mapping[str, Optional[str]],
) -> dict[str, Any]:
    """One ``drives.previous[]`` entry: ESPN's drive id is ``{espn_event_id}{1-based index}``."""
    result = drive.get("endedDescription")
    espn_team_id = shield_team_ids.get(drive.get("teamId"))
    return {
        "id": f"{event_id}{index}",
        "description": f"{drive.get('plays')} plays, {drive.get('yardsGainedNet')} yards, "
        f"{drive.get('timeOfPossession')}",
        "team": {
            "id": str(espn_team_id) if espn_team_id else None,
            "abbreviation": abbrs.get(str(espn_team_id)),
            "shortDisplayName": abbrs.get(str(espn_team_id)),
            "displayName": abbrs.get(str(espn_team_id)),
            "name": abbrs.get(str(espn_team_id)),
        },
        "start": {
            "period": {"number": drive.get("startedQuarter"), "type": "quarter"},
            "clock": {"displayValue": _clock(drive.get("startedClock"))},
            "yardLine": _abs_yard_line(drive.get("startedYardLine"), home_abbr),
            "text": drive.get("startedYardLine"),
        },
        "end": {
            "period": {"number": drive.get("endedQuarter"), "type": "quarter"},
            "clock": {"displayValue": _clock(drive.get("endedClock"))},
            "yardLine": _abs_yard_line(drive.get("endedYardLine"), home_abbr),
            "text": drive.get("endedYardLine"),
        },
        "timeElapsed": {"displayValue": drive.get("timeOfPossession")},
        "yards": drive.get("yardsGainedNet"),
        "isScore": bool(drive.get("endedWithScore")),
        "offensivePlays": drive.get("plays"),
        "result": _drive_result(result),
        "shortDisplayResult": _drive_result(result),
        "displayResult": result,
        "plays": plays,
    }


def _header(
    game: Mapping[str, Any],
    summary_block: Mapping[str, Any],
    phase: Optional[str],
    event_id: str,
    home_id: str,
    away_id: str,
    abbrs: Mapping[str, Optional[str]],
    previous: list[dict[str, Any]],
    current: Optional[dict[str, Any]],
) -> dict[str, Any]:
    """The renderable ``header``: season / week / competitors / status, all from the payload."""
    home_summary = summary_block.get("homeTeam") or {}
    away_summary = summary_block.get("awayTeam") or {}
    home_score = (home_summary.get("score") or {}) or {}
    away_score = (away_summary.get("score") or {}) or {}
    home_total, away_total = home_score.get("total") or 0, away_score.get("total") or 0
    final = str(phase or "") in ("FINAL", "FINAL_OVERTIME")
    last = (current or (previous[-1] if previous else None)) or {}
    period = None
    for play in reversed(last.get("plays") or []):
        period = (play.get("period") or {}).get("number")
        if period:
            break
    return {
        "id": event_id,
        "uid": f"s:20~l:28~e:{event_id}",
        "season": {"year": game.get("season"), "type": _SEASON_TYPE.get(str(game.get("seasonType") or ""), 2)},
        "week": game.get("week"),
        "timeValid": True,
        "competitions": [
            {
                "id": event_id,
                "uid": f"s:20~l:28~e:{event_id}~c:{event_id}",
                "date": game.get("time") or game.get("date"),
                "neutralSite": bool(game.get("neutralSite")),
                "conferenceCompetition": False,
                "boxscoreAvailable": False,
                "commentaryAvailable": False,
                "liveAvailable": False,
                "onWatchESPN": False,
                "recent": False,
                "boxscoreSource": "none",
                "playByPlaySource": "full",
                "status": _status(summary_block, phase, period),
                "competitors": [
                    _competitor(
                        "home",
                        0,
                        home_id,
                        game.get("homeTeam") or {},
                        abbrs.get(home_id),
                        home_score,
                        final and home_total > away_total,
                        bool(home_summary.get("hasPossession")),
                    ),
                    _competitor(
                        "away",
                        1,
                        away_id,
                        game.get("awayTeam") or {},
                        abbrs.get(away_id),
                        away_score,
                        final and away_total > home_total,
                        bool(away_summary.get("hasPossession")),
                    ),
                ],
            }
        ],
    }


def _shield_row(espn_id: int, ctx: Any) -> tuple[dict[str, Any], str]:
    row = dict(ctx.idmap_row or {})
    row.setdefault("espn_event_id", str(espn_id))
    # Game on Paper calls dispatch with the ESPN event id alone, so the row can arrive empty
    # even after dispatch's own cascade. The nflverse schedule closes most of the gap offline
    # (ESPN id -> nflverse game_id, both clubs, the closing line and the roof) -- everything
    # except the Shield uuid, which only the id map has. Merge, never overwrite.
    resolved_by = "idmap" if ctx.idmap_row else "none"
    # ids through _id_text first: a NaN id is truthy and pandas.NA raises on truthiness
    if not (_id_text(row.get("home_espn_team_id")) and _id_text(row.get("away_espn_team_id"))):
        from_schedule = _idmap_row_from_schedule(espn_id)
        if from_schedule:
            resolved_by = "nflverse_schedule" if resolved_by == "none" else "idmap+nflverse_schedule"
            for key, value in from_schedule.items():
                if row.get(key) is None or (key.endswith("_espn_team_id") and not _id_text(row.get(key))):
                    row[key] = value
    return row, resolved_by


def _shield_adapter(league: str, espn_id: int, ctx: Any) -> Any:
    """Dispatch adapter for ``source="shield"`` (NFL). Registered in :mod:`...sources.dispatch`.

    Hands over to the next source (``SourceUnavailable``) when the game is not mapped to a
    Shield uuid, when the fetch fails, or when Shield has no drive chart for it -- the state
    every pre-kickoff game is in, and the state a **canceled** game stays in (2022 week 17
    BUF-CIN has a Shield payload and no nflverse row; ESPN then serves it).
    """
    from sportsdataverse.football.sources.dispatch import AdaptedGame, SourceUnavailable
    from sportsdataverse.football.sources.idmap import _odds_override_from_row
    from sportsdataverse.nfl.shield_pbp.build import shield_nfl_pbp

    row, resolved_by = _shield_row(espn_id, ctx)
    shield_game_id = row.get("shield_game_id")
    payload = ctx.payload
    fetch_box = payload is None
    if payload is None:
        if not shield_game_id:
            raise SourceUnavailable(f"nfl {espn_id}: no shield_game_id in the id map")
        from sportsdataverse.nfl.nfl_api import nfl_game_details_v2

        try:
            payload = nfl_game_details_v2(shield_game_id, include_drive_chart=True, return_parsed=False)
        except Exception as exc:  # network / JSON -> the next source
            raise SourceUnavailable(f"shield gamedetails fetch failed: {type(exc).__name__}: {exc}") from exc
    if not (_id_text(row.get("home_espn_team_id")) and _id_text(row.get("away_espn_team_id"))):
        raise SourceUnavailable(f"nfl {espn_id}: id-map row carries no ESPN team ids")

    parsed = shield_nfl_pbp(game_detail=payload, enrich=False)
    if parsed.is_empty():
        raise SourceUnavailable(f"nfl {espn_id}: shield payload has no drive chart (not started, or cancelled)")
    odds = ctx.odds_override or _odds_override_from_row(ctx.idmap_row) or _odds_override_from_row(row)
    # The player/team box is a SECOND and THIRD Shield call, so it rides the same condition
    # as the gamedetails fetch: an offline caller that injected ``ctx.payload`` gets no
    # surprise network, and passes ``player_stats=``/``team_stats=`` to
    # :func:`shield_to_espn_summary` itself when it has them. Fail-open inside
    # :func:`fetch_shield_box`: no box is the pre-Phase-5 behavior, never an error.
    player_stats = team_stats = None
    if fetch_box and shield_game_id:
        from sportsdataverse.nfl.shield_pbp.box import fetch_shield_box

        player_stats, team_stats = fetch_shield_box(shield_game_id)
        if player_stats is None:
            notes_box = "shield player-statistics unavailable: no ESPN athlete ids on this game"
        else:
            notes_box = None
    else:
        notes_box = None
    summary, notes = shield_to_espn_summary(
        payload, row, parsed=parsed, odds=odds, player_stats=player_stats, team_stats=team_stats
    )
    if notes_box:
        notes.append(notes_box)
    # ``drives.current`` holds the OPEN drive, which ``shield_to_espn_summary`` pops out of
    # ``previous``. Checking ``previous`` alone therefore refuses a live game for the whole of
    # its opening drive: measured on the 223-snapshot TNF capture, 14 snapshots carrying 1-13
    # real plays were rejected with "carries no plays yet" and handed to ESPN.
    served = summary["drives"]["previous"] + [d for d in (summary["drives"].get("current"),) if d]
    if not any(d.get("plays") for d in served):
        # a payload whose only rows are the feed's GAME_START marker: kicked off but nothing
        # snapped yet. The contract would fail on ``drives[].plays[]``; say why instead.
        raise SourceUnavailable(f"nfl {espn_id}: shield drive chart carries no plays yet")
    return AdaptedGame(
        summary=summary,
        participants=ctx.participants,
        odds_override=ctx.odds_override,
        native_ids={
            "espn_event_id": str(espn_id),
            "shield_game_id": shield_game_id,
            "idmap_resolved_by": resolved_by,
        },
        notes=notes,
    )


#: nflverse-schedule frames already read, keyed by the season tuple. Only successful reads are
#: cached: caching a miss would make one transient release-asset failure permanent for the life
#: of the worker, and this runs on Game on Paper's request path.
_SCHEDULE_CACHE: Dict[Tuple[int, ...], pl.DataFrame] = {}


def _nflverse_schedule(seasons: tuple[int, ...]) -> Optional[pl.DataFrame]:
    """The nflverse schedule for ``seasons``, read at most once per process, or None.

    ``load_nfl_schedule`` retries a failed release-asset fetch 15 times at a 30 s timeout
    (``dl_utils._DEFAULT_RETRIES``), so an unreachable github.com parks a Game on Paper request
    for minutes. Reading once per process bounds that to the first request of each worker.
    """
    if seasons in _SCHEDULE_CACHE:
        return _SCHEDULE_CACHE[seasons]
    from sportsdataverse.nfl import load_nfl_schedule

    schedule = load_nfl_schedule(list(seasons))
    if not isinstance(schedule, pl.DataFrame):
        schedule = pl.from_pandas(schedule)
    _SCHEDULE_CACHE[seasons] = schedule
    return schedule


def _idmap_row_from_schedule(espn_id: int) -> Optional[dict[str, Any]]:
    """Partial id-map row for one ESPN event id, from the nflverse schedule (offline, cached).

    The schedule carries ``espn`` (the event id), ``game_id``, both clubs and the closing line,
    so it supplies every field the adapter needs **except** ``shield_game_id`` -- ``nfl_detail_id``
    is present in the schema but unpopulated in the published asset, so the Shield uuid still has
    to come from the id map (or the caller's injected payload). Never invents a uuid.

    Returns None when the schedule is unreachable or the event id is not in it.
    """
    try:
        from sportsdataverse.nfl.utils_date import get_current_nfl_season

        season = int(get_current_nfl_season())
        schedule = _nflverse_schedule((season - 1, season))
        if schedule is None:
            return None
        hit = schedule.filter(pl.col("espn").cast(pl.Utf8) == str(espn_id))
        if hit.is_empty():
            return None
        game = hit.row(0, named=True)
    except Exception:  # noqa: BLE001 -- an unreachable release asset is a miss, never a raise
        return None
    home, away = game.get("home_team"), game.get("away_team")
    # NO ``home_team`` / ``away_team`` sub-row here: the schedule's club code is **nflverse's**
    # ("LA", "WAS"), and writing it into a field named ``espn_abbr`` puts it in the header, where
    # ``nfl_pbp._nfl_norm_abbr`` has already folded the play text's own code into ESPN's scheme
    # ("WAS" -> "WSH") -- so nothing matched and a Washington game charged no timeout, attributed
    # no penalty and no fumble recovery to either club. ``_espn_abbr`` reads ESPN's own
    # abbreviation off the franchise id instead.
    # ``season``/``season_type``/``week`` are ESPN's own coordinates, not nflverse's: the
    # schedule numbers postseason weeks 19-22 as a continuation of the regular season, while
    # ESPN restarts them at 1 within season type 3 (and counts the Pro Bowl as week 4). The
    # CBS adapter looks its game id up with these, so the conversion belongs here, once.
    game_type = str(game.get("game_type") or "REG")
    season_type = {"PRE": 1, "REG": 2}.get(game_type, 3)
    week = {"WC": 1, "DIV": 2, "CON": 3, "SB": 5}.get(game_type, game.get("week"))
    return {
        "league": "nfl",
        "espn_event_id": str(espn_id),
        "season": game.get("season"),
        "season_type": season_type,
        "week": week,
        # The date is the CBS resolver's only guard against matching the wrong game: without it
        # ``_match_card`` joins on the club pair alone, and the postseason path tries three
        # neighboring weeks, so a regular-season meeting of the same two clubs on one of those
        # pages would resolve as this game. ``gameday`` is a bare ET calendar date, which
        # ``cbs_pbp.game_id._et_date`` already handles.
        "kickoff_utc": game.get("gameday"),
        "neutral_site": game.get("location") == "Neutral",
        "nflverse_game_id": game.get("game_id"),
        "home_espn_team_id": _ESPN_TEAM_ID_BY_ABBR.get(str(home)),
        "away_espn_team_id": _ESPN_TEAM_ID_BY_ABBR.get(str(away)),
        "shield_game_id": game.get("nfl_detail_id"),
        "spread_line": game.get("spread_line"),
        "total_line": game.get("total_line"),
        "odds_source": "nflverse_schedule",
    }


def _register_shield() -> None:
    """Register :func:`_shield_adapter` with the dispatcher (called on import)."""
    from sportsdataverse.football.sources.dispatch import _register

    _register("nfl", "shield")(_shield_adapter)


_register_shield()
