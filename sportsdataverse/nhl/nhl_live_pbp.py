"""Live NHL play-by-play with expected goals, in the shape of ``load_nhl_pbp_full``.

The released play-by-play is built once a night. :func:`nhl_game_pbp` gives the same table for a game that is being
played, or that ended a minute ago: it reads the league's feed, converts it and scores the shots with the shot models of
the package. :func:`nhl_web_pbp_to_full` is the conversion alone, without a request or a model.

This is the Python counterpart of fastRhockey's ``nhl_game_pbp()``, whose rules it follows (``R/nhl_game_feed.R``): how
plays of one second are ordered, which way the rink is turned, whose net a blocked shot was measured to. The microstat
frame of ``nhl_web_pbp_to_microstat`` reads the same feed for other models and has neither the players nor the scores.
"""

from __future__ import annotations

import math
import time
import warnings
from collections.abc import Iterable, Mapping
from pathlib import Path
from statistics import median
from typing import TYPE_CHECKING, Any, Literal, overload

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _text_body, _transport_errors
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import NoDataError
from sportsdataverse.nhl._canon_adapt import _seconds, _Shift, _shifts
from sportsdataverse.nhl.nhl_player_impact_constants import DEFAULT_XG_MODEL

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nhl_game_pbp", "nhl_web_pbp_to_full"]

Row = dict[str, Any]

_PERIOD = 1200
_SHIFT = 517  # the shift chart's typeCode of a shift
_GOAL_LINE = 89
_UNBLOCKED = ("SHOT", "MISSED_SHOT", "GOAL")
_SEASON_TYPES = {1: "PR", 2: "R", 3: "P", 4: "A"}
_PERIOD_TYPES = {"REG": "REGULAR", "OT": "OVERTIME", "SO": "SHOOTOUT"}
_RENAMED = {"SHOT_ON_GOAL": "SHOT", "STOPPAGE": "STOP"}
_LABELS = {"SHOT": "Shot", "STOP": "Stoppage"}
_SEVERITY = {
    "MIN": "Minor",
    "BEN": "Minor",
    "MAJ": "Major",
    "MIS": "Misconduct",
    "MAT": "Match",
    "GAM": "Game Misconduct",
    "PS": "Penalty Shot",
}
#: The order of plays that share a second; the others come last.
_PRIORITY = {
    **dict.fromkeys(("SHOT", "MISSED_SHOT", "BLOCKED_SHOT", "HIT", "GIVEAWAY", "TAKEAWAY"), 1),
    "GOAL": 2,
    "STOP": 3,
    "PENALTY": 4,
    "CHANGE": 5,
    "PERIOD_END": 6,
    "GAME_END": 7,
    "FACEOFF": 8,
}
_FINAL = ("FINAL", "OFF")
_NOT_PLAYS = ("PERIOD_START", "PERIOD_END", "GAME_END", "GAME_SCHEDULED", "CHANGE")
_STRENGTHS = {"EV": "Even", "SH": "Shorthanded", "PP": "Power Play"}
#: A play's first, second and third player: the first of these details that is filled.
_PLAYERS = (
    ("scoringPlayerId", "shootingPlayerId", "hittingPlayerId", "winningPlayerId", "committedByPlayerId", "playerId"),
    ("assist1PlayerId", "blockingPlayerId", "goalieInNetId", "hitteePlayerId", "losingPlayerId", "drawnByPlayerId"),
    ("assist2PlayerId", "servedByPlayerId"),
)
_ROLES: dict[str, tuple[str | None, str | None, str | None]] = {
    "GOAL": ("Scorer", "Assist", "Assist"),
    "SHOT": ("Shooter", "Goalie", None),
    "MISSED_SHOT": ("Shooter", "Goalie", None),
    "BLOCKED_SHOT": ("Shooter", "Blocker", None),
    "HIT": ("Hitter", "Hittee", None),
    "FACEOFF": ("Winner", "Loser", None),
    "PENALTY": ("PenaltyOn", "DrewBy", "ServedBy"),
    "GIVEAWAY": ("PlayerID", None, None),
    "TAKEAWAY": ("PlayerID", None, None),
}
_MISSES = {
    "over-net": "over net",
    "goalpost": "off the goalpost",
    "hit-crossbar": "off the crossbar",
    "hit-left-post": "off the left post",
    "hit-right-post": "off the right post",
    "short": "short of net",
    "failed-bank-attempt": "on a failed bank attempt",
}

_ON_ICE = tuple(f"{side}_on_{i}" for side in ("home", "away") for i in range(1, 8))
_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "event_type": pl.String,
    "event": pl.String,
    "secondary_type": pl.String,
    "event_team_abbr": pl.String,
    "event_team_type": pl.String,
    "description": pl.String,
    "period": pl.Int64,
    "period_type": pl.String,
    "period_time": pl.String,
    "period_seconds": pl.Int64,
    "period_seconds_remaining": pl.Int64,
    "period_time_remaining": pl.String,
    "game_seconds": pl.Int64,
    "game_seconds_remaining": pl.Int64,
    "home_score": pl.Int64,
    "away_score": pl.Int64,
    "event_player_1_name": pl.String,
    "event_player_1_type": pl.String,
    "event_player_1_id": pl.Int64,
    "event_player_2_name": pl.String,
    "event_player_2_type": pl.String,
    "event_player_2_id": pl.Int64,
    "event_player_3_name": pl.String,
    "event_player_3_type": pl.String,
    "event_player_3_id": pl.Int64,
    "event_goalie_name": pl.String,
    "event_goalie_id": pl.Int64,
    "penalty_severity": pl.String,
    "penalty_minutes": pl.Int64,
    "strength_state": pl.String,
    "strength_code": pl.String,
    "strength": pl.String,
    "empty_net": pl.Boolean,
    "extra_attacker": pl.Boolean,
    "x": pl.Int64,
    "y": pl.Int64,
    "x_fixed": pl.Int64,
    "y_fixed": pl.Int64,
    "shot_distance": pl.Float64,
    "shot_angle": pl.Float64,
    "home_skaters": pl.Int64,
    "away_skaters": pl.Int64,
    **dict.fromkeys(_ON_ICE, pl.String),
    "home_goalie": pl.String,
    "away_goalie": pl.String,
    "num_on": pl.Int64,
    "players_on": pl.String,
    "num_off": pl.Int64,
    "players_off": pl.String,
    "game_id": pl.Int64,
    "season": pl.String,
    "season_type": pl.String,
    "home_abbr": pl.String,
    "away_abbr": pl.String,
    "event_idx": pl.Int64,
    "event_id": pl.Int64,
    "pptReplayUrl": pl.String,
    "away_goalie_in": pl.Int64,
    "home_goalie_in": pl.Int64,
    "reason": pl.String,
    "secondaryReason": pl.String,
    "ids_on": pl.String,
    "ids_off": pl.String,
    **{f"{name}_id": pl.Int64 for name in _ON_ICE},
    "home_goalie_id": pl.Int64,
    "away_goalie_id": pl.Int64,
    "game_date": pl.String,
    "zone_code": pl.String,
    "situation_code": pl.String,
    "event_owner_team_id": pl.Int64,
    "home_team_id": pl.Int64,
    "away_team_id": pl.Int64,
    "home_team_defending_side": pl.String,
    "winning_player_id": pl.Int64,
    "losing_player_id": pl.Int64,
    "penalty_type_code": pl.String,
    "shot_type": pl.String,
    "sort_order": pl.Int64,
}


class _Game:
    """What a play needs to know of its game."""

    def __init__(self, payload: Mapping[str, Any]) -> None:
        home, away = payload["homeTeam"], payload["awayTeam"]
        self.id = int(payload["id"])
        self.home_id, self.away_id = int(home["id"]), int(away["id"])
        self.home, self.away = home["abbrev"], away["abbrev"]
        self.kind = _SEASON_TYPES.get(self.id // 10_000 % 100, "R")
        self.spots = list(payload.get("rosterSpots") or [])
        self.names = {int(s["playerId"]): _full_name(s) for s in self.spots}
        self.constants: Row = {
            "game_id": self.id,
            "season": str(payload["season"]),
            "season_type": self.kind,
            "home_abbr": self.home,
            "away_abbr": self.away,
            "home_team_id": self.home_id,
            "away_team_id": self.away_id,
            "game_date": payload.get("gameDate"),
        }

    def side(self, team: int | None) -> str | None:
        return {self.home_id: "home", self.away_id: "away"}.get(team) if team is not None else None


def _full_name(spot: Mapping[str, Any]) -> str:
    return " ".join((spot.get(part) or {}).get("default") or "" for part in ("firstName", "lastName")).strip()


def _play_row(game: _Game, play: Mapping[str, Any]) -> Row:
    """One play of the feed, without what depends on the plays around it."""
    details: Mapping[str, Any] = play.get("details") or {}
    kind = play["typeDescKey"].upper().replace("-", "_")
    kind = _RENAMED.get(kind, kind)
    descriptor = play.get("periodDescriptor") or {}
    period = int(descriptor.get("number") or 1)
    elapsed, left = _seconds(play.get("timeInPeriod")), _seconds(play.get("timeRemaining"))

    owner: int | None = details.get("eventOwnerTeamId")
    side = game.side(owner)
    # The feed gives a blocked shot to the shooter's team; the plays give it to the blocker's.
    if kind == "BLOCKED_SHOT" and side and details.get("reason") != "teammate-blocked":
        side = "away" if side == "home" else "home"

    ids = [next((details[f] for f in fields if details.get(f) is not None), None) for fields in _PLAYERS]
    goalie = details.get("goalieInNetId") if kind in _UNBLOCKED else None
    if kind == "GOAL" and details.get("assist1PlayerId") is None:
        ids[1] = None
    roles = list(_ROLES.get(kind, (None, None, None)))
    if kind == "GOAL" and ids[1] is None:
        roles[1] = None
    if ids[2] is None:
        roles[2] = None

    code = str(play.get("situationCode") or "")
    away_in, away_skaters, home_skaters, home_in = map(int, code) if len(code) == 4 and code.isdigit() else (None,) * 4
    own_in, other_in = (home_in, away_in) if side == "home" else (away_in, home_in)
    x, y = (None if v is None else round(v) for v in (details.get("xCoord"), details.get("yCoord")))
    row: Row = {
        "event_type": kind,
        "event": _LABELS.get(kind, kind.replace("_", " ").title()),
        "secondary_type": details.get("descKey") if kind == "PENALTY" else details.get("shotType"),
        "event_team_abbr": {"home": game.home, "away": game.away}.get(side or ""),
        "event_team_type": side,
        "period": period,
        "period_type": _period_type(game, period, descriptor.get("periodType")),
        "period_time": play.get("timeInPeriod"),
        "period_seconds": elapsed,
        "period_seconds_remaining": left,
        "period_time_remaining": play.get("timeRemaining"),
        "game_seconds": None if elapsed is None else elapsed + _PERIOD * (period - 1),
        "game_seconds_remaining": None if left is None else left + _PERIOD * max(3 - period, 0),
        "home_score": details.get("homeScore"),
        "away_score": details.get("awayScore"),
        "event_goalie_id": goalie,
        "event_goalie_name": game.names.get(goalie or 0),
        "penalty_severity": _SEVERITY.get(details.get("typeCode") or ""),
        "penalty_minutes": details.get("duration"),
        "empty_net": kind in _UNBLOCKED and side is not None and other_in == 0,
        "extra_attacker": side is not None and own_in == 0,
        "x": x,
        "y": y,
        "home_skaters": home_skaters,
        "away_skaters": away_skaters,
        "home_goalie_in": home_in,
        "away_goalie_in": away_in,
        "pptReplayUrl": play.get("pptReplayUrl"),
        "reason": details.get("reason"),
        "secondaryReason": details.get("secondaryReason"),
        "zone_code": details.get("zoneCode"),
        "situation_code": play.get("situationCode"),
        "event_owner_team_id": owner,
        "home_team_defending_side": play.get("homeTeamDefendingSide"),
        "winning_player_id": details.get("winningPlayerId"),
        "losing_player_id": details.get("losingPlayerId"),
        "penalty_type_code": details.get("typeCode"),
        "shot_type": details.get("shotType"),
        "sort_order": play.get("sortOrder"),
    }
    for i, (player, role) in enumerate(zip(ids, roles, strict=True), start=1):
        row |= {
            f"event_player_{i}_id": player,
            f"event_player_{i}_name": game.names.get(player or 0),
            f"event_player_{i}_type": role,
        }
    row["description"] = _describe(row)
    return row


def _period_type(game: _Game, period: int, given: str | None) -> str:
    """The feed's own word for the period, else what the game type makes of its number."""
    if given in _PERIOD_TYPES:
        return _PERIOD_TYPES[given]
    if period <= 3:
        return "REGULAR"
    return "SHOOTOUT" if period == 5 and game.kind != "P" else "OVERTIME"


def _describe(row: Row) -> str | None:
    kind = row["event_type"]
    # a player the game's roster does not list is named by id
    first, second, third = (row[f"event_player_{i}_name"] or row[f"event_player_{i}_id"] for i in (1, 2, 3))
    if kind == "MISSED_SHOT":
        reason = row["reason"] or ""
        return f"{first} shot missed {_MISSES.get(reason, reason.replace('-', ' '))}".rstrip()
    if kind == "GOAL":
        scored = " ".join(str(part) for part in (first, row["secondary_type"]) if part)
        assists = ", ".join(str(name) for name in (second, third) if name)
        return f"{scored}, assists: {assists}" if assists else f"{scored}, unassisted"
    if kind == "BLOCKED_SHOT":
        return f"{first} shot blocked by {second}" if second else f"{first} shot blocked"
    if kind == "SHOT":
        saved = f" saved by {row['event_goalie_name']}" if row["event_goalie_name"] else ""
        return f"{first} shot on goal{saved}"
    if kind == "STOP":
        return f"Stoppage in play ({row['reason']})" if row["reason"] else "Stoppage in play"
    return {
        "PERIOD_START": f"Start of Period {row['period']}",
        "PERIOD_END": f"End of Period {row['period']}",
        "GAME_END": "Game End",
        "FACEOFF": f"{first} faceoff won against {second}",
        "GIVEAWAY": f"Giveaway by {first}",
        "TAKEAWAY": f"Takeaway by {first}",
        "HIT": f"{first} hit {second}",
        "FAILED_SHOT_ATTEMPT": f"{first} failed shot attempt",
        "DELAYED_PENALTY": f"Delayed penalty on {row['event_team_abbr']}",
        "SHOOTOUT_COMPLETE": "Shootout complete",
        "PENALTY": f"{first or row['event_team_abbr']} {row['secondary_type']}",
    }.get(kind)


def _turn_rink(rows: list[Row]) -> None:
    """``x_fixed`` / ``y_fixed``: the home team always shoots at x = 89. One turn for every play of a period.

    The side is the play's own ``homeTeamDefendingSide``, else the one most plays of its period have, else where the
    home (then the away) team's unblocked shots of the period came from.
    """
    turned: dict[int, bool] = {}
    for period in {r["period"] for r in rows}:
        plays = [r for r in rows if r["period"] == period]
        sides = [r["home_team_defending_side"] for r in plays if r["home_team_defending_side"] in ("left", "right")]
        shots = {
            side: [r["x"] for r in plays if r["event_type"] in _UNBLOCKED and r["event_team_type"] == side and r["x"]]
            for side in ("home", "away")
        }
        if sides:
            turned[period] = sides.count("right") > len(sides) / 2
        elif shots["home"]:
            turned[period] = median(shots["home"]) < 0
        elif shots["away"]:
            turned[period] = median(shots["away"]) > 0
    for r in rows:
        side = r["home_team_defending_side"]
        flip = side == "right" if side in ("left", "right") else turned.get(r["period"], False)
        for axis in ("x", "y"):
            value = r[axis]
            r[f"{axis}_fixed"] = -value if flip and value is not None else value


def _measure(row: Row) -> None:
    """Feet and degrees from a shot to the net it was taken at, to one decimal."""
    x, y = row["x_fixed"], row["y_fixed"]
    if row["event_type"] not in (*_UNBLOCKED, "BLOCKED_SHOT") or None in (x, y, row["event_team_type"]):
        return
    at_home_net = row["event_team_type"] == "away"
    if row["event_type"] == "BLOCKED_SHOT" and row["reason"] != "teammate-blocked":
        at_home_net = not at_home_net
    out = _GOAL_LINE - (-x if at_home_net else x)
    row["shot_distance"] = round(math.hypot(out, y), 1)
    row["shot_angle"] = round(math.degrees(math.atan2(abs(y), out)), 1)


def _change_rows(game: _Game, shifts: Iterable[_Shift], periods: Mapping[int, str]) -> list[Row]:
    """The shift chart as line changes: one row per team and second, with who came on and who went off."""
    moves: dict[tuple[int, int, int], dict[str, list[int]]] = {}
    for shift in shifts:
        for at, way in ((shift.start, "on"), (shift.end, "off")):
            moves.setdefault((shift.period, at, shift.team), {"on": [], "off": []})[way].append(shift.player)
    rows = []
    # Two teams changing in one second stand in the order of their first player's id, those with someone coming on first.
    for (period, at, _), change in sorted(
        moves.items(), key=lambda m: (*m[0][:2], not m[1]["on"], m[1]["on"] or m[1]["off"])
    ):
        row: Row = {
            "event_type": "CHANGE",
            "event": "Change",
            "period": period,
            "period_type": periods.get(period) or _period_type(game, period, None),
            "period_time": f"{at // 60:02d}:{at % 60:02d}",
            "period_seconds": at,
            "game_seconds": at + _PERIOD * (period - 1),
            "game_seconds_remaining": 3 * _PERIOD - at - _PERIOD * (period - 1),
            "_moves": change,
        }
        for way, players in change.items():
            row[f"num_{way}"] = len(players) or None
            row[f"players_{way}"] = ", ".join(game.names.get(p, str(p)) for p in players) or "None"
            row[f"ids_{way}"] = ", ".join(map(str, players)) or "0"
        row["description"] = f"ON: {row['players_on']}; OFF: {row['players_off']}"
        rows.append(row)
    return rows


def _put_on_ice(game: _Game, rows: list[Row]) -> None:
    """Every row's players on the ice, in the order of the game's roster."""
    order = {int(s["playerId"]): i for i, s in enumerate(game.spots)}
    side = {int(s["playerId"]): game.side(s["teamId"]) for s in game.spots}
    goalies = {int(s["playerId"]) for s in game.spots if s.get("positionCode") == "G"}
    on: set[int] = set()
    slots: Row = {}
    for row in rows:
        if "_moves" in row:
            # A player listed as going off and coming on in one second stays on.
            on -= set(row["_moves"]["off"])
            on |= set(row["_moves"]["on"])
            slots = {}
            for which in ("home", "away"):
                here = sorted((p for p in on if side.get(p) == which), key=order.__getitem__)
                skaters = [p for p in here if p not in goalies][:7]
                in_net = next((p for p in here if p in goalies), None)
                for name, player in [
                    *((f"{which}_on_{i}", p) for i, p in enumerate(skaters, 1)),
                    (f"{which}_goalie", in_net),
                ]:
                    slots |= {name: game.names.get(player or 0), f"{name}_id": player}
        row.update(slots)


def _until_charted(rows: list[Row]) -> list[Row]:
    """A game in progress without what its chart cannot say yet.

    The chart lists a shift once it is over, so it runs behind the plays and ends with everybody going off. It counts
    up to the last play at which it has as many skaters on the ice as the feed.
    """

    def charted(row: Row) -> bool:
        return all(
            row.get(f"{side}_skaters") == sum(row.get(f"{side}_on_{i}_id") is not None for i in range(1, 8))
            for side in ("home", "away")
        )

    known = max((i for i, row in enumerate(rows) if row["event_type"] != "CHANGE" and charted(row)), default=-1)
    for row in rows[known + 1 :]:
        for name in (*_ON_ICE, "home_goalie", "away_goalie"):
            row[name] = row[f"{name}_id"] = None
    return [row for i, row in enumerate(rows) if i <= known or row["event_type"] != "CHANGE"]


def _strengths(rows: list[Row]) -> None:
    """Strength from the shooter's side, with a line change taking the skaters of the play before it."""
    for column in ("home_skaters", "away_skaters"):
        for order in (rows, reversed(rows)):  # the last play's count, and before the first one its own
            seen = None
            for row in order:
                seen = row[column] = row.get(column) if row.get(column) is not None else seen
    kinds = [row["event_type"] for row in rows]
    for i, row in enumerate(rows):
        home, away = row["home_skaters"], row["away_skaters"]
        if home is None or away is None:
            continue
        side = row.get("event_team_type")
        row["strength_state"] = f"{away}v{home}" if side == "away" else f"{home}v{away}"
        if any(kind in _NOT_PLAYS for kind in kinds[max(i - 1, 0) : i + 2]):
            continue
        if home == away:
            row["strength_code"] = "EV"
        elif side:
            row["strength_code"] = "PP" if (home > away) == (side == "home") else "SH"
        row["strength"] = _STRENGTHS.get(row.get("strength_code") or "")


def _schema(source_ids: bool) -> dict[str, pl.DataType | type[pl.DataType]]:
    return {**_SCHEMA, "source_event_id": pl.Int64} if source_ids else _SCHEMA


def _source_game(payload: Mapping[str, Any]) -> int:
    """Validate before coercion, matching the raw producer's native ID contract."""
    game_id = payload.get("id")
    if type(game_id) is not int or not 0 < game_id < 2**63:
        raise ValueError("invalid NHL game id")
    if not isinstance(payload.get("plays"), list):
        raise ValueError(f"{game_id}: expected a plays list")
    return game_id


def _source_plays(game: _Game, payload: Mapping[str, Any], source_ids: bool) -> list[Row]:
    """Validate source identities in provider order before inserting shift events."""
    rows: list[Row] = []
    seen: set[int] = set()
    for play in payload["plays"]:
        if source_ids:
            native = play.get("eventId") if isinstance(play, Mapping) else None
            if type(native) is not int or not 0 < native < 2**63:
                raise ValueError(f"{payload['id']} play {len(rows)}: missing or invalid eventId")
            if native in seen:
                raise ValueError(f"{payload['id']}: duplicate eventId {native}")
            seen.add(native)
        row = _play_row(game, play)
        if source_ids:
            # Attach before same-clock sorting and the insertion of CHANGE rows.
            row["source_event_id"] = play["eventId"]
        rows.append(row)
    _turn_rink(rows)
    for row in rows:
        _measure(row)
    return rows


def _merge_changes(game: _Game, rows: list[Row], shifts: Iterable[_Shift]) -> list[Row]:
    """Order a game's feed and shift events together, breaking ties by event type."""
    changes = _change_rows(game, shifts, {row["period"]: row["period_type"] for row in rows})
    # A play without a clock stays where the feed has it: after the play before it.
    last: dict[int, int] = {}
    for row in rows:
        period = row["period"]
        if row["game_seconds"] is not None:
            last[period] = row["game_seconds"]
        row["_at"] = last.get(period, 0)
    for row in changes:
        row["_at"] = row["game_seconds"]
    return sorted([*rows, *changes], key=lambda r: (r["period"], r["_at"], _PRIORITY.get(r["event_type"], 9)))


def _convert_one(payload: Mapping[str, Any], shifts: Iterable[_Shift], source_ids: bool) -> pl.DataFrame:
    game = _Game(payload)
    rows = _merge_changes(game, _source_plays(game, payload, source_ids), shifts)
    _put_on_ice(game, rows)
    if payload.get("gameState", "OFF") not in _FINAL:
        rows = _until_charted(rows)
    _strengths(rows)
    home = away = 0
    for i, row in enumerate(rows):
        home = home if row.get("home_score") is None else row["home_score"]
        away = away if row.get("away_score") is None else row["away_score"]
        row.update(game.constants, event_idx=i, event_id=i, home_score=home, away_score=away)
    schema = _schema(source_ids)
    return pl.DataFrame({c: [row.get(c) for row in rows] for c in schema}, schema=schema)


def _report_shifts(html: str, spots: Iterable[Mapping[str, Any]], team: int, game_id: int) -> list[Row]:
    """One team's time-on-ice report as rows of the shift chart. The report names a player by sweater number."""
    from lxml import html as lxml_html

    wearing = {
        str(s["sweaterNumber"]): int(s["playerId"]) for s in spots if s["teamId"] == team and "sweaterNumber" in s
    }
    player: int | None = None
    rows: list[Row] = []
    found = (
        "//td[contains(@class, 'playerHeading')] | //tr[contains(@class, 'oddColor') or contains(@class, 'evenColor')]"
    )
    for node in lxml_html.fromstring(html).xpath(found):
        if node.tag == "td":
            player = wearing.get(node.text_content().split()[0]) if node.text_content().strip() else None
            continue
        cells = [cell.text_content().strip() for cell in node.xpath("./td")]
        if player is None or len(cells) != 6 or not cells[0].isdigit():
            continue
        period = "4" if cells[1] == "OT" else cells[1]  # the playoffs' overtimes have numbers
        if period.isdigit():
            start, end = (cell.split("/")[0].strip() for cell in cells[2:4])
            rows.append(
                {
                    "gameId": game_id,
                    "playerId": player,
                    "teamId": team,
                    "period": int(period),
                    "startTime": start,
                    "endTime": end,
                    "duration": cells[4],
                    "typeCode": _SHIFT,
                }
            )
    return rows


def _fetch_shifts(payload: Mapping[str, Any]) -> list[Row]:
    """A game's shift chart, or the same shifts from the two time-on-ice reports where the chart lacks a team or both.

    The chart had no rows for 28 of 60 games of 2026-27 looked at in December 2026. The reports had the nine of them tried.
    """
    from sportsdataverse.nhl.nhl_stats_rest import nhl_stats_rest_shiftcharts

    game_id = int(payload["id"])
    response = nhl_stats_rest_shiftcharts(cayenneExp=f"gameId={game_id}", return_parsed=False)
    chart: list[Row] = (response.get("data") or []) if isinstance(response, Mapping) else []
    if {int(payload[team]["id"]) for team in ("homeTeam", "awayTeam")} <= {
        shift.team for shift in _shifts(chart).get(game_id, [])
    }:
        return chart
    rows: list[Row] = []
    for letter, team in (("H", "homeTeam"), ("V", "awayTeam")):
        url = f"https://www.nhl.com/scores/htmlreports/{payload['season']}/T{letter}{game_id % 1_000_000:06d}.HTM"
        try:
            with _transport_errors(url):
                body = _text_body(download(url), url)
        except NoDataError:
            body = ""
        side = _report_shifts(body, payload.get("rosterSpots") or [], int(payload[team]["id"]), game_id) if body else []
        if not side:
            return []  # one team alone would show the other with nobody on the ice
        rows += side
    return rows


def _with_xg(
    pbp: pl.DataFrame, spots: list[Row], xg_model: str, players: pl.DataFrame | None, model_dir: str | Path | None
) -> pl.DataFrame:
    if xg_model == "v1":
        from sportsdataverse.nhl.nhl_xg import nhl_xg

        scored = nhl_xg(pbp, model_dir=model_dir)
        assert isinstance(scored, pl.DataFrame)
        # as in the second model, a shot without a location is not scored
        xg = pl.when(pl.col("shot_distance").is_not_null()).then("xg")
        keys = ["game_id", "event_id"]
        return pbp.join(scored.select(*keys, "xg"), on=keys, how="left", maintain_order="left").with_columns(xg)

    from sportsdataverse.nhl.nhl_shot_quality import _require, nhl_shot_quality

    schema = {"player_id": pl.Int64, "position_code": pl.String, "shoots_catches": pl.String}
    if players is None and pbp.height:
        from sportsdataverse.nhl.nhl_loaders import load_nhl_rosters

        rosters = load_nhl_rosters(sorted({int(season[-4:]) for season in pbp["season"].unique()}))
        players = None if rosters.is_empty() else rosters
    known = []
    if players is not None:
        _require(players, tuple(schema), "nhl_game_pbp(players=)")
        known.append(players.select(pl.col(c).cast(t) for c, t in schema.items()))
    # The game's own roster comes last, so its position wins; it does not say which side a player shoots from.
    here = pl.DataFrame([(s["playerId"], s.get("positionCode"), None) for s in spots], schema=schema, orient="row")
    scored = nhl_shot_quality(pbp, pl.concat([*known, here]), model_dir=model_dir)
    assert isinstance(scored, pl.DataFrame)
    return pbp.with_columns(scored["xg"])


@overload
def nhl_web_pbp_to_full(
    payloads: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    shifts: Iterable[Mapping[str, Any]] | None = ...,
    *,
    include_source_event_id: bool = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_web_pbp_to_full(
    payloads: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    shifts: Iterable[Mapping[str, Any]] | None = ...,
    *,
    include_source_event_id: bool = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_web_pbp_to_full(
    payloads: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    shifts: Iterable[Mapping[str, Any]] | None = None,
    *,
    include_source_event_id: bool = False,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Convert raw api-web play-by-play payloads to the shape of ``load_nhl_pbp_full``, without a request.

    The result feeds ``nhl_shot_quality``, ``nhl_xg``, ``nhl_shot_value`` and ``nhl_in_game_win_prob`` as the released
    play-by-play does. :func:`nhl_game_pbp` fetches a game, converts it with this and adds the expected goals.

    Plays stand in the order of the released files: by the clock, and within a second shots before goals, stoppages,
    penalties, line changes and faceoffs. ``sort_order`` has the feed's own order.

    The league corrects a game while it is played: plays are withdrawn, moved and numbered anew. No column names a play
    for good, so replace the whole game at each read instead of adding the new rows.

    Args:
        payloads: One payload of ``nhl_web_pbp(game_id, return_parsed=False)``, or an iterable of them.
        shifts: The rows (``"data"``) of the games' shift charts, from
            ``nhl_stats_rest_shiftcharts(cayenneExp="gameId=...", return_parsed=False)``. With them the frame has a
            ``CHANGE`` row for each line change and the players on the ice at every play. A shift the chart lists twice
            counts once. The chart of a game in progress has only the shifts that are over: after the last play it
            covers, the players on the ice are null and line changes are left out.
        include_source_event_id: Keep the NHL's positive integer eventId in an extra source_event_id column,
            null for line changes. Missing, malformed or repeated IDs within a game raise ValueError.
            Use game_id with source_event_id and keep event_id and event_idx as ordinal row keys.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per play and line change, with the columns of ``load_nhl_pbp_full`` except ``xg``, ``home_win_prob`` and
        ``away_win_prob``. ``event_idx`` and ``event_id`` number the rows of a game from 0. Games without plays give no
        rows, and of two payloads of one game the later one counts.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_web_pbp, nhl_web_pbp_to_full
            raw = nhl_web_pbp(2026020001, return_parsed=False)
            pbp = nhl_web_pbp_to_full(raw)

        With the players on the ice::

            from sportsdataverse.nhl import nhl_stats_rest_shiftcharts
            chart = nhl_stats_rest_shiftcharts(cayenneExp="gameId=2026020001", return_parsed=False)
            pbp = nhl_web_pbp_to_full(raw, chart["data"])

    See Also:
        * `fastRhockey`_ -- R companion package, whose ``nhl_game_pbp()`` this follows.

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    given = [payloads] if isinstance(payloads, Mapping) else payloads
    if include_source_event_id:
        # A newer empty snapshot supersedes old plays, just like any other replacement.
        latest = {_source_game(payload): payload for payload in given}
        games = {key: payload for key, payload in latest.items() if payload["plays"]}
    else:
        games = {int(payload["id"]): payload for payload in given if payload.get("plays")}
    charts = _shifts(shifts or ())
    out = pl.concat(
        [
            pl.DataFrame(schema=_schema(include_source_event_id)),
            *(_convert_one(game, charts.get(game_id, []), include_source_event_id) for game_id, game in games.items()),
        ]
    )
    return _as_pandas(out) if return_as_pandas else out


@overload
def nhl_game_pbp(
    game_ids: int | Iterable[int],
    *,
    include_shifts: bool = ...,
    xg_model: str | None = ...,
    players: pl.DataFrame | None = ...,
    model_dir: str | Path | None = ...,
    sleep_seconds: float = ...,
    include_source_event_id: bool = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_game_pbp(
    game_ids: int | Iterable[int],
    *,
    include_shifts: bool = ...,
    xg_model: str | None = ...,
    players: pl.DataFrame | None = ...,
    model_dir: str | Path | None = ...,
    sleep_seconds: float = ...,
    include_source_event_id: bool = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_game_pbp(
    game_ids: int | Iterable[int],
    *,
    include_shifts: bool = False,
    xg_model: str | None = None,
    players: pl.DataFrame | None = None,
    model_dir: str | Path | None = None,
    sleep_seconds: float = 0.25,
    include_source_event_id: bool = False,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch NHL games from the league's feed, during or after play, with expected goals on the unblocked shots.

    One request a game, then the conversion of :func:`nhl_web_pbp_to_full` and the shot model. The result has the shape
    of ``load_nhl_pbp_full``, which has the same plays from the morning after a game. The values do not depend on
    ``include_shifts``: neither shot model reads who is on the ice.

    Args:
        game_ids: One NHL game id or an iterable of them, such as 2026020001.
        include_shifts: Add the line changes and the players on the ice. One more request a game, or three where the
            league's shift chart is empty and its two time-on-ice reports are read instead. In a game in progress they
            run behind the plays (see :func:`nhl_web_pbp_to_full`). fastRhockey's
            ``nhl_game_pbp()`` does this unless told not to.
        xg_model: ``"v2"`` is ``nhl_shot_quality``, one model for every strength that also reads the shooter's position
            and shooting side. ``"v1"`` is ``nhl_xg``, the model of fastRhockey, which leaves out a shot right after the start of a
            period or a delayed penalty. ``None`` is the package's default for
            the NHL, ``"v2"``.
        players: ``player_id``, ``position_code`` and ``shoots_catches`` for the second model, such as
            ``load_nhl_rosters``. ``None`` loads that season's rosters: pass them when you call this over and over during
            a game. A player they do not list is scored as a shooter whose side is unknown.
        model_dir: A directory with the model files; ``None`` reads the ``nhl_xg_models`` release through its cache.
        sleep_seconds: Pause between games, in seconds.
        include_source_event_id: Keep the NHL's positive integer eventId in an extra source_event_id column,
            null for line changes. Missing, malformed or repeated IDs within a game raise ValueError.
            Use game_id with source_event_id and keep event_id and event_idx as ordinal row keys.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        The columns of :func:`nhl_web_pbp_to_full` and ``xg``. ``xg`` is null on rows that are not unblocked shots, in
        the shootout, and on a shot whose location the feed does not have yet. A game that has not started gives no rows.

    Raises:
        ValueError: ``xg_model`` is not ``"v1"`` or ``"v2"``.
        NoDataError: The feed has no such game.
        AssetFetchError: A request failed after its retries.

    Warns:
        UserWarning: With ``include_shifts``, the league has no shifts for a game yet. Its on-ice columns are null.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import nhl_game_pbp
            pbp = nhl_game_pbp(2026020001)
            print(pbp.group_by("event_team_abbr").agg(pl.col("xg").sum()))

        Following a game, with the rosters loaded once::

            from sportsdataverse.nhl import load_nhl_rosters
            rosters = load_nhl_rosters([2027])
            pbp = nhl_game_pbp(2026020001, players=rosters)

        Pipeline next step (one line)::

            pbp.filter(pl.col("event_type") == "GOAL").select("period", "period_time", "description", "xg")

    See Also:
        * `fastRhockey`_ -- R companion package, with a function of the same name.

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    from sportsdataverse.nhl.nhl_api_web import nhl_web_pbp

    model = DEFAULT_XG_MODEL["nhl"] if xg_model is None else xg_model
    if model not in ("v1", "v2"):
        raise ValueError(f"xg_model must be 'v1' or 'v2', not {xg_model!r}")
    frames, spots = [pl.DataFrame(schema=_schema(include_source_event_id))], list[Row]()
    ids = game_ids if isinstance(game_ids, Iterable) and not isinstance(game_ids, str) else [game_ids]
    for i, game_id in enumerate(dict.fromkeys(int(g) for g in ids)):
        if i and sleep_seconds > 0:
            time.sleep(sleep_seconds)
        payload = nhl_web_pbp(game_id, return_parsed=False)
        if not isinstance(payload, Mapping):
            raise ValueError(f"{game_id}: expected NHL game payload")
        if include_source_event_id and _source_game(payload) != game_id:
            raise ValueError(f"{game_id}: mismatched NHL game id")
        chart: list[Row] = []
        if include_shifts and payload.get("plays"):
            chart = _fetch_shifts(payload)
            if not chart:
                warnings.warn(
                    f"the league has no shifts for game {game_id} yet: its on-ice columns are null",
                    UserWarning,
                    stacklevel=2,
                )
        frames.append(nhl_web_pbp_to_full(payload, chart, include_source_event_id=include_source_event_id))
        spots += payload.get("rosterSpots") or []
    out = _with_xg(pl.concat(frames), spots, model, players, model_dir)
    return _as_pandas(out) if return_as_pandas else out
