"""The NHL's own play-by-play and shift chart as the tables of the shared play-by-play record.

The map is data: ``_common/data/canon/map_hockey_nhl.yaml`` says what each play, shot type and penalty is called in the
record, and where each field of the feed goes or why it has no place. :func:`nhl_record` applies it to what
``nhl_web_pbp(game_id, return_parsed=False)`` returns, and to a game's shift chart. Pass its tables to
:func:`sportsdataverse._common.canon_record.make_record` for a full hockey record, in the same tables as
``sportsdataverse/hockeytech/_canon_adapt.py`` gives for the other leagues.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from functools import lru_cache
from importlib import resources
from typing import Any, NamedTuple

import polars as pl

from sportsdataverse._common.canon_schema import frame, tables
from sportsdataverse._common.canon_vocab import sources

__all__ = ["nhl_map", "nhl_record"]

Row = dict[str, Any]

_SOURCE = "nhl"
_PERIOD = 1200
_GOAL_LINE = 89.0
_SHIFT = 517  # the chart's typeCode of a shift; its other rows are goals
_THREE_ON_THREE = 2016  # the first season of three-on-three overtime, by the year it ends
_SEASON_TYPES = {1: "preseason", 2: "regular", 3: "postseason"}
_STATUS = {"OFF": "final", "FINAL": "final", "OVER": "final", "LIVE": "in_progress", "CRIT": "in_progress"}
_DECIDED = {"REG": "regulation", "OT": "ot", "SO": "so"}
_PERIOD_TYPES = {"REG": "regulation", "OT": "overtime", "SO": "shootout"}
_TIMEOUTS = {"home-timeout": "home", "visitor-timeout": "away"}
#: A situation code with one shooter and the other side's goalie: away goalie, away skaters, home skaters, home goalie.
_ONE_ON_ONE = ("1010", "0101")
#: Plays that open a stretch of play: the players are those coming on, not those who just left.
_OPENS = ("faceoff", "period-start")
_PLAY_TABLES = ("events", "event_participants", "hockey_events")

#: A role, its slot, and the detail that has the player.
_ROLES: dict[str, tuple[tuple[str, int, str], ...]] = {
    "shot-on-goal": (("shooter", 1, "shootingPlayerId"), ("goalie", 1, "goalieInNetId")),
    "missed-shot": (("shooter", 1, "shootingPlayerId"), ("goalie", 1, "goalieInNetId")),
    "failed-shot-attempt": (("shooter", 1, "shootingPlayerId"), ("goalie", 1, "goalieInNetId")),
    "blocked-shot": (("shooter", 1, "shootingPlayerId"), ("blocker", 1, "blockingPlayerId")),
    "goal": (
        ("shooter", 1, "scoringPlayerId"),
        ("goalie", 1, "goalieInNetId"),
        ("assist", 1, "assist1PlayerId"),
        ("assist", 2, "assist2PlayerId"),
    ),
    "hit": (("hitter", 1, "hittingPlayerId"), ("hittee", 1, "hitteePlayerId")),
    "faceoff": (("faceoff_winner", 1, "winningPlayerId"), ("faceoff_loser", 1, "losingPlayerId")),
    "giveaway": (("giveaway_by", 1, "playerId"),),
    "takeaway": (("takeaway_by", 1, "playerId"),),
    "penalty": (
        ("penalty_on", 1, "committedByPlayerId"),
        ("drawn_by", 1, "drawnByPlayerId"),
        ("served_by", 1, "servedByPlayerId"),
    ),
}


class _Shift(NamedTuple):
    player: int
    team: int
    period: int
    start: int
    end: int


class _Play(NamedTuple):
    """A play of the feed with what is read from it more than once."""

    raw: Mapping[str, Any]
    details: Mapping[str, Any]
    kind: str
    period: int
    period_type: str
    elapsed: int


class _Game(NamedTuple):
    """What a play needs to know of its game."""

    key: str
    home: int
    away: int
    overtime: int
    people: dict[int, Mapping[str, Any]]
    shifts: dict[int, list[_Shift]]  # by period


@lru_cache(maxsize=1)
def nhl_map() -> dict[str, Any]:
    """The map file, read once."""
    import yaml

    path = resources.files("sportsdataverse._common") / "data" / "canon" / "map_hockey_nhl.yaml"
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def _key(number: int | None) -> str | None:
    """The NHL's id of a game, team or player as a key."""
    return None if number is None else f"{_SOURCE}:{int(number)}"


def _seconds(clock: str | None) -> int | None:
    """``"MM:SS"`` in seconds."""
    if not clock or ":" not in clock:
        return None
    minutes, seconds = clock.split(":")
    return int(minutes) * 60 + int(seconds)


def _plays(payload: Mapping[str, Any]) -> list[_Play]:
    """The plays in the order they happened. Before 2019-20 some stand a second or two out of place in the feed."""
    plays = []
    seen: set[str] = set()
    for raw in sorted(payload.get("plays") or [], key=lambda p: p["sortOrder"]):
        # Text is the canonical identity in events, participants and hockey_events.
        event_id = str(raw["eventId"])
        if event_id in seen:
            raise ValueError(f"{payload['id']}: duplicate eventId {event_id}")
        seen.add(event_id)
        period = raw["periodDescriptor"]
        elapsed = _seconds(raw.get("timeInPeriod")) or 0
        kind = raw["typeDescKey"]
        plays.append(_Play(raw, raw.get("details") or {}, kind, period["number"], period["periodType"], elapsed))
    # stable, so plays of one second keep the feed's order
    return sorted(plays, key=lambda p: (p.period, p.elapsed))


def _overtime_length(plays: list[_Play], postseason: bool) -> int:
    """Seconds of an overtime, from the clock of its plays; a game without one has the length it would have had."""
    lengths = [
        play.elapsed + left
        for play in plays
        if play.period_type == "OT" and (left := _seconds(play.raw.get("timeRemaining"))) is not None
    ]
    return max(lengths, default=_PERIOD if postseason else 300)


def _shifts(chart: Iterable[Mapping[str, Any]]) -> dict[int, list[_Shift]]:
    """The chart's shifts by game, by player and start, without its goal rows.

    A few charts end a shift at 00:00 that lasted the whole period: the end is then the start and the duration. A few
    list a shift twice, or a part of one beside the whole: only the whole one is kept.
    """
    listed: dict[int, list[_Shift]] = {}
    for row in chart:
        start, end, lasted = (_seconds(row.get(name)) for name in ("startTime", "endTime", "duration"))
        if row.get("typeCode") != _SHIFT or start is None:
            continue
        if (end is None or end <= start) and lasted:
            end = start + lasted
        if end is not None and end > start:
            shift = _Shift(row["playerId"], row["teamId"], row["period"], start, end)
            listed.setdefault(row["gameId"], []).append(shift)
    games: dict[int, list[_Shift]] = {}
    for game, shifts in listed.items():
        kept = games.setdefault(game, [])
        for shift in sorted(shifts, key=lambda s: (s.player, s.period, s.start, -s.end)):
            last = kept[-1] if kept else None
            if not (last and last[:3] == shift[:3] and shift.end <= last.end):
                kept.append(shift)
    return games


def _on_ice(game: _Game, play: _Play) -> dict[int, list[int]]:
    """Each team's players on the ice by the chart; empty without one, and in the shootout."""
    opens = play.kind in _OPENS
    found: dict[int, list[int]] = {}
    for shift in game.shifts.get(play.period, []) if play.period_type != "SO" else []:
        on = shift.start <= play.elapsed < shift.end if opens else shift.start < play.elapsed <= shift.end
        if on and shift.player not in found.setdefault(shift.team, []):
            found[shift.team].append(shift.player)
    return found


def _is_goalie(game: _Game, player: int) -> bool:
    return (game.people.get(player) or {}).get("positionCode") == "G"


def _side_signs(game: _Game, plays: list[_Play]) -> dict[int, int]:
    """Period to 1 where the home team attacks +x, -1 where it attacks -x, from the zones the plays are said to be in.

    For the seasons before the feed says which side the home team defends. A blocked shot's zone is its blocker's, so
    those have no vote.
    """
    votes: dict[int, int] = {}
    for play in plays:
        x, zone = play.details.get("xCoord"), play.details.get("zoneCode")
        if not x or zone not in ("O", "D") or play.kind == "blocked-shot":
            continue
        toward = (x > 0) == (zone == "O")
        at_home = play.details.get("eventOwnerTeamId") == game.home
        votes[play.period] = votes.get(play.period, 0) + (1 if toward == at_home else -1)
    return {period: 1 if vote > 0 else -1 for period, vote in votes.items() if vote}


def _faced_goalie(game: _Game, play: _Play, team: int, other: int) -> int | None:
    """Only a shot against this side can establish its goalie for nearby plays."""
    if ("goalie", 1, "goalieInNetId") not in _ROLES.get(play.kind, ()):
        return None
    goalie = play.details.get("goalieInNetId")
    if goalie is None or play.period_type == "SO" or play.details.get("eventOwnerTeamId") != other:
        return None
    if isinstance(goalie, str) and goalie.isdecimal():
        goalie = int(goalie)
    if not isinstance(goalie, int) or goalie <= 0 or isinstance(goalie, bool):
        return None
    code = play.raw.get("situationCode")
    if code and len(code) == 4 and code[3 if team == game.home else 0] == "0":
        return None
    player = game.people.get(goalie, {})
    if player.get("teamId") not in (None, team) or player.get("positionCode") not in (None, "G"):
        return None
    return goalie


def _goalie_gaps(faced: list[int | None]) -> list[int | None]:
    """Carry one-sided evidence at the edges but leave a gap between distinct goalies."""
    known: list[int | None] = []
    previous = None
    for goalie in faced:
        previous = goalie or previous
        known.append(previous)
    following = None
    for i in range(len(faced) - 1, -1, -1):
        following = faced[i] or following
        if known[i] is None:
            known[i] = following
        elif following is not None and known[i] != following:
            known[i] = None
    return known


def _known_goalies(game: _Game, plays: list[_Play]) -> dict[int, list[int | None]]:
    """Keep the same event indices in both passes, including plays with no observation."""
    return {
        team: _goalie_gaps([_faced_goalie(game, play, team, other) for play in plays])
        for team, other in ((game.home, game.away), (game.away, game.home))
    }


def _goalie(game: _Game, team: int, in_net: bool | None, on_ice: list[int], known: int | None) -> int | None:
    """The team's goalie in the net: the chart's, else the one known from the shots; none when the net is empty."""
    if in_net is False:
        return None
    charted = [player for player in on_ice if _is_goalie(game, player)]
    if len(charted) == 1:
        return charted[0]
    # without a situation code, a chart with skaters and no goalie says the net is empty
    return None if in_net is None and on_ice else known


def _type(play: _Play) -> tuple[str, str]:
    """The play's family and type."""
    family, kind = nhl_map()["events"].get(play.kind, "unknown.unknown").split(".")
    if family == "shot":
        if play.period_type == "SO":
            kind = "shootout_attempt"
        elif play.raw.get("situationCode") in _ONE_ON_ONE:
            kind = "penalty_shot"
    if play.kind == "stoppage" and _timeout_side(play):
        kind = "timeout"
    return family, kind


def _timeout_side(play: _Play) -> str | None:
    """The side that called its timeout in a stoppage."""
    words = (play.details.get("reason"), play.details.get("secondaryReason"))
    return next((_TIMEOUTS[word] for word in words if word in _TIMEOUTS), None)


def _subtype(play: _Play) -> str | None:
    mapped, details = nhl_map(), play.details
    if play.kind == "penalty":
        subtype: str | None = mapped["penalties"].get(details.get("typeCode"))
        return "double_minor" if subtype == "minor" and details.get("duration") == 4 else subtype
    kind: str | None = mapped["shot_types"].get(details.get("shotType"))
    return kind


def _event(game: _Game, play: _Play, seq: int, before: dict[int, int], after: dict[int, int]) -> Row:
    details, raw = play.details, play.raw
    family, kind = _type(play)
    is_shot = family == "shot"
    shootout = play.period_type == "SO"
    team: int | None = details.get("eventOwnerTeamId")
    if kind == "timeout":
        team = game.home if _timeout_side(play) == "home" else game.away
    counts = play.kind == "goal" and not shootout
    overtimes = max(play.period - 4, 0)
    start = (play.period - 1) * _PERIOD if play.period <= 3 else 3 * _PERIOD + overtimes * game.overtime
    length = _PERIOD if play.period <= 3 else game.overtime
    return {
        "game_key": game.key,
        "event_key": f"{game.key}:{raw['eventId']}",
        "event_seq": seq,
        "source": _SOURCE,
        "source_event_id": str(raw["eventId"]),
        "source_row_key": str(raw["eventId"]),
        "source_seq": raw["sortOrder"],
        "source_mask": 1 << sources()[_SOURCE]["bit"],
        "period": play.period,
        "period_type": _PERIOD_TYPES.get(play.period_type),
        "clock_s": None if shootout else float(length - play.elapsed),
        "game_s_remaining": float(3 * _PERIOD - start - play.elapsed) if play.period <= 3 else None,
        "game_s_elapsed": float(start + play.elapsed),
        "team_key": _key(team),
        "event_family": family,
        "event_type": kind,
        "event_subtype": _subtype(play),
        "outcome": nhl_map()["outcomes"].get(play.kind),
        "points": int(counts) if is_shot else None,
        "scoring_team_key": _key(team) if counts else None,
        "home_score_before": before[game.home],
        "away_score_before": before[game.away],
        "home_score_after": after[game.home],
        "away_score_after": after[game.away],
        "source_type_id": str(raw["typeCode"]),
        "source_type_text": play.kind,
    }


def _name(person: Mapping[str, Any]) -> str | None:
    parts = ((person.get(name) or {}).get("default") for name in ("firstName", "lastName"))
    return " ".join(part for part in parts if part) or None


def _jersey(person: Mapping[str, Any]) -> str | None:
    number = person.get("sweaterNumber")
    return None if number is None else str(number)


def _participants(game: _Game, play: _Play) -> list[Row]:
    rows = []
    for role, slot, field in _ROLES.get(play.kind, ()):
        player = play.details.get(field)
        if player is None:
            continue
        person = game.people.get(player) or {}
        rows.append(
            {
                "game_key": game.key,
                "event_key": f"{game.key}:{play.raw['eventId']}",
                "role": role,
                "slot": slot,
                "player_key": _key(player),
                "team_key": _key(person.get("teamId")),
                "jersey": _jersey(person),
                "position": person.get("positionCode"),
                "name_text": _name(person),
                "source": _SOURCE,
                "source_player_id": str(player),
            }
        )
    return rows


def _place(game: _Game, play: _Play, signs: Mapping[int, int], is_shot: bool) -> Row:
    """Where the play is, with the home team attacking +x, and how far a shot was from the net it was taken at."""
    x, y = play.details.get("xCoord"), play.details.get("yCoord")
    side = play.raw.get("homeTeamDefendingSide")
    sign = {"left": 1, "right": -1}.get(side) if side else signs.get(play.period)
    if x is None or y is None or sign is None:
        return {}
    x, y = float(x * sign) + 0.0, float(y * sign) + 0.0  # no minus zero
    place: Row = {"x_ft": x, "y_ft": y, "coord_source_frame": "nhl_feet"}
    if is_shot:
        out = _GOAL_LINE - (x if play.details.get("eventOwnerTeamId") == game.home else -x)
        place["shot_distance_ft"] = math.hypot(out, y)
        place["shot_angle_deg"] = math.degrees(math.atan2(abs(y), out))
    return place


def _hockey_event(
    game: _Game, play: _Play, signs: Mapping[int, int], known: tuple[int | None, int | None], shootout_round: int | None
) -> Row:
    details = play.details
    is_shot = nhl_map()["events"].get(play.kind, "").startswith("shot.")
    code = play.raw.get("situationCode")
    shootout = play.period_type == "SO"
    away_net, away_skaters, home_skaters, home_net = (
        (int(digit) for digit in code) if code and len(code) == 4 and not shootout else (None,) * 4
    )
    nets = {game.home: home_net, game.away: away_net}
    on_ice = _on_ice(game, play)
    goalies = {
        team: None
        if shootout
        else _goalie(game, team, None if nets[team] is None else nets[team] == 1, on_ice.get(team, []), known[i])
        for i, team in enumerate((game.home, game.away))
    }
    facing = game.away if details.get("eventOwnerTeamId") == game.home else game.home
    penalty = play.kind == "penalty"

    def skaters(team: int) -> list[str] | None:
        if not on_ice:
            return None
        return sorted(f"{_SOURCE}:{player}" for player in on_ice.get(team, []) if not _is_goalie(game, player))

    return {
        "game_key": game.key,
        "event_key": f"{game.key}:{play.raw['eventId']}",
        "skaters_home": home_skaters,
        "skaters_away": away_skaters,
        "home_goalie_key": _key(goalies[game.home]),
        "away_goalie_key": _key(goalies[game.away]),
        "on_ice_home": skaters(game.home),
        "on_ice_away": skaters(game.away),
        "on_ice_source": "shifts" if on_ice else None,
        **_place(game, play, signs, is_shot),
        "empty_net": nets[facing] == 0 if is_shot and nets[facing] is not None else None,
        "reason": details.get("reason"),
        "reason_detail": details.get("secondaryReason"),
        "shootout_round": shootout_round,
        "penalty_name": details.get("descKey") if penalty else None,
        "penalty_minutes": float(details["duration"]) if penalty and details.get("duration") is not None else None,
        "is_bench": (details.get("typeCode") == "BEN" or "committedByPlayerId" not in details) if penalty else None,
    }


def _game_row(payload: Mapping[str, Any], plays: list[_Play], game: _Game) -> Row:
    """The game's own row. A game still being played has the score so far and is decided by nothing yet."""
    season = int(str(payload["season"])[-4:])
    kind = payload.get("gameType")
    postseason = kind == 3
    status = _STATUS.get(payload.get("gameState") or "")
    last = (payload.get("gameOutcome") or {}).get("lastPeriodType")
    overtime = any(play.period_type == "OT" for play in plays)
    five = game.overtime == _PERIOD
    start = payload.get("startTimeUTC")
    return {
        "game_key": game.key,
        "sport": "hockey",
        "league": "nhl",
        "season": season,
        "source_season_id": str(payload["season"]),
        "season_type": _SEASON_TYPES.get(kind or 0),
        "season_type_id": kind if kind in _SEASON_TYPES else None,
        "is_postseason": postseason,
        "game_date": date.fromisoformat(payload["gameDate"]),
        "start_time_utc": datetime.fromisoformat(start.replace("Z", "+00:00")) if start else None,
        "home_team_key": _key(game.home),
        "away_team_key": _key(game.away),
        "status": status,
        "regulation_periods": payload.get("regPeriods") or 3,
        "period_seconds": float(_PERIOD),
        "ot_period_seconds": float(game.overtime) if overtime else None,
        "ot_format": ("5v5" if five else "3v3" if season >= _THREE_ON_THREE else "4v4") if overtime else None,
        "home_final": payload["homeTeam"].get("score"),
        "away_final": payload["awayTeam"].get("score"),
        "final_source": _SOURCE,
        "decided_by": _DECIDED.get(last or "") if status == "final" else None,
        "has_participants": True,
        "has_text": False,
        "has_coords": any("xCoord" in play.details for play in plays),
        "has_lineups": bool(game.shifts),
        "has_box_official": False,
        "sources": [_SOURCE],
    }


def _roster(game: _Game) -> list[Row]:
    return [
        {
            "game_key": game.key,
            "team_key": _key(person["teamId"]),
            "player_key": _key(player),
            "name": _name(person),
            "jersey": _jersey(person),
            "position": person.get("positionCode"),
            "source": _SOURCE,
            "source_player_id": str(player),
        }
        for player, person in game.people.items()
    ]


def _shift_rows(game: _Game, shifts: list[_Shift]) -> list[Row]:
    rows: list[Row] = []
    for shift in shifts:
        first = not rows or rows[-1]["player_key"] != _key(shift.player)
        rows.append(
            {
                "game_key": game.key,
                "team_key": _key(shift.team),
                "player_key": _key(shift.player),
                "shift_seq": 1 if first else rows[-1]["shift_seq"] + 1,
                "period": shift.period,
                "start_s": float(shift.start),
                "end_s": float(shift.end),
                "source": _SOURCE,
            }
        )
    return rows


def _one_game(payload: Mapping[str, Any], shifts: list[_Shift]) -> dict[str, list[Row]]:
    plays = _plays(payload)
    by_period: dict[int, list[_Shift]] = {}
    for shift in shifts:
        by_period.setdefault(shift.period, []).append(shift)
    game = _Game(
        key=f"{_SOURCE}:{payload['id']}",
        home=payload["homeTeam"]["id"],
        away=payload["awayTeam"]["id"],
        overtime=_overtime_length(plays, payload.get("gameType") == 3),
        people={person["playerId"]: person for person in payload.get("rosterSpots") or []},
        shifts=by_period,
    )
    signs, goalies = _side_signs(game, plays), _known_goalies(game, plays)
    score, attempts = ({game.home: 0, game.away: 0} for _ in range(2))
    rows: dict[str, list[Row]] = {name: [] for name in _PLAY_TABLES}
    for i, play in enumerate(plays):
        before, team, shootout_round = dict(score), play.details.get("eventOwnerTeamId"), None
        if play.period_type == "SO" and _type(play)[0] == "shot" and team in attempts:
            attempts[team] += 1
            shootout_round = attempts[team]
        elif play.kind == "goal" and team in score:
            score[team] += 1
        known = (goalies[game.home][i], goalies[game.away][i])
        rows["events"].append(_event(game, play, i + 1, before, score))
        rows["event_participants"].extend(_participants(game, play))
        rows["hockey_events"].append(_hockey_event(game, play, signs, known, shootout_round))
    return {
        "games": [_game_row(payload, plays, game)],
        "game_roster": _roster(game),
        **rows,
        "hockey_shifts": _shift_rows(game, shifts),
    }


def nhl_record(
    games: Iterable[Mapping[str, Any]], shifts: Iterable[Mapping[str, Any]] | None = None
) -> dict[str, pl.DataFrame]:
    """The NHL's play-by-play as the tables of the shared play-by-play record.

    Every play of the feed is one event, under the feed's own ``eventId``. The skaters of a play and an empty net are the
    feed's situation code. The goalie in the net is the shift chart's, or without a chart the one the shots before and
    after the play agree on. The final score is the feed's, so a shootout's winner has the extra goal there and not in
    the events' running score.

    Args:
        games: One raw play-by-play payload per game, from ``nhl_web_pbp(game_id, return_parsed=False)``.
        shifts: The rows (``"data"``) of the same games' shift charts, from
            ``nhl_stats_rest_shiftcharts(..., return_parsed=False)``. Some games have no chart in that feed, and their
            events have no players on the ice.

    Returns:
        dict[str, pl.DataFrame]: ``games``, ``game_roster``, ``events``, ``event_participants``, ``hockey_events`` (the
        skaters, the goalies and the place of each event) and ``hockey_shifts``. Every id is text that starts with
        ``nhl:``.

    Example:
        Quick start::

            from sportsdataverse._common.canon_record import make_record, validate_record
            from sportsdataverse.nhl import nhl_stats_rest_shiftcharts, nhl_web_pbp
            from sportsdataverse.nhl._canon_adapt import nhl_record
            game = nhl_web_pbp(2025020900, return_parsed=False)
            chart = nhl_stats_rest_shiftcharts(cayenneExp="gameId=2025020900", return_parsed=False)
            record = validate_record(make_record("hockey", nhl_record([game], chart["data"])))
    """
    charts = _shifts(shifts or ())
    rows: dict[str, list[Row]] = {}
    for payload in games:
        for name, found in _one_game(payload, charts.get(payload["id"], [])).items():
            rows.setdefault(name, []).extend(found)
    schema = tables("hockey")
    return {name: frame(schema[name], found) for name, found in rows.items()}
