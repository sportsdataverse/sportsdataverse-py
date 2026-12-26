"""Parsers for the generated ``laliganacional`` wrappers (Argentina's Liga Nacional and Liga Femenina).

Each public ``parse_laliganacional_*`` takes the dict a wrapper returns with ``return_parsed=False`` (``{"rows": ...,
"_request": {...}}`` from :mod:`laliganacional_runtime`) and follows the package parser contract: a polars frame by
default, pandas with ``return_as_pandas=True``, snake_case columns, and a zero-row frame with the documented columns
and dtypes, never an exception, for an empty or unrecognized input.

**Season** is the END year (2027 = 2026-27). ``game_id`` is the date and both team ids (``20261203-112566-114607``):
the site has no lasting game id, only a token that changes on every request (``game_token`` of the schedule).
``team_id`` is the site's id of a team in one season; ``club_id`` stays the same over the seasons.
"""

from __future__ import annotations

from datetime import date, datetime, time
from typing import Any, TypeAlias
from collections.abc import Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.basketball.laliganacional.laliganacional_runtime import game_id, season_of
from sportsdataverse.errors import _data_only

__all__ = [
    "parse_laliganacional_box_players",
    "parse_laliganacional_box_teams",
    "parse_laliganacional_game",
    "parse_laliganacional_groups",
    "parse_laliganacional_pbp",
    "parse_laliganacional_periods",
    "parse_laliganacional_phases",
    "parse_laliganacional_roster",
    "parse_laliganacional_schedule",
    "parse_laliganacional_shots",
    "parse_laliganacional_standings",
]

Frame: TypeAlias = pl.DataFrame | pd.DataFrame
INT, F, S, B, D, LOCAL = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean, pl.Date, pl.Datetime("us")


def _number(v: Any) -> float | None:
    try:
        return None if isinstance(v, bool) else float(str(v).replace(",", ".").rstrip("%"))
    except ValueError:
        return None


def _int(v: Any) -> int | None:
    if isinstance(v, int) and not isinstance(v, bool):
        return v
    number = _number(v)
    return int(number) if number is not None and number.is_integer() else None


def _iso(kind: Any) -> Callable[[Any], Any]:
    def parse(v: Any) -> Any:
        try:
            return kind.fromisoformat(v)
        except (TypeError, ValueError):
            return None

    return parse


_COERCE: dict[Any, Callable[[Any], Any]] = {
    INT: _int,
    F: _number,
    S: lambda v: (" ".join(str(v).split()) or None) if isinstance(v, (str, int)) else None,
    B: lambda v: v if isinstance(v, bool) else None,
    D: _iso(date),
    LOCAL: _iso(datetime),
}

_KEYS = {"game_id": S, "season": INT}
_TEAM = {"team_id": INT, "team": S, "is_home": B}
_BOX = {
    "minutes": F,
    "points": INT,
    "fg2_made": INT,
    "fg2_attempted": INT,
    "fg3_made": INT,
    "fg3_attempted": INT,
    "ft_made": INT,
    "ft_attempted": INT,
    "offensive_rebounds": INT,
    "defensive_rebounds": INT,
    "rebounds": INT,
    "assists": INT,
    "steals": INT,
    "turnovers": INT,
    "blocks": INT,
    "shots_blocked_against": INT,
    "fouls": INT,
    "fouls_drawn": INT,
    "efficiency": INT,
}
#: The site's key of each plain box score column.
_BOX_KEYS = {
    "points": "Puntos",
    "offensive_rebounds": "ReboteOfensivo",
    "defensive_rebounds": "ReboteDefensivo",
    "rebounds": "RebotesTotales",
    "assists": "Asistencias",
    "steals": "Recuperaciones",
    "turnovers": "Perdidas",
    "blocks": "TaponCometido",
    "shots_blocked_against": "TaponRecibido",
    "fouls": "FaltaCometida",
    "fouls_drawn": "FaltaRecibida",
    "efficiency": "Valoracion",
}
_CLOCK = {"period": INT, "clock": S, "seconds_remaining": INT}
_PLAYER = {"player_id": INT, "player_name": S, "jersey_number": S}

#: ``{short: {column: dtype}}``: the documented schema of each frame.
SCHEMAS: dict[str, dict[str, Any]] = {
    "schedule": {
        "league": S,
        **_KEYS,
        "game_date": D,
        "tipoff_local": LOCAL,
        "home_club_id": INT,
        "home_team_id": INT,
        "home_team": S,
        "away_club_id": INT,
        "away_team_id": INT,
        "away_team": S,
        "home_score": INT,
        "away_score": INT,
        "tv_channels": S,
        "game_token": S,
    },
    "game": {
        "league": S,
        **_KEYS,
        "game_date": D,
        "tipoff_local": LOCAL,
        "venue": S,
        "home_club_id": INT,
        "home_team_id": INT,
        "home_team": S,
        "away_club_id": INT,
        "away_team_id": INT,
        "away_team": S,
        "home_score": INT,
        "away_score": INT,
        "home_coach": S,
        "away_coach": S,
    },
    "periods": {**_KEYS, "period": INT, "home_team_id": INT, "away_team_id": INT, "home_score": INT, "away_score": INT},
    "box_players": {**_KEYS, **_TEAM, **_PLAYER, "is_starter": B, **_BOX, "plus_minus": INT},
    "box_teams": {**_KEYS, **_TEAM, **_BOX},
    "pbp": {
        **_KEYS,
        "event_index": INT,
        "action_number": INT,
        **_CLOCK,
        "wall_clock": S,
        **_TEAM,
        **_PLAYER,
        "coach_id": INT,
        "event_type": S,
        "shot_value": INT,
        "shot_made": B,
        "points": INT,
        "home_score": INT,
        "away_score": INT,
    },
    "shots": {
        **_KEYS,
        "shot_index": INT,
        "action_number": INT,
        **_CLOCK,
        **_TEAM,
        **_PLAYER,
        "shot_value": INT,
        "shot_made": B,
        "zone": S,
        "x_percent": F,
        "y_percent": F,
    },
    "phases": {"league": S, "phase_id": INT, "phase": S},
    "groups": {"phase_id": INT, "group_id": INT, "group": S},
    "standings": {
        "league": S,
        "phase_id": INT,
        "group_id": INT,
        "position": INT,
        "club_id": INT,
        "team_id": INT,
        "team": S,
        "games": INT,
        "wins": INT,
        "losses": INT,
        "points_for": INT,
        "points_against": INT,
        "points": INT,
        "win_percentage": F,
    },
    "roster": {"league": S, "club_id": INT, "team_id": INT, "player_id": INT, "player_name": S},
}

_STANDINGS_HEADS = {
    "position": "Posicion",
    "team": "Equipo",
    "games": "PJ",
    "wins": "PG",
    "losses": "PP",
    "points_for": "PF",
    "points_against": "PC",
    "points": "PTOS",
    "win_percentage": "%VICT",
}


def _frame(short: str, rows: list[dict[str, Any]], return_as_pandas: bool) -> Frame:
    schema = SCHEMAS[short]
    data = {col: [_COERCE[dtype](r.get(col)) for r in rows] for col, dtype in schema.items()}
    df = pl.DataFrame(data, schema=schema)
    return _as_pandas(df) if return_as_pandas else df


def _dicts(value: Any) -> list[dict[str, Any]]:
    return [r for r in value if isinstance(r, dict)] if isinstance(value, list) else []


def _request(raw: Any) -> dict[str, Any]:
    """What was asked for: the league and the ids in the URL."""
    asked = raw.get("_request") if isinstance(raw, dict) else None
    return {k: v for k, v in asked.items() if k != "kind"} if isinstance(asked, dict) else {}


def _rows(raw: Any) -> list[dict[str, Any]]:
    """The dict rows of a list route, each with the league and ids asked for."""
    asked = _request(raw)
    return [{**asked, **r} for r in _dicts(raw.get("rows") if isinstance(raw, dict) else raw)]


def _game(raw: Any) -> dict[str, Any]:
    """A game's object with every part in place."""
    body = raw.get("rows") if isinstance(raw, dict) else None
    body = body if isinstance(body, dict) else {}
    game = body.get("game")
    return {
        "game": game if isinstance(game, dict) else {},
        **{part: _dicts(body.get(part)) for part in ("periods", "box", "plays", "shots")},
    }


def _side(game: dict[str, Any], is_home: Any) -> dict[str, Any]:
    """The keys of a row that belongs to one team, or to neither (``is_home`` null)."""
    keys = {"game_id": game.get("game_id"), "season": game.get("season"), "is_home": is_home}
    if isinstance(is_home, bool):
        side = "home" if is_home else "away"
        keys.update(team_id=game.get(f"{side}_team_id"), team=game.get(f"{side}_team"))
    return keys


def _box_row(line: dict[str, Any]) -> dict[str, Any]:
    """The box score columns of a player's or a team's line."""
    row = {col: line.get(key) for col, key in _BOX_KEYS.items()}
    for col, key in (("fg2", "TirosDos"), ("fg3", "TirosTres"), ("ft", "TirosLibres")):
        shot = line.get(key)
        shot = shot if isinstance(shot, dict) else {}
        row[f"{col}_made"], row[f"{col}_attempted"] = shot.get("Aciertos"), shot.get("Totales")
    minutes, _, seconds = str(line.get("TiempoJuego")).partition(":")
    if minutes.isdigit() and seconds.isdigit():
        row["minutes"] = int(minutes) + int(seconds) / 60
    return row


def _seconds(clock: Any) -> int | None:
    minutes, _, seconds = str(clock).partition(":")
    return int(minutes) * 60 + int(seconds) if minutes.isdigit() and seconds.isdigit() else None


def _shot(event_type: Any) -> dict[str, Any]:
    """Value, result and points of an attempt: ``CANASTA-2P`` is a basket, ``TIRO2-FALLADO`` a miss."""
    text = str(event_type)
    made = text.startswith("CANASTA-")
    if not made and not (text.startswith("TIRO") and text.endswith("-FALLADO")):
        return {}
    value = _int(text[8:9] if made else text[4:5])
    return {"shot_value": value, "shot_made": made, "points": value if made else 0}


def _play_rows(game: dict[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for i, play in enumerate(game["plays"], start=1):
        person = "coach_id" if play.get("is_coach") else "player_id"
        rows.append(
            {
                **_side(game["game"], play.get("is_home")),
                **{k: play.get(k) for k in ("action_number", "event_type", "period", "clock", "wall_clock")},
                **{k: play.get(k) for k in ("jersey_number", "home_score", "away_score")},
                **_shot(play.get("event_type")),
                "event_index": i,
                "seconds_remaining": _seconds(play.get("clock")),
                person: play.get("person_id"),
                "player_name": None if play.get("is_coach") else play.get("person_name"),
            }
        )
    return rows


@_data_only
def parse_laliganacional_schedule(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the season's game list.

    Args:
        raw: the wrapper's raw record (``return_parsed=False``): ``{"rows": [game, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game, oldest first, played or not. Scores are null until the game has one. A game without a
        readable date comes last, with null dates, season and ``game_id``. A typed zero-row frame for empty or
        malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_schedule

            laliganacional_schedule(league="laliga").drop_nulls("home_score")
    """
    rows = []
    for g in _rows(raw):
        try:
            tipoff: datetime | None = datetime.strptime(str(g.get("fecha")), "%d/%m/%Y %H:%M")
        except ValueError:
            tipoff = None
        if tipoff is None and not g.get("idPartido"):
            continue
        home, away = g.get("idEquipoLocal"), g.get("idEquipoVisitante")
        scores = [_int(g.get("resultadoLocal")), _int(g.get("resultadoVisitante"))]
        channels = g.get("televisiones")
        rows.append(
            {
                "league": g.get("league"),
                "game_id": game_id(tipoff, home, away) if tipoff else None,
                "season": season_of(tipoff) if tipoff else None,
                "game_date": tipoff.date().isoformat() if tipoff else None,
                "tipoff_local": tipoff.isoformat() if tipoff and tipoff.time() != time(0) else None,
                "home_club_id": g.get("idClubLocal"),
                "home_team_id": home,
                "home_team": g.get("equipoLocal"),
                "away_club_id": g.get("idClubVisitante"),
                "away_team_id": away,
                "away_team": g.get("equipoVisitante"),
                "home_score": scores[0] if any(scores) else None,
                "away_score": scores[1] if any(scores) else None,
                "tv_channels": "; ".join(filter(None, map(str, channels))) if isinstance(channels, list) else None,
                "game_token": g.get("idPartido"),
            }
        )
    rows.sort(key=lambda r: (r["game_date"] or "9", r["tipoff_local"] or "", r["game_id"] or ""))
    return _frame("schedule", rows, return_as_pandas)


@_data_only
def parse_laliganacional_game(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's header.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": {...}, ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row: date, arena, teams, coaches and the final score. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_game, laliganacional_schedule

            token = laliganacional_schedule(league="laliga")["game_token"][0]
            laliganacional_game(league="laliga", game_token=token)
    """
    game = _game(raw)
    if not game["game"]:
        return _frame("game", [], return_as_pandas)
    coaches = [side.get("coach") for side in game["box"]]
    home_coach, away_coach = coaches if len(coaches) == 2 else (None, None)
    head = {**_request(raw), **game["game"], "home_coach": home_coach, "away_coach": away_coach}
    head["game_date"] = str(head.get("tipoff_local"))[:10]
    return _frame("game", [head], return_as_pandas)


@_data_only
def parse_laliganacional_periods(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's points by period.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"periods": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per period, overtimes from 5 on. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_periods, laliganacional_schedule

            token = laliganacional_schedule(league="laliga")["game_token"][0]
            laliganacional_periods(league="laliga", game_token=token)
    """
    game = _game(raw)
    rows = [
        {
            **game["game"],
            "period": p.get("periodo"),
            "home_score": p.get("tanteo_periodo_local"),
            "away_score": p.get("tanteo_periodo_visitante"),
        }
        for p in game["periods"]
    ]
    return _frame("periods", rows, return_as_pandas)


@_data_only
def parse_laliganacional_box_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's box score by player.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"box": [home, away], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player on the game sheet, home team first; players who did not play have 0 minutes. A typed
        zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_box_players, laliganacional_schedule

            token = laliganacional_schedule(league="lfb")["game_token"][0]
            laliganacional_box_players(league="lfb", game_token=token).sort("points", descending=True)
    """
    game = _game(raw)
    rows = [
        {
            **_side(game["game"], i == 0),
            **_box_row(p),
            "player_id": p.get("IdJugador"),
            "player_name": p.get("NombreCompleto"),
            "jersey_number": p.get("Dorsal"),
            "is_starter": p.get("CincoInicial"),
            "plus_minus": p.get("MasMenos"),
        }
        for i, side in enumerate(game["box"][:2])
        for p in _dicts(side.get("players"))
    ]
    return _frame("box_players", rows, return_as_pandas)


@_data_only
def parse_laliganacional_box_teams(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's team totals.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"box": [home, away], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team, home team first. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_box_teams, laliganacional_schedule

            token = laliganacional_schedule(league="lfb")["game_token"][0]
            laliganacional_box_teams(league="lfb", game_token=token)
    """
    game = _game(raw)
    rows = [
        {**_side(game["game"], i == 0), **_box_row(side["totals"])}
        for i, side in enumerate(game["box"][:2])
        if isinstance(side.get("totals"), dict)
    ]
    return _frame("box_teams", rows, return_as_pandas)


@_data_only
def parse_laliganacional_pbp(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's play-by-play.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"plays": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per play, oldest first. ``points`` adds up to each team's final score; the fetch warns when it does
        not. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_pbp, laliganacional_schedule

            token = laliganacional_schedule(league="laliga")["game_token"][0]
            laliganacional_pbp(league="laliga", game_token=token).group_by("team").agg(pl.col("points").sum())
    """
    return _frame("pbp", _play_rows(_game(raw)), return_as_pandas)


@_data_only
def parse_laliganacional_shots(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's shot chart.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"shots": [...], "plays": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per field goal attempt, oldest first. The clock and the action number come from the plays, which list
        the same attempts in the same order; they are null for a game where the two lists differ. A typed zero-row
        frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_schedule, laliganacional_shots

            token = laliganacional_schedule(league="laliga")["game_token"][0]
            laliganacional_shots(league="laliga", game_token=token).select("player_name", "x_percent", "y_percent")
    """
    game = _game(raw)
    shots = game["shots"][::-1]
    plays = [p for p in _play_rows(game) if p.get("shot_value") in (2, 3)]
    same = [(str(s.get("componente_id")), s.get("accion_tipo")) for s in shots] == [
        (str(p.get("player_id")), p["event_type"]) for p in plays
    ]
    rows = []
    for i, shot in enumerate(shots):
        play = plays[i] if same else {}
        rows.append(
            {
                **{k: play.get(k) for k in ("action_number", "clock", "seconds_remaining", "player_name")},
                **_side(game["game"], shot.get("local")),
                **_shot(shot.get("accion_tipo")),
                "shot_index": i + 1,
                "period": shot.get("numero_periodo"),
                "player_id": shot.get("componente_id"),
                "jersey_number": shot.get("dorsal"),
                "zone": shot.get("zona"),
                "x_percent": shot.get("posicion_x"),
                "y_percent": shot.get("posicion_y"),
            }
        )
    return _frame("shots", rows, return_as_pandas)


@_data_only
def parse_laliganacional_phases(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the phases that have a table.

    Args:
        raw: the wrapper's raw record: ``{"rows": [phase, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per phase of the current season. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_phases

            laliganacional_phases(league="lfb")
    """
    return _frame("phases", _rows(raw), return_as_pandas)


@_data_only
def parse_laliganacional_groups(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the groups of a phase.

    Args:
        raw: the wrapper's raw record: ``{"rows": [group, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per group (conference). A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_groups

            laliganacional_groups(phase_id=21913)
    """
    rows = [{**g, "group_id": g.get("idGrupo"), "group": g.get("nombre")} for g in _rows(raw)]
    return _frame("groups", rows, return_as_pandas)


@_data_only
def parse_laliganacional_standings(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the table of one group.

    Args:
        raw: the wrapper's raw record: ``{"rows": [team, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team, in table order. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_groups, laliganacional_standings

            group = laliganacional_groups(phase_id=21871)["group_id"][0]
            laliganacional_standings(league="laliga", phase_id=21871, group_id=group)
    """
    rows = [{**r, **{col: r.get(head) for col, head in _STANDINGS_HEADS.items()}} for r in _rows(raw)]
    return _frame("standings", rows, return_as_pandas)


@_data_only
def parse_laliganacional_roster(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a team's players.

    Args:
        raw: the wrapper's raw record: ``{"rows": [player, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player on the team's page. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional import laliganacional_roster

            laliganacional_roster(league="laliga", club_id=46, team_id=112566)
    """
    return _frame("roster", _rows(raw), return_as_pandas)
