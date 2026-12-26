"""Parsers for the generated ``kls`` wrappers (Serbia's men's league, Košarkaška liga Srbije).

Each public ``parse_kls_*`` takes the dict a wrapper returns with ``return_parsed=False`` (``{"rows": ...,
"_request": {...}}`` from :mod:`kls_runtime`) and follows the package parser contract: a polars frame by default,
pandas with ``return_as_pandas=True``, snake_case columns, and a zero-row frame with the documented columns and
dtypes, never an exception, for an empty or unrecognized input.

**Season** is the END year (2026 = 2025-26). ``game_id`` (``2026-2-10``: END year, phase, the site's number) is unique
over all seasons. ``team_id`` and ``player_id`` are not: the site numbers teams and players anew in each season and in
each phase, so join them on ``season`` and ``phase`` too.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, TypeAlias
from collections.abc import Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.errors import _data_only

__all__ = [
    "parse_kls_box_players",
    "parse_kls_box_teams",
    "parse_kls_game",
    "parse_kls_pbp",
    "parse_kls_periods",
    "parse_kls_player_games",
    "parse_kls_player_season_stats",
    "parse_kls_schedule",
    "parse_kls_standings",
    "parse_kls_team_games",
]

Frame: TypeAlias = pl.DataFrame | pd.DataFrame
INT, S, B, D, LOCAL = pl.Int64, pl.Utf8, pl.Boolean, pl.Date, pl.Datetime("us")


def _int(v: Any) -> int | None:
    if isinstance(v, bool):
        return None
    try:
        return int(v) if isinstance(v, (int, str)) else None
    except ValueError:
        return None


def _iso(kind: Any) -> Callable[[Any], Any]:
    def parse(v: Any) -> Any:
        try:
            return kind.fromisoformat(v)
        except (TypeError, ValueError):
            return None

    return parse


_COERCE: dict[Any, Callable[[Any], Any]] = {
    INT: _int,
    S: lambda v: (" ".join(str(v).split()) or None) if isinstance(v, (str, int)) else None,
    B: lambda v: v if isinstance(v, bool) else None,
    D: _iso(date),
    LOCAL: _iso(datetime),
}

_SEASON = {"season": INT, "phase": INT}
_KEYS = {"game_id": S, **_SEASON}
_TEAMS = {"home_team_id": INT, "home_team": S, "away_team_id": INT, "away_team": S}
_SCORE = {"home_score": INT, "away_score": INT}
_TEAM = {"team_id": INT, "team": S, "is_home": B}
_PLAYER = {"player_id": INT, "player_name": S, "jersey_number": S}
_STATS = {
    "points": INT,
    "fg2_made": INT,
    "fg2_attempted": INT,
    "fg3_made": INT,
    "fg3_attempted": INT,
    "ft_made": INT,
    "ft_attempted": INT,
    "offensive_rebounds": INT,
    "defensive_rebounds": INT,
    "assists": INT,
    "steals": INT,
    "turnovers": INT,
    "blocks": INT,
    "shots_blocked_against": INT,
    "fouls": INT,
    "fouls_drawn": INT,
    "efficiency": INT,
}
#: The site's heading of each plain column, and of each cell that holds two columns as ``a/b``.
_SINGLE = {"points": "Po.", "assists": "As.", "efficiency": "Ind.", "minutes": "Min.", "games": "Ut."}
_DOUBLE = {
    ("fg2_made", "fg2_attempted"): "2P",
    ("fg3_made", "fg3_attempted"): "3P",
    ("ft_made", "ft_attempted"): "1P",
    ("offensive_rebounds", "defensive_rebounds"): "Skok.(N/O)",
    ("steals", "turnovers"): "Lop.(O/I)",
    ("blocks", "shots_blocked_against"): "Blok.(n/na)",
    ("fouls", "fouls_drawn"): "LG(n/na)",
    ("wins", "losses"): "P/I",
}

#: ``{short: {column: dtype}}``: the documented schema of each frame.
SCHEMAS: dict[str, dict[str, Any]] = {
    "schedule": {
        **_KEYS,
        "game_number": INT,
        "round": INT,
        "game_date": D,
        "tipoff_local": LOCAL,
        "is_postponed": B,
        **_TEAMS,
        **_SCORE,
    },
    "game": {
        **_KEYS,
        "game_number": INT,
        **_TEAMS,
        **_SCORE,
        "status": S,
        "attendance": INT,
        "officials": S,
        "delegate": S,
    },
    "periods": {**_KEYS, "period": INT, "home_team_id": INT, "away_team_id": INT, **_SCORE},
    "box_players": {**_KEYS, **_TEAM, **_PLAYER, "is_starter": B, "minutes": INT, **_STATS},
    "box_teams": {**_KEYS, **_TEAM, "minutes": INT, **_STATS},
    "pbp": {
        **_KEYS,
        "event_index": INT,
        "period": INT,
        "minute": INT,
        **_TEAM,
        "event_type": S,
        "description": S,
        **_PLAYER,
        "other_player_id": INT,
        "other_player_name": S,
        "other_jersey_number": S,
        "shot_value": INT,
        "shot_made": B,
        "shot_zone": INT,
        "points": INT,
        "turnover_type": S,
        **_SCORE,
    },
    "standings": {
        "season": INT,
        "position": INT,
        "team_id": INT,
        "team": S,
        "games": INT,
        "wins": INT,
        "losses": INT,
        "points_for": INT,
        "points_against": INT,
        "points": INT,
    },
    "team_games": {**_KEYS, "matchup": S, "team_id": INT, "team": S, **_STATS},
    "player_season_stats": {
        **_SEASON,
        "team_id": INT,
        "team": S,
        "player_id": INT,
        "player_name": S,
        "games": INT,
        "minutes": INT,
        **_STATS,
    },
    "player_games": {**_KEYS, "matchup": S, "player_id": INT, "player": S, "minutes": INT, **_STATS},
}


def _frame(short: str, rows: list[dict[str, Any]], return_as_pandas: bool) -> Frame:
    schema = SCHEMAS[short]
    data = {col: [_COERCE[dtype](r.get(col)) for r in rows] for col, dtype in schema.items()}
    df = pl.DataFrame(data, schema=schema)
    return _as_pandas(df) if return_as_pandas else df


def _dicts(value: Any) -> list[dict[str, Any]]:
    return [r for r in value if isinstance(r, dict)] if isinstance(value, list) else []


def _request(raw: Any) -> dict[str, Any]:
    """What was asked for: the season, the phase and the ids in the URL."""
    asked = raw.get("_request") if isinstance(raw, dict) else None
    return asked if isinstance(asked, dict) else {}


def _body(raw: Any) -> dict[str, Any]:
    """The object of a game, team or player record."""
    body = raw.get("rows") if isinstance(raw, dict) else None
    return body if isinstance(body, dict) else {}


def _game(raw: Any) -> dict[str, Any]:
    game = _body(raw).get("game")
    return game if isinstance(game, dict) else {}


def _side(game: dict[str, Any], is_home: Any) -> dict[str, Any]:
    """The keys of a row that belongs to one team, or to neither (``is_home`` null)."""
    keys = {**{key: game.get(key) for key in _KEYS}, "is_home": is_home}
    if isinstance(is_home, bool):
        side = "home" if is_home else "away"
        keys.update(team_id=game.get(f"{side}_team_id"), team=game.get(f"{side}_team"))
    return keys


def _stats(line: dict[str, Any]) -> dict[str, Any]:
    """The statistics columns of a table row keyed by the site's headings."""
    row = {col: line.get(head) for col, head in _SINGLE.items()}
    for (first, second), head in _DOUBLE.items():
        row[first], _, row[second] = str(line.get(head)).partition("/")
    return row


@_data_only
def parse_kls_schedule(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a season's games.

    Args:
        raw: the wrapper's raw record (``return_parsed=False``): ``{"rows": [game, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game, played or not: the regular season in the site's order, then the playoffs. Scores are null
        until a game is played. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_schedule

            kls_schedule(season=2026).filter(pl.col("phase") == 2)
    """
    return _frame("schedule", _dicts(raw.get("rows") if isinstance(raw, dict) else None), return_as_pandas)


@_data_only
def parse_kls_game(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's header.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": {...}, ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row: teams, final score, attendance and officials. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_game

            kls_game(game_id="2026-2-12").select("home_team", "away_team", "home_score", "away_score")
    """
    game = _game(raw)
    officials = game.get("officials")
    names = "; ".join(map(str, officials)) if isinstance(officials, list) else None
    return _frame("game", [{**game, "officials": names}] if game else [], return_as_pandas)


@_data_only
def parse_kls_periods(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's points by period.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"periods": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per quarter, and one for overtime when there was one. A typed zero-row frame for empty or malformed
        input, and for a game that was awarded without being played.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_periods

            kls_periods(game_id="2026-2-12")
    """
    game = _game(raw)
    return _frame("periods", [{**game, **p} for p in _dicts(_body(raw).get("periods"))], return_as_pandas)


@_data_only
def parse_kls_box_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's box score by player.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"box": [home, away], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player on the game sheet, home team first; players who did not play have 0 minutes. A typed
        zero-row frame for empty or malformed input, and for a game that was awarded without being played.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_box_players

            kls_box_players(game_id="2026-2-10").sort("points", descending=True)
    """
    rows = [
        {**_side(_game(raw), i == 0), **player, **_stats(player)}
        for i, side in enumerate(_dicts(_body(raw).get("box"))[:2])
        for player in _dicts(side.get("players"))
    ]
    return _frame("box_players", rows, return_as_pandas)


@_data_only
def parse_kls_box_teams(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's team totals.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"box": [home, away], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team, home team first. A typed zero-row frame for empty or malformed input, and for a game that
        was awarded without being played.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_box_teams

            kls_box_teams(game_id="2026-2-10")
    """
    rows = [
        {**_side(_game(raw), i == 0), **_stats(side["totals"])}
        for i, side in enumerate(_dicts(_body(raw).get("box"))[:2])
        if isinstance(side.get("totals"), dict)
    ]
    return _frame("box_teams", rows, return_as_pandas)


@_data_only
def parse_kls_pbp(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's play-by-play.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"plays": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per play, oldest first. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_pbp

            kls_pbp(game_id="2026-2-10").group_by("team").agg(pl.col("points").sum())
    """
    game = _game(raw)
    plays = _dicts(_body(raw).get("plays"))
    rows = [{**p, **_side(game, p.get("is_home")), "event_index": i} for i, p in enumerate(plays, start=1)]
    return _frame("pbp", rows, return_as_pandas)


@_data_only
def parse_kls_standings(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the regular season's table.

    Args:
        raw: the wrapper's raw record: ``{"rows": [team, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team, in table order. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_standings

            kls_standings(season=2027).select("position", "team", "wins", "losses")
    """
    rows = []
    for line in _dicts(raw.get("rows") if isinstance(raw, dict) else None):
        scored, _, allowed = str(line.get("KD:KP")).partition(":")
        table = {**line, **_stats(line), "points": line.get("Bod."), "points_for": scored, "points_against": allowed}
        rows.append({**table, "season": _request(raw).get("season")})
    return _frame("standings", rows, return_as_pandas)


@_data_only
def parse_kls_team_games(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a team's totals in each of its games.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"games": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game the team has played in the phase. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_team_games

            kls_team_games(season=2026, phase=2, team_id=5)
    """
    body = _body(raw)
    rows = [{**_request(raw), "team": body.get("name"), **g, **_stats(g)} for g in _dicts(body.get("games"))]
    return _frame("team_games", rows, return_as_pandas)


@_data_only
def parse_kls_player_season_stats(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the season totals of a team's players.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"players": [...], ...}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player with the sums over his games in the phase. A typed zero-row frame for empty or malformed
        input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_player_season_stats

            kls_player_season_stats(season=2026, phase=1, team_id=1).sort("points", descending=True)
    """
    body = _body(raw)
    rows = [{**_request(raw), "team": body.get("name"), **p, **_stats(p)} for p in _dicts(body.get("players"))]
    return _frame("player_season_stats", rows, return_as_pandas)


@_data_only
def parse_kls_player_games(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a player's line in each of his games.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"name": ..., "games": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game the player has played in the phase. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls import kls_player_games

            kls_player_games(season=2026, phase=2, player_id=25)
    """
    body = _body(raw)
    rows = [{**_request(raw), "player": body.get("name"), **g, **_stats(g)} for g in _dicts(body.get("games"))]
    return _frame("player_games", rows, return_as_pandas)
