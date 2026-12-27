"""Parsers for the generated ``cibacopa`` wrappers (cibacopa.mx, the Mexican Pacific coast league).

Each public ``parse_cibacopa_*`` takes the dict a wrapper returns with ``return_parsed=False`` (``{"rows": ...}`` from
:mod:`cibacopa_runtime`) and follows the package parser contract: a polars frame by default, pandas with
``return_as_pandas=True``, snake_case columns, and a zero-row frame with the documented columns and dtypes, never an
exception, for an empty or unrecognized input.

**Season** is the calendar year the game is played in (the league plays February to June). The site's own
``season_id`` and ``phase_id`` tell its competitions apart: the league's games and those of its academy teams
(``academia-*``) are in one list.

``game_id`` is the Genius Sports match id, so every ``genius_*`` game wrapper takes it as ``match_id``. ``team_id`` is
the site's text key (``"astros-de-jalisco"``).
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
    "parse_cibacopa_games",
    "parse_cibacopa_players",
    "parse_cibacopa_standings",
    "parse_cibacopa_teams",
]

Frame: TypeAlias = pl.DataFrame | pd.DataFrame
INT, F, S, B, D, LOCAL = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean, pl.Date, pl.Datetime("us")


def _number(v: Any) -> Any:
    try:
        return None if isinstance(v, bool) else float(v)
    except (TypeError, ValueError):
        return None


def _int(v: Any) -> Any:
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

#: ``{short: {column: dtype}}``: the documented schema of each frame.
SCHEMAS: dict[str, dict[str, Any]] = {
    "games": {
        "game_id": INT,
        "season": INT,
        "season_id": INT,
        "phase_id": INT,
        "game_date": D,
        "tipoff_local": LOCAL,
        "timezone": S,
        "status": S,
        "home_team_id": S,
        "away_team_id": S,
        "home_score": INT,
        "away_score": INT,
        "venue": S,
        "tv_channel": S,
        "video_url": S,
        "livestats_url": S,
    },
    "teams": {
        "team_id": S,
        "team": S,
        "team_code": S,
        "primary_color": S,
        "secondary_color": S,
        "logo_url": S,
    },
    "standings": {
        "season_id": INT,
        "phase_id": INT,
        "group": S,
        "position": INT,
        "team_id": S,
        "games": INT,
        "wins": INT,
        "losses": INT,
        "win_percentage": F,
        "streak": INT,
        "points_for": INT,
        "points_against": INT,
    },
    "players": {
        "player_id": INT,
        "player_name": S,
        "team_id": S,
        "height_cm": INT,
        "weight_kg": INT,
        "nationality": S,
        "points_per_game": F,
        "rebounds_per_game": F,
        "assists_per_game": F,
        "is_active": B,
    },
}


def _frame(short: str, rows: list[dict[str, Any]], return_as_pandas: bool) -> Frame:
    schema = SCHEMAS[short]
    data = {col: [_COERCE[dtype](r.get(col)) for r in rows] for col, dtype in schema.items()}
    df = pl.DataFrame(data, schema=schema)
    return _as_pandas(df) if return_as_pandas else df


def _rows(raw: Any, key: str = "rows") -> list[dict[str, Any]]:
    """The dict rows of a raw record, or of a list under ``key`` of the standings object."""
    body = raw.get("rows") if isinstance(raw, dict) else raw
    if key != "rows":
        body = body.get(key) if isinstance(body, dict) else None
    return [r for r in body if isinstance(r, dict)] if isinstance(body, list) else []


@_data_only
def parse_cibacopa_games(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the game list.

    Args:
        raw: the wrapper's raw record (``return_parsed=False``): ``{"rows": [game, ...]}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game, oldest first. ``game_id`` is the Genius Sports match id. A typed zero-row frame for empty
        or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.cibacopa import cibacopa_games
            cibacopa_games().filter(pl.col("status") == "completed")  # with ``import polars as pl``
    """
    rows = [
        {
            **g,
            "game_id": g.get("id"),
            "season": str(g.get("date"))[:4],
            "game_date": g.get("date"),
            "tipoff_local": f"{g.get('date')}T{g.get('time')}",
            "home_team_id": g.get("home_team"),
            "away_team_id": g.get("away_team"),
            "livestats_url": g.get("livestats"),
        }
        for g in _rows(raw)
    ]
    return _frame("games", rows, return_as_pandas)


@_data_only
def parse_cibacopa_teams(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the team list.

    Args:
        raw: the wrapper's raw record: ``{"rows": [team, ...]}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team, the academy teams (``academia-*``) included. The site's city, arena, coach and title fields
        are empty and left out. A typed zero-row frame for empty or malformed
        input.

    Example:
        Quick start::

            from sportsdataverse.basketball.cibacopa import cibacopa_teams
            cibacopa_teams().select("team_id", "team", "team_code")
    """
    rows = [{**t, "team_id": t.get("id"), "team": t.get("name"), "team_code": t.get("short_name")} for t in _rows(raw)]
    return _frame("teams", rows, return_as_pandas)


@_data_only
def parse_cibacopa_standings(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the current standings.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"groups": [...], "entries": [...]}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team and standings group, in table order. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.cibacopa import cibacopa_standings
            cibacopa_standings().select("position", "team_id", "wins", "losses")
    """
    groups = {g.get("id"): g for g in _rows(raw, "groups")}
    rows = []
    for e in _rows(raw, "entries"):
        group = groups.get(e.get("standings_group_id"), {})
        rows.append(
            {
                **e,
                "season_id": group.get("season_id"),
                "phase_id": group.get("phase_id"),
                "group": group.get("title"),
                "position": e.get("manual_order"),
                "games": e.get("games_played"),
                "win_percentage": e.get("pct"),
            }
        )
    rows.sort(key=lambda r: (_int(r["season_id"]) or 0, str(r["group"]), _int(r["position"]) or 0))
    return _frame("standings", rows, return_as_pandas)


@_data_only
def parse_cibacopa_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse the player list.

    Args:
        raw: the wrapper's raw record: ``{"rows": [player, ...]}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player with the club, nationality, size and per-game averages. A height or weight of 0 on the
        site is null. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.cibacopa import cibacopa_players
            cibacopa_players().sort("points_per_game", descending=True, nulls_last=True)
    """
    rows = [
        {
            **p,
            "player_id": p.get("id"),
            "player_name": p.get("name"),
            "height_cm": _int(p.get("height")) or None,
            "weight_kg": _int(p.get("weight")) or None,
            "points_per_game": p.get("ppg"),
            "rebounds_per_game": p.get("rpg"),
            "assists_per_game": p.get("apg"),
            "is_active": p.get("active"),
        }
        for p in _rows(raw)
    ]
    return _frame("players", rows, return_as_pandas)
