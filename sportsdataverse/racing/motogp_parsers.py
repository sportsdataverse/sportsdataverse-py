"""Parsers for the MotoGP results API (``motogp_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, UTC, nodes, request_of, table

__all__ = [
    "parse_motogp_categories",
    "parse_motogp_events",
    "parse_motogp_grid",
    "parse_motogp_live_timing",
    "parse_motogp_riders",
    "parse_motogp_seasons",
    "parse_motogp_session_results",
    "parse_motogp_sessions",
    "parse_motogp_standings",
]

_RIDER = {
    "rider_id": ("rider.riders_id", STR),
    "rider_legacy_id": ("rider.legacy_id", INT),
    "rider_name": ("rider.full_name", STR),
    "rider_country": ("rider.country.iso", STR),
}

SEASONS = {"season_id": ("id", STR), "season": ("year", INT), "current": BOOL}

CATEGORIES = {
    "category_id": ("id", STR),
    "category_name": ("name", STR),
    "legacy_id": INT,
    "season_id": ("seasonUuid", STR),
}

EVENTS = {
    "event_id": ("id", STR),
    "season": ("season.year", INT),
    "season_id": ("season.id", STR),
    "event_name": ("name", STR),
    "short_name": STR,
    "sponsored_name": STR,
    "date_start": DATE,
    "date_end": DATE,
    "status": STR,
    "test": BOOL,
    "circuit_id": ("circuit.id", STR),
    "circuit_name": ("circuit.name", STR),
    "circuit_place": ("circuit.place", STR),
    "country": ("country.iso", STR),
}

SESSIONS = {
    "session_id": ("id", STR),
    "event_id": ("event.id", STR),
    "category_id": ("category.id", STR),
    "category_name": ("category.name", STR),
    "session_type": ("type", STR),
    "session_number": ("number", INT),
    "session_start": ("date", UTC),
    "status": STR,
    "circuit": STR,
    "track_condition": ("condition.track", STR),
    "weather": ("condition.weather", STR),
    "air_temperature": ("condition.air", STR),
    "ground_temperature": ("condition.ground", STR),
    "humidity": ("condition.humidity", STR),
}

SESSION_RESULTS = {
    "session_id": STR,
    "position": INT,
    **_RIDER,
    "rider_number": ("rider.number", INT),
    "team_id": ("team.id", STR),
    "team_name": ("team.name", STR),
    "constructor_id": ("constructor.id", STR),
    "constructor_name": ("constructor.name", STR),
    "total_laps": INT,
    "time": STR,
    "gap_first": ("gap.first", STR),
    "gap_previous": ("gap.prev", STR),
    "laps_behind": ("gap.lap", INT),
    "average_speed": FLOAT,
    "best_lap_time": ("best_lap.time", STR),
    "best_lap_number": ("best_lap.number", INT),
    "top_speed": FLOAT,
    "points": INT,
    "status": STR,
}

GRID = {
    "event_id": ("event.id", STR),
    "category_id": ("category.id", STR),
    "position": ("qualifying_position", INT),
    **_RIDER,
    "team_name": STR,
    "qualifying_time": STR,
}

STANDINGS = {
    "season_id": ("season", STR),
    "category_id": ("category", STR),
    "type": STR,
    "position": INT,
    **_RIDER,
    "constructor_id": ("constructor.id", STR),
    "constructor_name": ("constructor.name", STR),
    "team_name": STR,
    "points": INT,
    "points_behind_first": ("pointsFromFirst", INT),
    "points_behind_previous": ("pointsFromPrevious", INT),
    "race_wins": INT,
    "podiums": INT,
    "sprint_wins": INT,
    "sprint_podiums": INT,
    "position_change": INT,
}

RIDERS = {
    "rider_id": ("id", STR),
    "rider_legacy_id": ("legacy_id", INT),
    "first_name": ("name", STR),
    "last_name": ("surname", STR),
    "nickname": STR,
    "birth_date": DATE,
    "birth_city": STR,
    "country": ("country.iso", STR),
    "rider_number": ("current_career_step.number", INT),
    "category_name": ("current_career_step.category.name", STR),
    "team_name": ("current_career_step.sponsored_team", STR),
    "constructor_name": ("current_career_step.team.constructor.name", STR),
    "contract_type": ("current_career_step.type", STR),
    "in_grid": ("current_career_step.in_grid", BOOL),
    "start_year": INT,
    "retired": BOOL,
    "retired_year": INT,
}

LIVE_TIMING = {
    "category": STR,
    "event_name": STR,
    "circuit_name": STR,
    "session_name": STR,
    "session_status": STR,
    "position": ("pos", INT),
    "rider_legacy_id": ("rider_id", INT),
    "first_name": ("rider_name", STR),
    "last_name": ("rider_surname", STR),
    "rider_number": INT,
    "rider_nation": STR,
    "team_name": STR,
    "constructor_name": ("bike_name", STR),
    "best_lap_time": ("lap_time", STR),
    "best_lap_number": ("num_lap", INT),
    "last_lap_time": STR,
    "last_lap_number": ("last_lap", INT),
    "gap_first": STR,
    "gap_previous": ("gap_prev", STR),
    "on_pit": BOOL,
    "status": ("status_name", STR),
}


def parse_motogp_seasons(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per season since 1949, with the id the other routes take.

    Args:
        raw: The ``seasons`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SEASONS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_seasons
            from sportsdataverse.racing.motogp_parsers import parse_motogp_seasons

            df = parse_motogp_seasons(motogp_seasons(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), SEASONS, return_as_pandas)


def parse_motogp_categories(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per class raced in a season.

    Args:
        raw: The ``categories`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CATEGORIES` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_categories
            from sportsdataverse.racing.motogp_parsers import parse_motogp_categories

            raw = motogp_categories(season_id="e88b4e43-2209-47aa-8e83-0e0b1cedde6e", return_parsed=False)
            df = parse_motogp_categories(raw)
            print(df.shape)
    """
    rows = [{**category, **request_of(raw)} for category in nodes(raw)]
    return table(rows, CATEGORIES, return_as_pandas)


def parse_motogp_events(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event of a season, tests included.

    Args:
        raw: The ``events`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_events
            from sportsdataverse.racing.motogp_parsers import parse_motogp_events

            raw = motogp_events(season_id="e88b4e43-2209-47aa-8e83-0e0b1cedde6e", return_parsed=False)
            df = parse_motogp_events(raw)
            print(df.shape)
    """
    return table(nodes(raw), EVENTS, return_as_pandas)


def parse_motogp_sessions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per session of an event in one class.

    Args:
        raw: The ``sessions`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SESSIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_sessions
            from sportsdataverse.racing.motogp_parsers import parse_motogp_sessions

            raw = motogp_sessions(category_id="e8c110ad-64aa-4e8e-8a86-f2f152f6a942", event_id="f3fd8ba7-2966-46bd-8687-b92047f5e733", return_parsed=False)
            df = parse_motogp_sessions(raw)
            print(df.shape)
    """
    return table(nodes(raw), SESSIONS, return_as_pandas)


def parse_motogp_session_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per rider in a session's classification.

    Races carry a time, average speed and points; practice and qualifying carry the best lap and top speed.

    Args:
        raw: The ``classification`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SESSION_RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_session_results
            from sportsdataverse.racing.motogp_parsers import parse_motogp_session_results

            raw = motogp_session_results(session_id="656efa33-5c39-4d93-b8ef-8b669fdbec05", return_parsed=False)
            df = parse_motogp_session_results(raw)
            print(df.shape)
    """
    rows = [{**result, **request_of(raw)} for result in nodes(raw, "classification")]
    return table(rows, SESSION_RESULTS, return_as_pandas)


def parse_motogp_grid(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per rider on the starting grid.

    Args:
        raw: The ``grid`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`GRID` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_grid
            from sportsdataverse.racing.motogp_parsers import parse_motogp_grid

            raw = motogp_grid(category_id="e8c110ad-64aa-4e8e-8a86-f2f152f6a942", event_id="f3fd8ba7-2966-46bd-8687-b92047f5e733", return_parsed=False)
            df = parse_motogp_grid(raw)
            print(df.shape)
    """
    return table(nodes(raw), GRID, return_as_pandas)


def parse_motogp_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per rider, constructor or team in a championship.

    The columns the asked championship does not have (wins of a team, a rider of a constructor) are null.

    Args:
        raw: The ``world-standings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_standings
            from sportsdataverse.racing.motogp_parsers import parse_motogp_standings

            raw = motogp_standings(category_id="e8c110ad-64aa-4e8e-8a86-f2f152f6a942", season_id="e88b4e43-2209-47aa-8e83-0e0b1cedde6e", return_parsed=False)
            df = parse_motogp_standings(raw)
            print(df.shape)
    """
    request = {"type": "rider", **request_of(raw)}
    rows = [{**row, **request} for row in nodes(raw, f"classification.{request['type']}")]
    for row in rows:  # the team table names its team in "team"
        row.setdefault("team_name", row.get("team"))
    return table(rows, STANDINGS, return_as_pandas)


def parse_motogp_riders(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per rider, current and recently retired.

    Args:
        raw: The ``riders`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RIDERS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_riders
            from sportsdataverse.racing.motogp_parsers import parse_motogp_riders

            df = parse_motogp_riders(motogp_riders(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), RIDERS, return_as_pandas)


def parse_motogp_live_timing(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per rider on the timing screen of the current or last session.

    Args:
        raw: The ``livetiming-lite`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LIVE_TIMING` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import motogp_live_timing
            from sportsdataverse.racing.motogp_parsers import parse_motogp_live_timing

            df = parse_motogp_live_timing(motogp_live_timing(return_parsed=False))
            print(df.shape)
    """
    head = raw.get("head") if isinstance(raw, dict) else None
    head = head if isinstance(head, dict) else {}
    session = {
        "category": head.get("category"),
        "event_name": head.get("event_tv_name"),
        "circuit_name": head.get("circuit_name"),
        "session_name": head.get("session_name"),
        "session_status": head.get("session_status_name"),
    }
    riders = raw.get("rider") if isinstance(raw, dict) else None
    rows = [{**r, **session} for r in (riders.values() if isinstance(riders, dict) else []) if isinstance(r, dict)]
    return table(rows, LIVE_TIMING, return_as_pandas)
