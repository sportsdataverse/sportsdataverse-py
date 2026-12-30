"""Parsers for OpenF1 (``openf1_*``): sessions, laps, stints, gaps, race control, results, telemetry."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, INTS, STR, UTC, nodes, table

__all__ = [
    "parse_openf1_car_data",
    "parse_openf1_championship_drivers",
    "parse_openf1_championship_teams",
    "parse_openf1_drivers",
    "parse_openf1_intervals",
    "parse_openf1_laps",
    "parse_openf1_location",
    "parse_openf1_meetings",
    "parse_openf1_overtakes",
    "parse_openf1_pit_stops",
    "parse_openf1_positions",
    "parse_openf1_race_control",
    "parse_openf1_session_result",
    "parse_openf1_sessions",
    "parse_openf1_starting_grid",
    "parse_openf1_stints",
    "parse_openf1_team_radio",
    "parse_openf1_weather",
]

_LAPPED = re.compile(r"\+(\d+) LAPS?", re.IGNORECASE)


def _lapped(value: Any) -> int | None:
    """The laps in ``"+1 LAP"``, which a gap reads once a car is lapped."""
    found = _LAPPED.fullmatch(value.strip()) if isinstance(value, str) else None
    return int(found[1]) if found else None


def _laps_behind(key: str) -> Callable[[dict[str, Any]], int | None]:
    return lambda row: _lapped(row.get(key))


def _seconds(key: str) -> Callable[[dict[str, Any]], Any]:
    """The gap in seconds; null for a lapped car, and in qualifying, where it is one per part."""

    def value(row: dict[str, Any]) -> Any:
        gap = row.get(key)
        return None if isinstance(gap, list) or _lapped(gap) is not None else gap

    return value


def _single(key: str) -> Callable[[dict[str, Any]], Any]:
    return lambda row: None if isinstance(row.get(key), list) else row.get(key)


def _part(key: str, number: int) -> Callable[[dict[str, Any]], Any]:
    """The value of one part of qualifying."""

    def value(row: dict[str, Any]) -> Any:
        parts = row.get(key)
        return parts[number] if isinstance(parts, list) and len(parts) > number else None

    return value


_KEYS = {"session_key": INT, "meeting_key": INT}
_STANDING = {
    "position_start": INT,
    "position_current": INT,
    "points_start": FLOAT,
    "points_current": FLOAT,
}

MEETINGS = {
    "meeting_key": INT,
    "season": ("year", INT),
    "meeting_name": STR,
    "official_name": ("meeting_official_name", STR),
    "location": STR,
    "country_key": INT,
    "country_code": STR,
    "country_name": STR,
    "circuit_key": INT,
    "circuit_short_name": STR,
    "circuit_type": STR,
    "date_start": UTC,
    "date_end": UTC,
    "gmt_offset": STR,
    "is_cancelled": BOOL,
    "circuit_info_url": STR,
}
SESSIONS = {
    "session_key": INT,
    "meeting_key": INT,
    "season": ("year", INT),
    "session_type": STR,
    "session_name": STR,
    "date_start": UTC,
    "date_end": UTC,
    "gmt_offset": STR,
    "location": STR,
    "country_key": INT,
    "country_code": STR,
    "country_name": STR,
    "circuit_key": INT,
    "circuit_short_name": STR,
    "is_cancelled": BOOL,
}
DRIVERS = {
    **_KEYS,
    "driver_number": INT,
    "full_name": STR,
    "first_name": STR,
    "last_name": STR,
    "broadcast_name": STR,
    "acronym": ("name_acronym", STR),
    "team_name": STR,
    "team_color": ("team_colour", STR),
    "headshot_url": STR,
}
SESSION_RESULT = {
    **_KEYS,
    "position": INT,
    "driver_number": INT,
    "laps": ("number_of_laps", INT),
    "points": FLOAT,
    "duration": (_single("duration"), FLOAT),
    "gap_to_leader": (_seconds("gap_to_leader"), FLOAT),
    "laps_behind": (_laps_behind("gap_to_leader"), INT),
    "q1_duration": (_part("duration", 0), FLOAT),
    "q2_duration": (_part("duration", 1), FLOAT),
    "q3_duration": (_part("duration", 2), FLOAT),
    "q1_gap": (_part("gap_to_leader", 0), FLOAT),
    "q2_gap": (_part("gap_to_leader", 1), FLOAT),
    "q3_gap": (_part("gap_to_leader", 2), FLOAT),
    "did_not_finish": ("dnf", BOOL),
    "did_not_start": ("dns", BOOL),
    "disqualified": ("dsq", BOOL),
}
STARTING_GRID = {
    **_KEYS,
    "position": INT,
    "driver_number": INT,
    "lap_duration": FLOAT,
}
LAPS = {
    **_KEYS,
    "driver_number": INT,
    "lap_number": INT,
    "date_start": UTC,
    "lap_duration": FLOAT,
    "duration_sector_1": FLOAT,
    "duration_sector_2": FLOAT,
    "duration_sector_3": FLOAT,
    "i1_speed": INT,
    "i2_speed": INT,
    "speed_trap": ("st_speed", INT),
    "is_pit_out_lap": BOOL,
    "segments_sector_1": INTS,
    "segments_sector_2": INTS,
    "segments_sector_3": INTS,
}
STINTS = {
    **_KEYS,
    "driver_number": INT,
    "stint_number": INT,
    "lap_start": INT,
    "lap_end": INT,
    "compound": STR,
    "tyre_age_at_start": INT,
}
PIT_STOPS = {
    **_KEYS,
    "driver_number": INT,
    "lap_number": INT,
    "date": UTC,
    "lane_duration": FLOAT,
    "stop_duration": FLOAT,
}
POSITIONS = {
    **_KEYS,
    "date": UTC,
    "driver_number": INT,
    "position": INT,
}
INTERVALS = {
    **_KEYS,
    "date": UTC,
    "driver_number": INT,
    "gap_to_leader": (_seconds("gap_to_leader"), FLOAT),
    "laps_behind_leader": (_laps_behind("gap_to_leader"), INT),
    "interval": (_seconds("interval"), FLOAT),
    "laps_behind_ahead": (_laps_behind("interval"), INT),
}
OVERTAKES = {
    **_KEYS,
    "date": UTC,
    "overtaking_driver_number": INT,
    "overtaken_driver_number": INT,
    "position": INT,
}
RACE_CONTROL = {
    **_KEYS,
    "date": UTC,
    "lap_number": INT,
    "category": STR,
    "flag": STR,
    "scope": STR,
    "sector": INT,
    "driver_number": INT,
    "qualifying_phase": INT,
    "message": STR,
}
WEATHER = {
    **_KEYS,
    "date": UTC,
    "air_temperature": FLOAT,
    "track_temperature": FLOAT,
    "humidity": FLOAT,
    "pressure": FLOAT,
    "rainfall": FLOAT,
    "wind_direction": INT,
    "wind_speed": FLOAT,
}
TEAM_RADIO = {
    **_KEYS,
    "date": UTC,
    "driver_number": INT,
    "recording_url": STR,
}
CHAMPIONSHIP_DRIVERS = {
    **_KEYS,
    "driver_number": INT,
    **_STANDING,
}
CHAMPIONSHIP_TEAMS = {
    **_KEYS,
    "team_name": STR,
    **_STANDING,
}
CAR_DATA = {
    **_KEYS,
    "date": UTC,
    "driver_number": INT,
    "speed": INT,
    "rpm": INT,
    "gear": ("n_gear", INT),
    "throttle": INT,
    "brake": INT,
    "drs": INT,
}
LOCATION = {
    **_KEYS,
    "date": UTC,
    "driver_number": INT,
    "x": INT,
    "y": INT,
    "z": INT,
}


def parse_openf1_meetings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per race weekend or test.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MEETINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_meetings
            from sportsdataverse.f1.openf1_parsers import parse_openf1_meetings

            df = parse_openf1_meetings(openf1_meetings(season=2025, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), MEETINGS, return_as_pandas)


def parse_openf1_sessions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per session.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SESSIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_sessions
            from sportsdataverse.f1.openf1_parsers import parse_openf1_sessions

            df = parse_openf1_sessions(openf1_sessions(season=2025, session_name="Race", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), SESSIONS, return_as_pandas)


def parse_openf1_drivers(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver per session.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DRIVERS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_drivers
            from sportsdataverse.f1.openf1_parsers import parse_openf1_drivers

            df = parse_openf1_drivers(openf1_drivers(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), DRIVERS, return_as_pandas)


def parse_openf1_session_result(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver in a session's classification.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SESSION_RESULT` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_session_result
            from sportsdataverse.f1.openf1_parsers import parse_openf1_session_result

            df = parse_openf1_session_result(openf1_session_result(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), SESSION_RESULT, return_as_pandas)


def parse_openf1_starting_grid(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per place on the grid.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STARTING_GRID` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_starting_grid
            from sportsdataverse.f1.openf1_parsers import parse_openf1_starting_grid

            df = parse_openf1_starting_grid(openf1_starting_grid(session_key=9835, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), STARTING_GRID, return_as_pandas)


def parse_openf1_laps(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver per lap.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LAPS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_laps
            from sportsdataverse.f1.openf1_parsers import parse_openf1_laps

            df = parse_openf1_laps(openf1_laps(driver_number=4, session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), LAPS, return_as_pandas)


def parse_openf1_stints(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tyre stint.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STINTS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_stints
            from sportsdataverse.f1.openf1_parsers import parse_openf1_stints

            df = parse_openf1_stints(openf1_stints(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), STINTS, return_as_pandas)


def parse_openf1_pit_stops(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per visit to the pit lane.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PIT_STOPS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_pit_stops
            from sportsdataverse.f1.openf1_parsers import parse_openf1_pit_stops

            df = parse_openf1_pit_stops(openf1_pit_stops(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), PIT_STOPS, return_as_pandas)


def parse_openf1_positions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per change of a driver's position.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`POSITIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_positions
            from sportsdataverse.f1.openf1_parsers import parse_openf1_positions

            df = parse_openf1_positions(openf1_positions(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), POSITIONS, return_as_pandas)


def parse_openf1_intervals(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver per reading of the gaps.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`INTERVALS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_intervals
            from sportsdataverse.f1.openf1_parsers import parse_openf1_intervals

            df = parse_openf1_intervals(openf1_intervals(driver_number=4, session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), INTERVALS, return_as_pandas)


def parse_openf1_overtakes(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per place gained by one driver on another.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`OVERTAKES` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_overtakes
            from sportsdataverse.f1.openf1_parsers import parse_openf1_overtakes

            df = parse_openf1_overtakes(openf1_overtakes(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), OVERTAKES, return_as_pandas)


def parse_openf1_race_control(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per message of race control.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RACE_CONTROL` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_race_control
            from sportsdataverse.f1.openf1_parsers import parse_openf1_race_control

            df = parse_openf1_race_control(openf1_race_control(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), RACE_CONTROL, return_as_pandas)


def parse_openf1_weather(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per reading of the weather at the track.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`WEATHER` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_weather
            from sportsdataverse.f1.openf1_parsers import parse_openf1_weather

            df = parse_openf1_weather(openf1_weather(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), WEATHER, return_as_pandas)


def parse_openf1_team_radio(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per radio message.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAM_RADIO` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_team_radio
            from sportsdataverse.f1.openf1_parsers import parse_openf1_team_radio

            df = parse_openf1_team_radio(openf1_team_radio(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), TEAM_RADIO, return_as_pandas)


def parse_openf1_championship_drivers(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver in the championship.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CHAMPIONSHIP_DRIVERS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_championship_drivers
            from sportsdataverse.f1.openf1_parsers import parse_openf1_championship_drivers

            df = parse_openf1_championship_drivers(openf1_championship_drivers(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), CHAMPIONSHIP_DRIVERS, return_as_pandas)


def parse_openf1_championship_teams(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team in the championship.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CHAMPIONSHIP_TEAMS` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_championship_teams
            from sportsdataverse.f1.openf1_parsers import parse_openf1_championship_teams

            df = parse_openf1_championship_teams(openf1_championship_teams(session_key=9839, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), CHAMPIONSHIP_TEAMS, return_as_pandas)


def parse_openf1_car_data(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per reading of a car's telemetry.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CAR_DATA` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_car_data
            from sportsdataverse.f1.openf1_parsers import parse_openf1_car_data

            raw = openf1_car_data(driver_number=4, end="2025-12-07T13:05:05", session_key=9839, start="2025-12-07T13:05:00", return_parsed=False)
            df = parse_openf1_car_data(raw)
            print(df.shape)
    """
    return table(nodes(raw), CAR_DATA, return_as_pandas)


def parse_openf1_location(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per reading of a car's place on the track.

    Args:
        raw: The answer of the route.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LOCATION` columns.

    Example:
        Quick start::

            from sportsdataverse.f1 import openf1_location
            from sportsdataverse.f1.openf1_parsers import parse_openf1_location

            raw = openf1_location(driver_number=4, end="2025-12-07T13:05:05", session_key=9839, start="2025-12-07T13:05:00", return_parsed=False)
            df = parse_openf1_location(raw)
            print(df.shape)
    """
    return table(nodes(raw), LOCATION, return_as_pandas)
