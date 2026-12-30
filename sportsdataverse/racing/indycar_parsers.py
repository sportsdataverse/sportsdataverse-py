"""Parsers for the IndyCar results API (``indycar_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import DATE, FLOAT, INT, STR, nodes, request_of, table, us_date, without

__all__ = [
    "parse_indycar_drivers",
    "parse_indycar_race_points",
    "parse_indycar_race_winners",
    "parse_indycar_session_results",
    "parse_indycar_sessions",
    "parse_indycar_standings",
]

SESSIONS = {
    "season": INT,
    "event_id": INT,
    "event_name": STR,
    "session_id": ("EventsSessionID", INT),
    "session_name": ("SessionName", STR),
}

SESSION_RESULTS = {
    "session_id": ("EventsSessionsID", INT),
    "event_name": STR,
    "session_name": STR,
    "session_type": STR,
    "session_date": DATE,
    "track_type": STR,
    "position": ("PositionFinish", INT),
    "start_position": ("PositionStart", INT),
    "driver_id": ("DriversID", INT),
    "driver_name": ("DriverName", STR),
    "car_number": ("CarNumber", STR),
    "team_name": ("TeamName", STR),
    "laps_completed": ("LapsComplete", INT),
    "laps_down": ("LapsDown", INT),
    "elapsed_time": ("ElapsedTime", STR),
    "difference": (without("Difference", "--.----", "-"), STR),
    "best_lap_time": ("BestLapTime", STR),
    "best_speed": ("BestSpeed", FLOAT),
    "best_lap_number": ("InLap", INT),
    "average_speed": ("SpeedAvg", FLOAT),
    "qualifying_lap_1": ("QualLap1", FLOAT),
    "qualifying_lap_2": ("QualLap2", FLOAT),
    "qualifying_lap_3": ("QualLap3", FLOAT),
    "qualifying_lap_4": ("QualLap4", FLOAT),
    "times_led": ("TimesLed", INT),
    "laps_led": ("LapsLed", INT),
    "pit_stops": ("PitStops", INT),
    "status": ("Status", STR),
    "points_earned": ("PointsEarned", INT),
}

DRIVERS = {
    "season": ("year", INT),
    "position": ("OverallPosition", INT),
    "driver_id": ("DriverOverrideID", INT),
    "first_name": ("FirstName", STR),
    "last_name": ("LastName", STR),
    "wins": ("TotalWins", INT),
    "poles": ("TotalPoles", INT),
    "top_5": ("TotalTop5", INT),
    "best_finish": ("BestFinish", INT),
}

STANDINGS = {
    "season": INT,
    "position": ("OverallPosition", INT),
    "driver_name": ("DriverName", STR),
    "points": ("TotalPoints", INT),
    "oval_points": ("OvalPoints", INT),
    "road_points": ("RoadPoints", INT),
    "wins": ("TotalWins", INT),
    "poles": ("TotalPoles", INT),
    "top_5": ("TotalTop5s", INT),
    "best_finish": ("BestFinish", INT),
}

RACE_POINTS = {
    "season": INT,
    "position": INT,
    "driver_name": STR,
    "race_number": INT,
    "session_id": ("EventsSessionsID", INT),
    "track_abbreviation": ("Track", STR),
    "track_type": ("TrackType", STR),
    "points": ("Points", INT),
}

RACE_WINNERS = {
    "race_date": (us_date("RaceDate"), DATE),
    "track_name": ("TrackName", STR),
    "track_type": ("TrackType", STR),
    "driver_id": ("DriversID", INT),
    "driver_name": ("DriverName", STR),
    "team_name": ("TeamName", STR),
    "car": ("CarInfo", STR),
    "car_number": ("CarNumber", STR),
    "start_position": ("PositionStart", INT),
    "average_speed": ("SpeedAvg", FLOAT),
}


def parse_indycar_sessions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per session of every IndyCar event since 1996, the source of the session ids.

    Newest season first, as the feed lists them.

    Args:
        raw: The ``SeasonDropDown`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SESSIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import indycar_sessions
            from sportsdataverse.racing.indycar_parsers import parse_indycar_sessions

            df = parse_indycar_sessions(indycar_sessions(return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**session, "season": year.get("Year"), "event_id": event.get("EventID"), "event_name": event.get("EventName")}
        for year in nodes(raw)
        for event in nodes(year, "Events")
        for session in nodes(event, "Sessions")
    ]
    return table(rows, SESSIONS, return_as_pandas)


def parse_indycar_session_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car in a practice, qualifying or race session.

    The columns a session type does not use are null: laps led in practice, the four qualifying laps in a race.

    Args:
        raw: The ``EventsSessionDetails`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SESSION_RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import indycar_session_results
            from sportsdataverse.racing.indycar_parsers import parse_indycar_session_results

            df = parse_indycar_session_results(indycar_session_results(session_id=6732, return_parsed=False))
            print(df.shape)
    """
    head = raw if isinstance(raw, dict) else {}
    session = {
        "event_name": head.get("EventName"),
        "session_name": head.get("SessionName"),
        "session_type": head.get("SessionType"),
        "session_date": us_date("SessionDate")(head),
        "track_type": head.get("TrackType"),
    }
    rows = [{**car, **session} for car in nodes(raw, "records")]
    return table(rows, SESSION_RESULTS, return_as_pandas)


def parse_indycar_drivers(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver of a season, with the season's wins, poles and best finish.

    Args:
        raw: The ``DriversByYear`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DRIVERS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import indycar_drivers
            from sportsdataverse.racing.indycar_parsers import parse_indycar_drivers

            df = parse_indycar_drivers(indycar_drivers(season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [{**driver, **request_of(raw)} for driver in nodes(raw)]
    return table(rows, DRIVERS, return_as_pandas)


def parse_indycar_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver in the championship standings.

    The feed names the drivers here without an id: join :func:`parse_indycar_drivers` on the position.

    Args:
        raw: The ``YearPointSummary`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import indycar_standings
            from sportsdataverse.racing.indycar_parsers import parse_indycar_standings

            df = parse_indycar_standings(indycar_standings(season=2026, return_parsed=False))
            print(df.shape)
    """
    season = raw.get("Year") if isinstance(raw, dict) else None
    rows = [{**driver, "season": season} for driver in nodes(raw, "DriverList")]
    return table(rows, STANDINGS, return_as_pandas)


def parse_indycar_race_points(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver per race: the points each race paid.

    Args:
        raw: The ``YearPointSummary`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RACE_POINTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import indycar_race_points
            from sportsdataverse.racing.indycar_parsers import parse_indycar_race_points

            df = parse_indycar_race_points(indycar_race_points(season=2026, return_parsed=False))
            print(df.shape)
    """
    season = raw.get("Year") if isinstance(raw, dict) else None
    rows = [
        {
            **race,
            "season": season,
            "position": d.get("OverallPosition"),
            "driver_name": d.get("DriverName"),
            "race_number": i,
        }
        for d in nodes(raw, "DriverList")
        for i, race in enumerate(nodes(d, "Points"), 1)
        if race.get("EventsSessionsID")  # the last member is the season's total, under session 0
    ]
    return table(rows, RACE_POINTS, return_as_pandas)


def parse_indycar_race_winners(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per race of a year, with its winner.

    Args:
        raw: The ``AllTimeWinnersByYearSeries`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RACE_WINNERS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import indycar_race_winners
            from sportsdataverse.racing.indycar_parsers import parse_indycar_race_winners

            df = parse_indycar_race_winners(indycar_race_winners(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), RACE_WINNERS, return_as_pandas)
