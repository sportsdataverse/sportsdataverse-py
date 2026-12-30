"""Parsers for the NASCAR data feeds (``nascar_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import (
    BOOL, DATE, FLOAT, INT, INTS, LOCAL, STR, UTC, nodes, request_of, table, without,
)  # fmt: skip

__all__ = [
    "parse_nascar_cautions",
    "parse_nascar_driver_points",
    "parse_nascar_drivers",
    "parse_nascar_lap_averages",
    "parse_nascar_lap_notes",
    "parse_nascar_lap_times",
    "parse_nascar_live_feed",
    "parse_nascar_loop_stats",
    "parse_nascar_manufacturer_points",
    "parse_nascar_owner_points",
    "parse_nascar_pit_stops",
    "parse_nascar_race_list",
    "parse_nascar_race_results",
    "parse_nascar_schedule",
    "parse_nascar_stage_results",
    "parse_nascar_tracks",
    "parse_nascar_weekend_runs",
]


_RACE_KEYS = {"season": INT, "series_id": INT, "race_id": INT}

RACE_LIST = {
    "season": ("race_season", INT),
    "series_id": INT,
    "race_id": INT,
    "race_name": STR,
    "race_type_id": INT,
    "track_id": INT,
    "track_name": STR,
    "race_date": LOCAL,
    "qualifying_date": LOCAL,
    "restrictor_plate": BOOL,
    "scheduled_distance": FLOAT,
    "actual_distance": FLOAT,
    "scheduled_laps": INT,
    "actual_laps": INT,
    "stage_1_laps": INT,
    "stage_2_laps": INT,
    "stage_3_laps": INT,
    "number_of_cars_in_field": INT,
    "pole_winner_driver_id": (without("pole_winner_driver_id", 0), INT),
    "pole_winner_speed": FLOAT,
    "winner_driver_id": INT,
    "number_of_lead_changes": INT,
    "number_of_leaders": INT,
    "number_of_cautions": INT,
    "number_of_caution_laps": INT,
    "average_speed": FLOAT,
    "total_race_time": STR,
    "margin_of_victory": STR,
    "playoff_round": INT,
    "television_broadcaster": STR,
    "radio_broadcaster": STR,
    "satellite_radio_broadcaster": STR,
    "inspection_complete": BOOL,
    "race_comments": STR,
}

SCHEDULE = {
    "season": ("Race_Season", INT),
    "series_id": ("Series_Id", INT),
    "race_id": ("Race_Id", INT),
    "race_name": ("Race_Name", STR),
    "track_id": ("Track_Id", INT),
    "track_name": ("Track_Name", STR),
    "race_state": ("Race_State", STR),
    "race_date": ("Race_Date_Plain", DATE),
    "race_start": ("Race_Date", UTC),
    "television_broadcaster": ("Race_TV", STR),
    "radio_broadcaster": ("Race_Radio", STR),
    "live_stream": ("Race_Live_Stream", STR),
    "practice_1_start": ("Practice_1_Date", UTC),
    "practice_2_start": ("Practice_2_Date", UTC),
    "practice_3_start": ("Practice_3_Date", UTC),
    "qualifying_start": ("Qualifying_Date", UTC),
    "scheduled_laps": ("Scheduled_Laps", INT),
    "actual_laps": ("Actual_Laps", INT),
    "average_speed": ("Average_Speed", FLOAT),
    "winner_driver_id": ("Current_Winner_DriverID", INT),
    "winner_name": ("Current_Winner_Name", STR),
    "winner_car_number": ("Current_Winner_Car_Number", STR),
    "previous_winner_driver_id": ("Previous_Winner", INT),
    "previous_winner_name": ("Previous_Winner_Name", STR),
    "in_season_challenge": BOOL,
    "in_season_challenge_round": STR,
}

RACE_RESULTS = {
    "season": ("race_season", INT),
    "series_id": INT,
    "race_id": INT,
    "result_id": INT,
    "finishing_position": INT,
    "starting_position": INT,
    "car_number": STR,
    "driver_id": INT,
    "driver_name": ("driver_fullname", STR),
    "driver_hometown": STR,
    "team_id": INT,
    "team_name": STR,
    "owner_id": INT,
    "owner_name": ("owner_fullname", STR),
    "crew_chief_id": INT,
    "crew_chief_name": ("crew_chief_fullname", STR),
    "car_make": STR,
    "car_model": STR,
    "sponsor": STR,
    "qualifying_order": INT,
    "qualifying_position": INT,
    "qualifying_speed": FLOAT,
    "laps_completed": INT,
    "laps_led": INT,
    "times_led": INT,
    "finishing_status": STR,
    "laps_behind": ("diff_laps", INT),
    "time_behind_ms": ("diff_time", INT),
    "points_earned": INT,
    "playoff_points_earned": INT,
    "points_position": INT,
    "disqualified": BOOL,
}

STAGE_RESULTS = {
    **_RACE_KEYS,
    "stage_number": INT,
    "finishing_position": INT,
    "driver_id": INT,
    "driver_name": ("driver_fullname", STR),
    "car_number": STR,
    "stage_points": INT,
}

CAUTIONS = {
    **_RACE_KEYS,
    "caution_number": INT,
    "start_lap": INT,
    "end_lap": INT,
    "reason": STR,
    "comment": STR,
    "beneficiary_car_number": STR,
    "flag_state": INT,
}

WEEKEND_RUNS = {
    **_RACE_KEYS,
    "run_id": INT,
    "run_type": INT,
    "run_name": STR,
    "run_start": ("run_date_utc", UTC),
    "finishing_position": INT,
    "driver_id": INT,
    "driver_name": STR,
    "car_number": STR,
    "manufacturer": STR,
    "best_lap_time": FLOAT,
    "best_lap_speed": FLOAT,
    "best_lap_number": INT,
    "laps_completed": INT,
    "delta_leader": FLOAT,
    "disqualified": BOOL,
    "comment": STR,
}

LAP_TIMES = {
    **_RACE_KEYS,
    "driver_id": ("NASCARDriverID", INT),
    "driver_name": ("FullName", STR),
    "car_number": ("Number", STR),
    "manufacturer": ("Manufacturer", STR),
    "lap": ("Lap", INT),
    "lap_time": ("LapTime", FLOAT),
    "lap_speed": ("LapSpeed", FLOAT),
    "running_position": ("RunningPos", INT),
    "flag_state": INT,
}

LAP_NOTES = {
    **_RACE_KEYS,
    "lap": INT,
    "note_id": ("NoteID", INT),
    "flag_state": ("FlagState", INT),
    "note": ("Note", STR),
    "driver_ids": ("DriverIDs", INTS),
}

PIT_STOPS = {
    "series_id": INT,
    "race_id": INT,
    "car_number": ("vehicle_number", STR),
    "driver_name": STR,
    "manufacturer": ("vehicle_manufacturer", STR),
    "lap": ("lap_count", INT),
    "leader_lap": INT,
    "pit_stop_type": STR,
    "pit_in_flag_status": INT,
    "pit_out_flag_status": INT,
    "pit_in_race_time": (without("pit_in_race_time", -1), FLOAT),
    "pit_out_race_time": (without("pit_out_race_time", -1), FLOAT),
    "total_duration": (without("total_duration", -1), FLOAT),
    "pit_stop_duration": (without("pit_stop_duration", -1), FLOAT),
    "in_travel_duration": (without("in_travel_duration", -1), FLOAT),
    "out_travel_duration": (without("out_travel_duration", -1), FLOAT),
    "left_front_tire_changed": BOOL,
    "left_rear_tire_changed": BOOL,
    "right_front_tire_changed": BOOL,
    "right_rear_tire_changed": BOOL,
    "pit_in_position": ("pit_in_rank", INT),
    "pit_out_position": ("pit_out_rank", INT),
    "positions_gained": ("positions_gained_lost", INT),
}

LIVE_FEED = {
    "series_id": INT,
    "race_id": INT,
    "run_id": INT,
    "run_name": STR,
    "run_type": INT,
    "lap_number": INT,
    "laps_in_race": INT,
    "laps_to_go": INT,
    "flag_state": INT,
    "stage_number": ("stage.stage_num", INT),
    "running_position": INT,
    "driver_id": ("driver.driver_id", INT),
    "driver_name": ("driver.full_name", STR),
    "car_number": ("vehicle_number", STR),
    "manufacturer": ("vehicle_manufacturer", STR),
    "sponsor": ("sponsor_name", STR),
    "starting_position": INT,
    "laps_completed": INT,
    "laps_led": (lambda row: _laps_led(row.get("laps_led")), INT),
    "delta": FLOAT,
    "last_lap_time": FLOAT,
    "last_lap_speed": FLOAT,
    "best_lap": INT,
    "best_lap_time": FLOAT,
    "best_lap_speed": FLOAT,
    "average_speed": FLOAT,
    "average_restart_speed": FLOAT,
    "average_running_position": FLOAT,
    "fastest_laps_run": INT,
    "passes_made": INT,
    "times_passed": INT,
    "passing_differential": INT,
    "quality_passes": INT,
    "pit_stop_count": (lambda row: len(row.get("pit_stops") or []), INT),
    "is_on_track": BOOL,
}

LAP_AVERAGES = {
    "series_id": INT,
    "race_id": INT,
    "session_name": STR,
    "driver_id": ("NASCARDriverID", INT),
    "driver_name": ("FullName", STR),
    "car_number": ("Number", STR),
    "manufacturer": ("Manufacturer", STR),
    "sponsor": ("Sponsor", STR),
    "overall_average": ("OverAllAvg", FLOAT),
    "overall_average_rank": ("OverAllAvgRank", INT),
    "best_lap_time": ("BestLapTime", FLOAT),
    "best_lap_rank": ("BestLapRank", INT),
    "best_5_lap_average": (without("Con5Lap", 999), FLOAT),
    "best_5_lap_rank": ("Con5LapRank", INT),
    "best_10_lap_average": (without("Con10Lap", 999), FLOAT),
    "best_10_lap_rank": ("Con10LapRank", INT),
    "best_15_lap_average": (without("Con15Lap", 999), FLOAT),
    "best_15_lap_rank": ("Con15LapRank", INT),
    "best_20_lap_average": (without("Con20Lap", 999), FLOAT),
    "best_20_lap_rank": ("Con20LapRank", INT),
    "best_25_lap_average": (without("Con25Lap", 999), FLOAT),
    "best_25_lap_rank": ("Con25LapRank", INT),
    "best_30_lap_average": (without("Con30Lap", 999), FLOAT),
    "best_30_lap_rank": ("Con30LapRank", INT),
}

LOOP_STATS = {
    **_RACE_KEYS,
    "race_name": STR,
    "driver_id": INT,
    "start_position": ("start_ps", INT),
    "mid_race_position": ("mid_ps", INT),
    "finish_position": ("ps", INT),
    "closing_position": ("closing_ps", INT),
    "closing_laps_differential": ("closing_laps_diff", INT),
    "best_position": ("best_ps", INT),
    "worst_position": ("worst_ps", INT),
    "average_position": ("avg_ps", FLOAT),
    "green_flag_passes": ("passes_gf", INT),
    "green_flag_times_passed": ("passed_gf", INT),
    "pass_differential": ("passing_diff", INT),
    "quality_passes": INT,
    "fastest_laps": ("fast_laps", INT),
    "top_15_laps": ("top15_laps", INT),
    "laps_led": ("lead_laps", INT),
    "laps": INT,
    "driver_rating": ("rating", FLOAT),
}

DRIVER_POINTS = {
    "season": INT,
    "series_id": INT,
    "position": INT,
    "driver_id": INT,
    "driver_name": STR,
    "car_number": ("car_no", STR),
    "manufacturer": STR,
    "points": INT,
    "points_earned": INT,
    "delta_leader": INT,
    "delta_next": INT,
    "starts": INT,
    "wins": INT,
    "poles": INT,
    "top_5": INT,
    "top_10": INT,
    "dnf": INT,
    "laps_led": INT,
    "stage_points": INT,
    "stage_1_wins": INT,
    "stage_2_wins": INT,
    "stage_3_wins": INT,
    "bonus_points": INT,
    "playoff_points": INT,
    "playoff_rank": INT,
    "playoff_race_wins": INT,
    "playoff_stage_wins": INT,
    "is_clinch": BOOL,
}

OWNER_POINTS = {
    "season": INT,
    "series_id": INT,
    "position": INT,
    "owner_id": INT,
    "owner_name": STR,
    "car_number": ("vehicle_number", STR),
    "points": INT,
    "delta_leader": INT,
    "delta_next": INT,
    "starts": INT,
    "wins": INT,
    "poles": INT,
    "top_5": INT,
    "top_10": INT,
    "dnf": INT,
    "bonus_points": INT,
}

MANUFACTURER_POINTS = {
    "season": INT,
    "series_id": INT,
    "position": INT,
    "manufacturer": STR,
    "points": INT,
    "delta_leader": (lambda row: 0 if row.get("delta_leader") == "LEADER" else row.get("delta_leader"), INT),
    "wins": INT,
}

DRIVERS = {
    "driver_id": (without("Nascar_Driver_ID", 0), INT),
    "driver_page_id": ("Driver_ID", INT),
    "driver_name": ("Full_Name", STR),
    "first_name": ("First_Name", STR),
    "last_name": ("Last_Name", STR),
    "series_slug": ("Driver_Series", STR),
    "birth_date": ("DOB", DATE),
    "hometown_city": ("Hometown_City", STR),
    "hometown_state": ("Hometown_State", STR),
    "hometown_country": ("Hometown_Country", STR),
    "residing_city": ("Residing_City", STR),
    "residing_state": ("Residing_State", STR),
    "residing_country": ("Residing_Country", STR),
    "crew_chief_name": ("Crew_Chief", STR),
    "rookie_year_series_1": (without("Rookie_Year_Series_1", "0"), INT),
    "rookie_year_series_2": (without("Rookie_Year_Series_2", "0"), INT),
    "rookie_year_series_3": (without("Rookie_Year_Series_3", "0"), INT),
    "twitter_handle": ("Twitter_Handle", STR),
}

TRACKS = {
    "track_id": INT,
    "track_name": STR,
    "track_type": STR,
    "track_surface": STR,
    "length": FLOAT,
    "track_num_turns": STR,
    "track_banking": STR,
    "frontstretch_length": FLOAT,
    "backstretch_length": FLOAT,
    "year_built": INT,
    "capacity": STR,
    "caution_car_speed": INT,
    "address": STR,
    "city": STR,
    "state": STR,
    "zip": STR,
    "track_owner": STR,
    "track_description": STR,
}


def _laps_led(runs: Any) -> int:
    """Laps led, from the live feed's ``[{start_lap, end_lap}]`` runs; lap 0 is the pace lap."""
    spans = [(r.get("start_lap") or 0, r.get("end_lap") or 0) for r in runs or [] if isinstance(r, dict)]
    return sum(end - max(start, 1) + 1 for start, end in spans if end >= 1)


def _weekend(raw: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """The request's race keys and the weekend feed's race record."""
    races = nodes(raw, "weekend_race")
    return request_of(raw), races[0] if races else {}


def parse_nascar_race_list(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per race of a season, all three national series together.

    Args:
        raw: The ``race_list_basic.json`` answer (its races are keyed ``series_1`` to ``series_3``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RACE_LIST` columns, by series and then in race order.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_race_list
            from sportsdataverse.racing.nascar_parsers import parse_nascar_race_list

            df = parse_nascar_race_list(nascar_race_list(season=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [race for n in (1, 2, 3) for race in nodes(raw, f"series_{n}")]
    return table(rows, RACE_LIST, return_as_pandas)


def parse_nascar_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per race of a series' season schedule, with session times and broadcasters.

    Args:
        raw: The ``schedule-combined-feed.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_schedule
            from sportsdataverse.racing.nascar_parsers import parse_nascar_schedule

            df = parse_nascar_schedule(nascar_schedule(season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "response"), SCHEDULE, return_as_pandas)


def parse_nascar_race_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car in a race's results.

    Args:
        raw: The ``weekend-feed.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RACE_RESULTS` columns, in finishing order.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_race_results
            from sportsdataverse.racing.nascar_parsers import parse_nascar_race_results

            raw = nascar_race_results(race_id=5596, season=2026, series_id=1, return_parsed=False)
            df = parse_nascar_race_results(raw)
            print(df.shape)
    """
    return table(nodes(_weekend(raw)[1], "results"), RACE_RESULTS, return_as_pandas)


def parse_nascar_stage_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per points-paying position of each stage (the final stage is the race result itself).

    Args:
        raw: The ``weekend-feed.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STAGE_RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_stage_results
            from sportsdataverse.racing.nascar_parsers import parse_nascar_stage_results

            raw = nascar_stage_results(race_id=5596, season=2026, series_id=1, return_parsed=False)
            df = parse_nascar_stage_results(raw)
            print(df.shape)
    """
    keys, race = _weekend(raw)
    rows = [
        {**keys, "stage_number": stage.get("stage_number"), **result}
        for stage in nodes(race, "stage_results")
        for result in nodes(stage, "results")
    ]
    return table(rows, STAGE_RESULTS, return_as_pandas)


def parse_nascar_cautions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per caution period of a race.

    Args:
        raw: The ``weekend-feed.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CAUTIONS` columns, in race order.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_cautions
            from sportsdataverse.racing.nascar_parsers import parse_nascar_cautions

            df = parse_nascar_cautions(nascar_cautions(race_id=5596, season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    keys, race = _weekend(raw)
    rows = [{**c, **keys, "caution_number": i} for i, c in enumerate(nodes(race, "caution_segments"), 1)]
    return table(rows, CAUTIONS, return_as_pandas)


def parse_nascar_weekend_runs(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car per practice or qualifying session of a race weekend.

    Args:
        raw: The ``weekend-feed.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`WEEKEND_RUNS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_weekend_runs
            from sportsdataverse.racing.nascar_parsers import parse_nascar_weekend_runs

            raw = nascar_weekend_runs(race_id=5596, season=2026, series_id=1, return_parsed=False)
            df = parse_nascar_weekend_runs(raw)
            print(df.shape)
    """
    keys = request_of(raw)
    rows = [
        {**{k: run.get(k) for k in ("run_type", "run_name", "run_date_utc")}, **result, **keys}
        for run in nodes(raw, "weekend_runs")
        for result in nodes(run, "results")
    ]
    return table(rows, WEEKEND_RUNS, return_as_pandas)


def parse_nascar_lap_times(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car per lap, with the flag the lap was completed under.

    Lap 0 is the starting grid: a running position with no time.

    Args:
        raw: The ``lap-times.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LAP_TIMES` columns, each car's laps in order.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_lap_times
            from sportsdataverse.racing.nascar_parsers import parse_nascar_lap_times

            df = parse_nascar_lap_times(nascar_lap_times(race_id=5596, season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    keys = request_of(raw)
    flags = {f.get("LapsCompleted"): f.get("FlagState") for f in nodes(raw, "flags")}
    rows = [
        {**{k: car.get(k) for k in ("NASCARDriverID", "FullName", "Number", "Manufacturer")}, **lap, **keys,
         "flag_state": flags.get(lap.get("Lap"))}
        for car in nodes(raw, "laps")
        for lap in nodes(car, "Laps")
    ]  # fmt: skip
    return table(rows, LAP_TIMES, return_as_pandas)


def parse_nascar_lap_notes(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per written note on a race, in lap order (lap 0 holds the pre-race notes).

    Args:
        raw: The ``lap-notes.json`` answer (its notes are keyed by lap).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LAP_NOTES` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_lap_notes
            from sportsdataverse.racing.nascar_parsers import parse_nascar_lap_notes

            df = parse_nascar_lap_notes(nascar_lap_notes(race_id=5596, season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    keys = request_of(raw)
    laps = raw.get("laps") if isinstance(raw, dict) else None
    rows = [
        {**note, **keys, "lap": lap} for lap in (laps if isinstance(laps, dict) else {}) for note in nodes(laps, lap)
    ]
    return table(rows, LAP_NOTES, return_as_pandas)


def parse_nascar_pit_stops(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per trip down pit road.

    A time the pit-road timing did not catch (-1 in the feed) is null.

    Args:
        raw: The ``live-pit-data.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PIT_STOPS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_pit_stops
            from sportsdataverse.racing.nascar_parsers import parse_nascar_pit_stops

            df = parse_nascar_pit_stops(nascar_pit_stops(race_id=5596, series_id=1, return_parsed=False))
            print(df.shape)
    """
    keys = request_of(raw)
    return table([{**stop, **keys} for stop in nodes(raw)], PIT_STOPS, return_as_pandas)


def parse_nascar_live_feed(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car on the leaderboard, at the feed's last update.

    Args:
        raw: The ``live-feed.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LIVE_FEED` columns, in running order.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_live_feed
            from sportsdataverse.racing.nascar_parsers import parse_nascar_live_feed

            df = parse_nascar_live_feed(nascar_live_feed(race_id=5596, series_id=1, return_parsed=False))
            print(df.shape)
    """
    race = {k: v for k, v in raw.items() if k != "vehicles"} if isinstance(raw, dict) else {}
    rows = [{**race, **car} for car in nodes(raw, "vehicles")]
    return table(rows, LIVE_FEED, return_as_pandas)


def parse_nascar_lap_averages(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car per practice session, with its best runs of consecutive laps.

    A run length the car never completed (999 in the feed) is null.

    Args:
        raw: The ``lap-averages.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LAP_AVERAGES` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_lap_averages
            from sportsdataverse.racing.nascar_parsers import parse_nascar_lap_averages

            df = parse_nascar_lap_averages(nascar_lap_averages(race_id=5596, series_id=1, return_parsed=False))
            print(df.shape)
    """
    keys = request_of(raw)
    rows = [
        {**car, **keys, "session_name": session.get("Title")}
        for session in nodes(raw)
        for car in nodes(session, "Items")
    ]
    return table(rows, LAP_AVERAGES, return_as_pandas)


def parse_nascar_loop_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver in a race's loop data.

    Args:
        raw: The ``loopstats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LOOP_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_loop_stats
            from sportsdataverse.racing.nascar_parsers import parse_nascar_loop_stats

            df = parse_nascar_loop_stats(nascar_loop_stats(race_id=5596, season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    keys = request_of(raw)
    rows = [{**d, **keys, "race_name": race.get("race_name")} for race in nodes(raw) for d in nodes(race, "drivers")]
    return table(rows, LOOP_STATS, return_as_pandas)


def _standings(raw: Any, columns: dict[str, Any], return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    keys = request_of(raw)
    return table([{**row, **keys} for row in nodes(raw)], columns, return_as_pandas)


def parse_nascar_driver_points(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver in a series' points standings.

    Args:
        raw: The ``drivers-points.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DRIVER_POINTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_driver_points
            from sportsdataverse.racing.nascar_parsers import parse_nascar_driver_points

            df = parse_nascar_driver_points(nascar_driver_points(season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    return _standings(raw, DRIVER_POINTS, return_as_pandas)


def parse_nascar_owner_points(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per car in a series' owner points standings.

    Args:
        raw: The ``owners-points.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`OWNER_POINTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_owner_points
            from sportsdataverse.racing.nascar_parsers import parse_nascar_owner_points

            df = parse_nascar_owner_points(nascar_owner_points(season=2026, series_id=1, return_parsed=False))
            print(df.shape)
    """
    return _standings(raw, OWNER_POINTS, return_as_pandas)


def parse_nascar_manufacturer_points(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per manufacturer in a series' points standings.

    Args:
        raw: The ``manufacturer-points.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MANUFACTURER_POINTS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_manufacturer_points
            from sportsdataverse.racing.nascar_parsers import parse_nascar_manufacturer_points

            raw = nascar_manufacturer_points(season=2026, series_id=1, return_parsed=False)
            df = parse_nascar_manufacturer_points(raw)
            print(df.shape)
    """
    return _standings(raw, MANUFACTURER_POINTS, return_as_pandas)


def parse_nascar_drivers(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per driver page on nascar.com, past and present; a driver can have several pages.

    Args:
        raw: The ``drivers.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DRIVERS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_drivers
            from sportsdataverse.racing.nascar_parsers import parse_nascar_drivers

            df = parse_nascar_drivers(nascar_drivers(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "response"), DRIVERS, return_as_pandas)


def parse_nascar_tracks(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per track.

    Args:
        raw: The ``tracks.json`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TRACKS` columns.

    Example:
        Quick start::

            from sportsdataverse.racing import nascar_tracks
            from sportsdataverse.racing.nascar_parsers import parse_nascar_tracks

            df = parse_nascar_tracks(nascar_tracks(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "items"), TRACKS, return_as_pandas)
