"""Tidy parsers for ESPN motorsport payloads (``espn_racing_*``): Formula 1, IndyCar and the three NASCAR series.

ESPN files a race weekend as an *event* and each timed session as a *competition* of it, so:

* Formula 1 events hold up to five competitions (``FP1``, ``FP2``, ``FP3``, ``Qual``, ``Race``; a sprint weekend
  swaps two practices for the sprint sessions). NASCAR and IndyCar events hold the race alone, with no session
  label: ``session`` is null there;
* a *competitor* is a driver. There are no home and away sides, no box score and no summary;
* ``session_id`` is ESPN's competition id, the wrappers' ``cid`` argument. For NASCAR and IndyCar it equals
  ``event_id``. The driver's ``athlete_id`` is what the wrappers' ``team_id`` argument wants.

ESPN publishes finishing order, grid position and per-driver totals. It has no lap times or telemetry.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._espn_nodes import _bool, _dict, _dicts, _frame, _int, _number, _page, _ref_int, _text
from sportsdataverse.dl_utils import underscore

RACING_SCOREBOARD_SCHEMA: dict[str, Any] = {
    "event_id": pl.Int64,
    "event_name": pl.String,
    "event_short_name": pl.String,
    "event_date": pl.String,
    "event_end_date": pl.String,
    "event_status": pl.String,
    "season": pl.Int64,
    "season_type": pl.Int64,
    "circuit_id": pl.Int64,
    "circuit": pl.String,
    "circuit_city": pl.String,
    "circuit_country": pl.String,
    "session_id": pl.Int64,
    "session": pl.String,
    "session_date": pl.String,
    "session_status": pl.String,
    "completed": pl.Boolean,
    "laps": pl.Int64,
    "broadcast": pl.String,
    "position": pl.Int64,
    "athlete_id": pl.Int64,
    "athlete_name": pl.String,
    "athlete_country": pl.String,
    "winner": pl.Boolean,
}

RACING_RESULTS_SCHEMA: dict[str, Any] = {
    "event_id": pl.Int64,
    "session_id": pl.Int64,
    "session": pl.String,
    "session_date": pl.String,
    "position": pl.Int64,
    "start_position": pl.Int64,
    "athlete_id": pl.Int64,
    "winner": pl.Boolean,
    "vehicle_number": pl.String,
    "manufacturer": pl.String,
    "team": pl.String,
    "sponsor": pl.String,
    "owner": pl.String,
    "crew_chief": pl.String,
}

RACING_STANDINGS_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "table_id": pl.Int64,
    "table": pl.String,
    "rank": pl.Int64,
    "athlete_id": pl.Int64,
    "athlete_name": pl.String,
    "athlete_country": pl.String,
    "team_id": pl.Int64,
    "team_name": pl.String,
    "points": pl.Float64,
    "wins": pl.Int64,
    "poles": pl.Int64,
    "top5": pl.Int64,
    "top10": pl.Int64,
}

RACING_STANDINGS_TABLE_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "season_type": pl.Int64,
    "table_id": pl.Int64,
    "table": pl.String,
    "athlete_id": pl.Int64,
    "team_id": pl.Int64,
}

#: ESPN's names for the standings totals every series shares, by the column they fill.
_STANDINGS_TOTALS = {
    "championshipPts": "points",
    "points": "points",
    "rank": "rank",
    "wins": "wins",
    "poles": "poles",
    "top5": "top5",
    "top10": "top10",
}


# --- scoreboard ------------------------------------------------------------------------------------------------


def _scoreboard_rows(payload: dict) -> Iterator[dict[str, Any]]:
    for event in _dicts(payload.get("events")):
        season, circuit = _dict(event.get("season")), _dict(event.get("circuit"))
        address = _dict(circuit.get("address"))
        event_row = {
            "event_id": _int(event.get("id")),
            "event_name": _text(event.get("name")),
            "event_short_name": _text(event.get("shortName")),
            "event_date": event.get("date"),
            "event_end_date": event.get("endDate"),
            "event_status": _dict(_dict(event.get("status")).get("type")).get("name"),
            "season": _int(season.get("year")),
            "season_type": _int(season.get("type")),
            "circuit_id": _int(circuit.get("id")),
            "circuit": _text(circuit.get("fullName")),
            "circuit_city": _text(address.get("city")),
            "circuit_country": _text(address.get("country")),
        }
        for session in _dicts(event.get("competitions")):
            status = _dict(session.get("status"))
            session_row = {
                **event_row,
                "session_id": _int(session.get("id")),
                "session": _text(_dict(session.get("type")).get("abbreviation")),
                "session_date": session.get("date"),
                "session_status": _dict(status.get("type")).get("name"),
                "completed": _bool(_dict(status.get("type")).get("completed")),
                "laps": _int(status.get("period")),
                "broadcast": _text(session.get("broadcast")),
            }
            # A session with no entry list yet (or a canceled race) keeps one row, so the calendar is whole.
            for driver in _dicts(session.get("competitors")) or [{}]:
                athlete = _dict(driver.get("athlete"))
                yield {
                    **session_row,
                    "position": _int(driver.get("order")),
                    "athlete_id": _int(driver.get("id")),
                    "athlete_name": _text(athlete.get("displayName")),
                    "athlete_country": _text(_dict(athlete.get("flag")).get("alt")),
                    "winner": _bool(driver.get("winner")),
                }


def parse_racing_scoreboard(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """ESPN motorsport scoreboard: one row per driver per session.

    Args:
        payload: The raw Site v2 ``scoreboard`` JSON ``Dict`` (``espn_racing_scoreboard``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`RACING_SCOREBOARD_SCHEMA` columns: the race weekend (``event_*``, ``circuit*``),
        the session (``session_id``, ``session``, ``session_date``, ``session_status``, ``laps``) and the driver
        (``position``, ``athlete_id``, ``athlete_name``, ``winner``). ``position`` is ESPN's running order: the
        finishing position once ``completed`` is true. A session without an entry list, such as a canceled race,
        keeps one row whose driver columns are null. Zero rows with the same columns for an empty or malformed
        payload.

    Example:
        Quick start::

            from sportsdataverse.racing import espn_racing_scoreboard, parse_racing_scoreboard
            raw = espn_racing_scoreboard(league="f1", dates="20261206", return_parsed=False)
            df = parse_racing_scoreboard(raw)
            print(df.select("event_name", "session", "position", "athlete_name"))

        The race only::

            df.filter(pl.col("session") == "Race")

        See Also:
            * `sdvplot`_ -- tables and charts for SportsDataverse frames

        .. _sdvplot: https://sdvplot.sportsdataverse.org
    """
    return _frame(list(_scoreboard_rows(_dict(payload))), RACING_SCOREBOARD_SCHEMA, return_as_pandas)


# --- Core v2 sessions and entry lists --------------------------------------------------------------------------


def _driver_row(driver: dict) -> dict[str, Any]:
    vehicle = _dict(driver.get("vehicle"))
    return {
        "position": _int(driver.get("order")),
        "start_position": _int(driver.get("startOrder")),
        "athlete_id": _int(driver.get("id")),
        "winner": _bool(driver.get("winner")),
        "vehicle_number": _text(vehicle.get("number")),
        "manufacturer": _text(vehicle.get("manufacturer")),
        "team": _text(vehicle.get("team")),
        "sponsor": _text(vehicle.get("sponsor")),
        "owner": _text(vehicle.get("owner")),
        "crew_chief": _text(vehicle.get("crewChief")),
    }


def parse_racing_results(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Entry lists with grid and finishing positions: one row per driver per session.

    Takes any Core v2 node that lists drivers: an event (all of its sessions), its ``competitions`` page, one
    competition, that competition's ``competitors`` page or one competitor.

    Args:
        payload: The raw JSON ``Dict`` of ``espn_racing_game``, ``espn_racing_game_competitions``,
            ``espn_racing_game_competition``, ``espn_racing_game_teams`` or ``espn_racing_game_team``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`RACING_RESULTS_SCHEMA` columns: ``event_id``, ``session_id``, ``session``,
        ``session_date``, then ``position``, ``start_position`` (the grid, null for practice and qualifying),
        ``athlete_id``, ``winner`` and the car (``vehicle_number``, ``manufacturer``, ``team``, ``sponsor``,
        ``owner``, ``crew_chief``; Formula 1 fills only the number and the manufacturer). Drivers come as ids;
        names are in the scoreboard. ``winner`` is null when ESPN flags nobody, as in six 2026 NASCAR Cup
        events: use ``position == 1`` there. ``session`` and ``session_date`` are null for a competitors payload,
        which does not carry them. Zero rows with the same columns for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.racing import espn_racing_game_teams, parse_racing_results
            raw = espn_racing_game_teams(
                event_id=202611080042, cid=202611080042, league="nascar-premier", return_parsed=False
            )
            df = parse_racing_results(raw)
            print(df.select("position", "start_position", "vehicle_number", "team"))

        Places gained from the grid::

            df.with_columns(gained=pl.col("start_position") - pl.col("position")).sort("gained", descending=True)
    """
    node = _dict(payload)
    items = _dicts(node.get("items"))
    if items:
        _page(node, len(items), "rows")
    nodes = items or _dicts(node.get("competitions")) or ([node] if node.get("$ref") else [])
    rows: list[dict[str, Any]] = []
    for entry in nodes:
        keys: dict[str, Any] = {"event_id": _ref_int(entry, "events"), "session_id": _ref_int(entry, "competitions")}
        if isinstance(entry.get("competitors"), list):
            keys["session"] = _text(_dict(entry.get("type")).get("abbreviation"))
            keys["session_date"] = entry.get("date")
            rows.extend({**keys, **_driver_row(d)} for d in _dicts(entry["competitors"]))
        elif _ref_int(entry, "competitors") is not None:
            rows.append({**keys, **_driver_row(entry)})
    return _frame(rows, RACING_RESULTS_SCHEMA, return_as_pandas)


# --- standings -------------------------------------------------------------------------------------------------


def _points(stat: dict) -> float | None:
    """A race's points: ESPN sends ``"-"`` (did not score or start) and ``" "`` (not run) with no value."""
    value = _number(stat.get("value"))
    if value is not None:
        return value
    try:
        return float(str(stat.get("displayValue")).replace(",", ""))
    except ValueError:
        return None


def parse_racing_standings(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Championship standings: one row per driver, or per constructor in Formula 1's second table.

    Args:
        payload: The raw ``standings`` JSON ``Dict`` (``espn_racing_standings``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`RACING_STANDINGS_SCHEMA` columns: ``season``, ``table`` (``Driver Standings``,
        ``Constructor Standings``), ``rank``, the driver or the team, ``points`` and, for NASCAR alone, ``wins``,
        ``poles``, ``top5``, ``top10`` (null elsewhere: ``espn_racing_season_type_standing`` has them for every
        series). Formula 1 adds one ``race_<code>`` column per race weekend with the points scored there
        (``race_aus``, ``race_mco``), null where ESPN shows none. A driver's add up to ``points``; ESPN's
        constructor cells can fall short of it. Zero rows with the shared columns for an empty or malformed
        payload.

    Example:
        Quick start::

            from sportsdataverse.racing import espn_racing_standings, parse_racing_standings
            raw = espn_racing_standings(league="nascar-premier", return_parsed=False)
            df = parse_racing_standings(raw)
            print(df.select("rank", "athlete_name", "points", "wins"))

        Formula 1 constructors::

            df.filter(pl.col("table") == "Constructor Standings")
    """
    node = _dict(payload)
    rows: list[dict[str, Any]] = []
    races: dict[str, Any] = {}
    for child in _dicts(node.get("children")) or [node]:
        table = _dict(child.get("standings"))
        for entry in _dicts(table.get("entries")):
            athlete, team = _dict(entry.get("athlete")), _dict(entry.get("team"))
            row: dict[str, Any] = {
                "season": _int(table.get("season")),
                "table_id": _int(child.get("id")),
                "table": _text(child.get("name")) or _text(table.get("displayName")),
                "athlete_id": _int(athlete.get("id")),
                "athlete_name": _text(athlete.get("displayName")),
                "athlete_country": _text(_dict(athlete.get("flag")).get("alt")),
                "team_id": _int(team.get("id")),
                "team_name": _text(team.get("displayName")),
            }
            for stat in _dicts(entry.get("stats")):
                name = stat.get("name")
                column = _STANDINGS_TOTALS.get(str(name))
                if column is not None:
                    row[column] = _points(stat) if column == "points" else _int(_points(stat))
                elif isinstance(name, str) and _int(stat.get("id")):  # a race: its id is the event's
                    races[f"race_{name.lower()}"] = pl.Float64
                    row[f"race_{name.lower()}"] = _points(stat)
            rows.append(row)
    return _frame(rows, {**RACING_STANDINGS_SCHEMA, **races}, return_as_pandas)


def parse_racing_standings_table(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One Core v2 standings table with every season total ESPN keeps: one row per driver or constructor.

    Args:
        payload: The raw JSON ``Dict`` of ``espn_racing_season_type_standing``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`RACING_STANDINGS_TABLE_SCHEMA` keys (``season``, ``season_type``, ``table_id``,
        ``table``, ``athlete_id``, ``team_id``) and one Float64 column per stat ESPN sends, snake-cased
        (``championship_pts``, ``behind``, ``starts``, ``laps_lead``, ``winnings``, ...). The set differs by
        series. Zero rows with the keys alone for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.racing import espn_racing_season_type_standing, parse_racing_standings_table
            raw = espn_racing_season_type_standing(
                season=2026, season_type=2, standings_id=0, league="nascar-premier", return_parsed=False
            )
            df = parse_racing_standings_table(raw)
            print(df.sort("championship_pts", descending=True).head())
    """
    node = _dict(payload)
    keys = {
        "season": _ref_int(node, "seasons"),
        "season_type": _ref_int(node, "types"),
        "table_id": _int(node.get("id")),
        "table": _text(node.get("displayName")),
    }
    rows: list[dict[str, Any]] = []
    stats: dict[str, Any] = {}
    for entry in _dicts(node.get("standings")):
        row: dict[str, Any] = {
            **keys,
            "athlete_id": _ref_int(entry.get("athlete"), "athletes"),
            "team_id": _ref_int(entry.get("team"), "teams") or _ref_int(entry.get("manufacturer"), "manufacturers"),
        }
        for record in _dicts(entry.get("records")):
            for stat in _dicts(record.get("stats")):
                name = stat.get("name")
                if isinstance(name, str) and underscore(name) not in RACING_STANDINGS_TABLE_SCHEMA:
                    stats[underscore(name)] = pl.Float64
                    row[underscore(name)] = _number(stat.get("value"))
        rows.append(row)
    return _frame(rows, {**RACING_STANDINGS_TABLE_SCHEMA, **stats}, return_as_pandas)
