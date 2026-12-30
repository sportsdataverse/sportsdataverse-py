"""Parsers for the API behind World Aquatics' site.

One event answer holds results of six sports, so it has four readings: the results themselves, swimming splits, dives
and water polo matches. Birth dates are never read.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

from sportsdataverse._league_feeds import (
    BOOL,
    DATE,
    FLOAT,
    INT,
    ITEMS_KEY,
    STR,
    STRS,
    UTC,
    at,
    nodes,
    request_of,
    table,
)

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl

__all__ = [
    "parse_world_aquatics_athlete_medals",
    "parse_world_aquatics_athlete_results",
    "parse_world_aquatics_athletes",
    "parse_world_aquatics_competitions",
    "parse_world_aquatics_dives",
    "parse_world_aquatics_events",
    "parse_world_aquatics_medalists",
    "parse_world_aquatics_medals",
    "parse_world_aquatics_open_water_rankings",
    "parse_world_aquatics_results",
    "parse_world_aquatics_schedule",
    "parse_world_aquatics_splits",
    "parse_world_aquatics_swimming_rankings",
    "parse_world_aquatics_swimming_records",
    "parse_world_aquatics_water_polo_matches",
    "parse_world_aquatics_water_polo_rankings",
]

_MEDALS = {1: "G", 2: "S", 3: "B"}


def _seconds(path: str) -> Callable[[dict[str, Any]], float | None]:
    """Convert elapsed and split times to seconds, including forms such as ``1:02:01.30``.

    Missing times and status labels such as withdrawals have no duration.
    """

    def value(row: dict[str, Any]) -> float | None:
        parts = str(at(row, path) or "").lstrip("+").split(":")
        seconds = 0.0
        scale = 1
        for part in reversed(parts):
            if not part.replace(".", "", 1).isdecimal():
                return None
            seconds += float(part) * scale
            scale *= 60
        return round(seconds, 2)

    return value


def _metres(row: dict[str, Any]) -> str | None:
    """``"150m"`` as ``"150"``."""
    return str(row.get("Distance") or "").removesuffix("m") or None


def _european_day(path: str) -> Callable[[dict[str, Any]], str | None]:
    """``"07-11-2026"``, day first, as an ISO date."""

    def value(row: dict[str, Any]) -> str | None:
        parts = str(at(row, path) or "").split("-")
        return "-".join(reversed(parts)) if len(parts) == 3 else None

    return value


def _either(*paths: str) -> Callable[[dict[str, Any]], Any]:
    """The first of several places that holds a value."""
    return lambda row: next((found for path in paths if (found := at(row, path)) not in (None, "")), None)


def _place(key: str) -> Callable[[dict[str, Any]], str | None]:
    """A rank without the sign of a tie: ``"=2"`` as ``"2"``."""
    return lambda row: str(row.get(key) or "").lstrip("=") or None


def _members(row: dict[str, Any]) -> list[str] | None:
    """The swimmers of a relay, the athletes of a routine or the players of a team."""
    for key in ("SubResults", "Competitors", "Team.Competitors", "TeamMembers"):
        names = [str(node["FullName"]) for node in nodes(row, key) if node.get("FullName")]
        if len(names) > 1:
            return names
    return None


def _person(*keys: str) -> Callable[[dict[str, Any]], Any]:
    """What a result says of its athlete; a solo routine keeps it with its one competitor."""

    def value(row: dict[str, Any]) -> Any:
        competitors = nodes(row, "Competitors")
        places = [row, *(competitors if len(competitors) == 1 else [])]
        return next((place[key] for place in places for key in keys if place.get(key) not in (None, "")), None)

    return value


COMPETITIONS = {
    "competition_id": ("id", INT),
    "competition": ("name", STR),
    "competition_type": ("competitionType.name", STR),
    "start_date": ("venueDateFrom", DATE),
    "end_date": ("venueDateTo", DATE),
    "city": ("location.city", STR),
    "country_code": ("location.countryCode", STR),
    "country": ("location.countryName", STR),
    "disciplines": STRS,
}
EVENTS = {
    "competition_id": INT,
    "competition": STR,
    "sport_code": STR,
    "sport": STR,
    "event_id": ("Id", STR),
    "event": ("DisciplineName", STR),
    "gender": ("Gender", STR),
    "heats": (lambda row: len(nodes(row, "HeatList")), INT),
    "phases": (lambda row: list(dict.fromkeys(str(heat.get("Phase")) for heat in nodes(row, "HeatList"))), STRS),
    "is_official": (lambda row: _all_official(row), BOOL),
}
SCHEDULE = {
    "competition_id": INT,
    "start_time": ("UtcDateTime", UTC),
    "local_date": ("Date", DATE),
    "local_time": ("Time", STR),
    "day": ("Day", INT),
    "sport_code": ("SportCode", STR),
    "event_id": ("DisciplineId", STR),
    "event": ("DisciplineName", STR),
    "phase": ("PhaseName", STR),
    "session": ("Name", STR),
    "result_status": ("ResultStatus", STR),
    "venue": ("Venue", STR),
    "match_number": ("MatchNo", INT),
    "home_country_code": ("TeamHomeCode", STR),
    "home_country": ("TeamHomeName", STR),
    "away_country_code": ("TeamAwayCode", STR),
    "away_country": ("TeamAwayName", STR),
}
MEDALS = {
    "competition_id": INT,
    "sport_code": STR,
    "is_total": BOOL,
    "rank": (_place("Rank"), INT),
    "country_code": ("CountryCode", STR),
    "country": ("CountryName", STR),
    "gold": ("Gold.Count", INT),
    "silver": ("Silver.Count", INT),
    "bronze": ("Bronze.Count", INT),
    "total": ("TotalCount", INT),
}
_PERSON = {
    "country_code": ("NAT", STR),
    "name": (_person("FullName", "NATName"), STR),
    "members": (_members, STRS),
    "person_id": (_person("PersonId"), STR),
    "age": (_person("AthleteResultAge"), INT),
}
MEDALISTS = {
    "competition_id": INT,
    "sport_code": STR,
    "event_id": STR,
    "event": STR,
    "medal": STR,
    **_PERSON,
    "time": ("Time", STR),
    "points": (_either("TotalPoints", "Points"), FLOAT),
}
_HEAT = {
    "event_id": STR,
    "competition": STR,
    "event": STR,
    "phase": STR,
    "heat": STR,
}
RESULTS = {
    **_HEAT,
    "is_summary": BOOL,
    "sport_code": STR,
    "start_time": UTC,
    "result_status": STR,
    "rank": (_place("Rank"), INT),
    "heat_rank": (_place("HeatRank"), INT),
    "medal": ("MedalTag", STR),
    **_PERSON,
    "lane": ("Lane", INT),
    "bib": ("Bib", INT),
    "time": ("Time", STR),
    "seconds": (_seconds("Time"), FLOAT),
    "time_behind": ("TimeBehind", STR),
    "reaction_time": ("RT", FLOAT),
    "points": (_either("TotalPoints", "Points"), FLOAT),
    "points_behind": ("PointsBehind", FLOAT),
    "record": ("RecordType", STR),
    "qualified": ("Qualified", STR),
    "status": ("ScoringAbbr", STR),
}
SPLITS = {
    **_HEAT,
    "country_code": STR,
    "name": STR,
    "person_id": STR,
    "leg": INT,
    "split": ("Order", INT),
    "distance": (_metres, INT),
    "time": ("Time", STR),
    "seconds": (_seconds("Time"), FLOAT),
    "split_seconds": (_seconds("DifferentialTime"), FLOAT),
}
DIVES = {
    **_HEAT,
    "country_code": STR,
    "name": STR,
    "person_id": STR,
    "dive": ("DiveOrder", INT),
    "dive_code": ("DiveNo", STR),
    "difficulty": ("DD", FLOAT),
    "points": ("DivePoints", FLOAT),
    "rank": (_place("DiveRank"), INT),
    "total_points": ("TotalPoints", FLOAT),
    "total_rank": (_place("OverallRank"), INT),
    "points_behind": ("PointsBehind", FLOAT),
    "judges_scores": (lambda row: [str(j.get("Score")) for j in nodes(row, "JudgesScores")] or None, STRS),
}


def _score(key: str) -> dict[str, Any]:
    return {
        f"{side.lower()}_{key}": (f"{source}{side}", INT) for source in (_PERIODS[key],) for side in ("Home", "Away")
    }


_PERIODS = {
    "score": "FinalScore",
    "quarter_1": "Q1Score",
    "quarter_2": "Q2Score",
    "quarter_3": "Q3Score",
    "quarter_4": "Q4Score",
    "shootout": "PSO",
}
WATER_POLO_MATCHES = {
    **_HEAT,
    "match_number": ("MatchNo", INT),
    "start_time": UTC,
    "result_status": STR,
    "home_country_code": ("TeamHomeCode", STR),
    "home_country": ("TeamHomeName", STR),
    "away_country_code": ("TeamAwayCode", STR),
    "away_country": ("TeamAwayName", STR),
    **{name: spec for key in _PERIODS for name, spec in _score(key).items()},
}
ATHLETES = {
    "athlete_id": ("id", INT),
    "person_id": ("providerId", STR),
    "name": ("fullName", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "country_code": ("nationality", STR),
    "gender": STR,
    "disciplines": STRS,
}
ATHLETE_RESULTS = {
    "athlete_id": INT,
    "result_date": ("Date", DATE),
    "sport_code": ("SportCode", STR),
    "competition": ("CompetitionName", STR),
    "competition_type": ("CompetitionType", STR),
    "city": ("CompetitionCity", STR),
    "host_country_code": ("CompetitionCountry", STR),
    "event": ("DisciplineName", STR),
    "phase": ("PhaseName", STR),
    "rank": (_place("Rank"), INT),
    "medal": ("MedalTag", STR),
    "time": ("Time", STR),
    "seconds": (_seconds("Time"), FLOAT),
    "points": ("Points", FLOAT),
    "record": ("RecordType", STR),
    "country_code": ("NAT", STR),
    "club": ("ClubName", STR),
    "age": ("AthleteResultAge", INT),
}
ATHLETE_MEDALS = {
    "athlete_id": INT,
    "competition_type": ("Name", STR),
    "gold": ("GoldCount", INT),
    "silver": ("SilverCount", INT),
    "bronze": ("BronzeCount", INT),
    "total": ("TotalCount", INT),
}
SWIMMING_RANKINGS = {
    "rank": INT,
    "event": ("disciplineName", STR),
    "pool": STR,
    "person_id": ("personId", STR),
    "name": ("fullName", STR),
    "country_code": ("participantCountryCode", STR),
    "country": ("participantCountryName", STR),
    "age": ("athleteResultAge", INT),
    "time": STR,
    "seconds": (_seconds("time"), FLOAT),
    "points": ("finaPoints", FLOAT),
    "medal": (lambda row: _MEDALS.get(row.get("medalTag") or 0), STR),
    "result_date": ("resultDate", DATE),
    "competition": ("eventName", STR),
    "city": ("eventCity", STR),
    "host_country_code": ("eventCountryCode", STR),
}
_RACE = {
    "event": ("disciplineName", STR),
    "competition": ("eventName", STR),
    "city": STR,
    "host_country_code": ("countryCode", STR),
}
OPEN_WATER_RANKINGS = {
    "rank": INT,
    "person_id": STR,
    "name": STR,
    "country_code": STR,
    "age": INT,
    "total_points": FLOAT,
    **_RACE,
    "race_date": (_european_day("date"), DATE),
    "race_rank": INT,
    "race_points": ("points", FLOAT),
}
WATER_POLO_RANKINGS = {
    "rank": INT,
    "country_code": STR,
    "total_points": FLOAT,
    "competition": ("eventName", STR),
    "city": STR,
    "host_country_code": ("countryCode", STR),
    "phase": ("phaseName", STR),
    "match_date": (_european_day("matchDate"), DATE),
    "team_a": ("teamA", STR),
    "team_b": ("teamB", STR),
    "result": ("matchResult", STR),
    "winner": STR,
    "match_points": ("points", FLOAT),
}
SWIMMING_RECORDS = {
    "record": ("recordName", STR),
    "record_status": ("recordStatus", INT),
    "event": ("eventDisciplineName", STR),
    "pool": STR,
    "time": ("timeFormatted", STR),
    "seconds": (_seconds("timeFormatted"), FLOAT),
    "person_id": ("personId", STR),
    "name": ("fullName", STR),
    "country_code": ("nationalityCode", STR),
    "country": ("nationalityName", STR),
    "record_date": ("date", DATE),
    "days_held": ("heldFor", INT),
    "competition": ("officialName", STR),
    "city": STR,
    "host_country_code": ("countryCode", STR),
}
_POOLS = {0: "LCM", 1: "SCM"}


def _all_official(row: dict[str, Any]) -> bool | None:
    heats = [heat.get("ResultStatus") for heat in nodes(row, "HeatList")]
    return all(status == "OFFICIAL" for status in heats) if heats else None


def _asked(raw: Any, name: str) -> dict[str, Any]:
    """The argument of the request that every row of its answer belongs to."""
    return {name: request_of(raw).get(name)}


def _heats(raw: Any) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    """Each result of an event with its heat.

    The summaries are left out, for they repeat the heats' results. Artistic swimming's stay: they alone hold the total of
    the technical and the free routine, and the medal.
    """
    event = {
        "event_id": at(raw, "Id"),
        "competition": at(raw, "EventName"),
        "event": at(raw, "DisciplineName"),
        "sport_code": at(raw, "SportCode"),
    }
    for heat in nodes(raw, "Heats"):
        is_summary = bool(heat.get("IsSummary"))
        if is_summary and event["sport_code"] != "SY":
            continue
        shared = {
            **event,
            "phase": heat.get("PhaseName"),
            "heat": heat.get("Name"),
            "is_summary": is_summary,
            "start_time": heat.get("UtcDateTime"),
            "result_status": heat.get("ResultStatus"),
        }
        for result in nodes(heat, "Results"):
            yield shared, result


def _swimmers(result: dict[str, Any]) -> list[dict[str, Any]]:
    """The swimmers whose splits a result holds: those of a relay, or the one swimmer."""
    return nodes(result, "SubResults") or [result]


def _who(result: dict[str, Any]) -> dict[str, Any]:
    return {
        "country_code": result.get("NAT"),
        "name": result.get("FullName") or result.get("NATName"),
        "person_id": result.get("PersonId"),
    }


def parse_world_aquatics_competitions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per competition.

    Args:
        raw: The ``competitions`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`COMPETITIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_competitions
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_competitions

            raw = world_aquatics_competitions(discipline="SW", end="2025-08-31", start="2025-07-01", return_parsed=False)
            df = parse_world_aquatics_competitions(raw)
            print(df.shape)
    """
    return table(nodes(raw, "content"), COMPETITIONS, return_as_pandas)


def parse_world_aquatics_events(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event of a competition, by sport.

    Args:
        raw: The competition's ``events`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_events
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_events

            df = parse_world_aquatics_events(world_aquatics_events(competition_id=4725, return_parsed=False))
            print(df.shape)
    """
    asked = {**_asked(raw, "competition_id"), "competition": at(raw, "Name")}
    rows = [
        {**event, **asked, "sport_code": sport.get("Code"), "sport": sport.get("Name")}
        for sport in nodes(raw, "Sports")
        for event in nodes(sport, "DisciplineList")
    ]
    return table(rows, EVENTS, return_as_pandas)


def parse_world_aquatics_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per session or match, in order.

    Args:
        raw: The competition's ``schedule`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_schedule
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_schedule

            df = parse_world_aquatics_schedule(world_aquatics_schedule(competition_id=4725, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "competition_id")
    return table([{**row, **asked} for row in nodes(raw, ITEMS_KEY)], SCHEDULE, return_as_pandas)


def parse_world_aquatics_medals(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per country and sport, all sports together first.

    Args:
        raw: The competition's ``medals`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MEDALS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_medals
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_medals

            df = parse_world_aquatics_medals(world_aquatics_medals(competition_id=4725, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "competition_id")
    rows = [
        {**row, **asked, "sport_code": code, "is_total": code.startswith("SUM")}
        for sport in nodes(raw, "Medals.SportMedals")
        for code in [str(sport.get("SportCode"))]
        for row in nodes(sport, "Countries")
    ]
    return table(rows, MEDALS, return_as_pandas)


def parse_world_aquatics_medalists(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per medal: who won it, in which event.

    Args:
        raw: The competition's ``medals`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MEDALISTS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_medalists
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_medalists

            df = parse_world_aquatics_medalists(world_aquatics_medalists(competition_id=4725, return_parsed=False))
            print(df.shape)
    """
    asked = _asked(raw, "competition_id")
    rows = [
        {
            **result,
            **asked,
            "sport_code": sport.get("SportCode"),
            "event_id": heat.get("EventDisciplineId"),
            "event": heat.get("DisciplineName"),
            "medal": medal[0],
        }
        for sport in nodes(raw, "Medals.SportMedals")
        if not str(sport.get("SportCode")).startswith("SUM")
        for country in nodes(sport, "Countries")
        for medal in ("Gold", "Silver", "Bronze")
        for heat in nodes(country, f"{medal}.Heats")
        for result in nodes(heat, "Results")
    ]
    return table(rows, MEDALISTS, return_as_pandas)


def parse_world_aquatics_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per result in each heat; a relay or a routine is one row, with its members. Water polo has its own reader.

    In artistic swimming the rows with ``is_summary`` hold the total of the routines, and the medal.

    Args:
        raw: The ``events`` answer of one event.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_results
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_results

            raw = world_aquatics_results(event_id="6301246c-86e4-498e-b99d-b2b193d87bd1", return_parsed=False)
            df = parse_world_aquatics_results(raw)
            print(df.shape)
    """
    rows = [
        {**result, **heat}
        for heat, result in _heats(raw)
        if "TeamHomeName" not in result and "MatchesPlayed" not in result
    ]
    return table(rows, RESULTS, return_as_pandas)


def parse_world_aquatics_splits(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per split time of each swimmer in each heat.

    Args:
        raw: The ``events`` answer of one event.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SPLITS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_splits
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_splits

            raw = world_aquatics_splits(event_id="e2210026-833f-4022-80d7-81045556ac4e", return_parsed=False)
            df = parse_world_aquatics_splits(raw)
            print(df.shape)
    """
    rows = [
        {**split, **heat, **_who({**swimmer, "NAT": result.get("NAT")}), "leg": leg if len(swimmers) > 1 else None}
        for heat, result in _heats(raw)
        for swimmers in [_swimmers(result)]
        for leg, swimmer in enumerate(swimmers, start=1)
        for split in nodes(swimmer, "Splits")
    ]
    return table(rows, SPLITS, return_as_pandas)


def parse_world_aquatics_dives(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per dive, with the scores of the judges.

    Args:
        raw: The ``events`` answer of one event.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DIVES` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_dives
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_dives

            raw = world_aquatics_dives(event_id="03f597d0-b323-4660-9be3-b65bae0c95b0", return_parsed=False)
            df = parse_world_aquatics_dives(raw)
            print(df.shape)
    """
    rows = [{**dive, **heat, **_who(result)} for heat, result in _heats(raw) for dive in nodes(result, "Dives")]
    return table(rows, DIVES, return_as_pandas)


def parse_world_aquatics_water_polo_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per water polo match, with the score by quarter.

    Args:
        raw: The ``events`` answer of one event.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`WATER_POLO_MATCHES` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_water_polo_matches
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_water_polo_matches

            raw = world_aquatics_water_polo_matches(event_id="f88f60dc-0e85-4afe-8ab0-dc72f6c16441", return_parsed=False)
            df = parse_world_aquatics_water_polo_matches(raw)
            print(df.shape)
    """
    rows = [{**result, **heat} for heat, result in _heats(raw) if "TeamHomeName" in result]
    return table(rows, WATER_POLO_MATCHES, return_as_pandas)


def parse_world_aquatics_athletes(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per athlete.

    Args:
        raw: The ``athletes`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ATHLETES` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_athletes
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_athletes

            df = parse_world_aquatics_athletes(world_aquatics_athletes(name="ledecky", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "content"), ATHLETES, return_as_pandas)


def parse_world_aquatics_athlete_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per result, newest first.

    Args:
        raw: The athlete's ``results`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ATHLETE_RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_athlete_results
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_athlete_results

            raw = world_aquatics_athlete_results(athlete_id=1002483, return_parsed=False)
            df = parse_world_aquatics_athlete_results(raw)
            print(df.shape)
    """
    asked = _asked(raw, "athlete_id")
    return table([{**row, **asked} for row in nodes(raw, "Results")], ATHLETE_RESULTS, return_as_pandas)


def parse_world_aquatics_athlete_medals(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per kind of competition.

    Args:
        raw: The athlete's ``medals`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ATHLETE_MEDALS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_athlete_medals
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_athlete_medals

            raw = world_aquatics_athlete_medals(athlete_id=1002483, return_parsed=False)
            df = parse_world_aquatics_athlete_medals(raw)
            print(df.shape)
    """
    asked = _asked(raw, "athlete_id")
    return table([{**row, **asked} for row in nodes(raw, "MedalsByEventType")], ATHLETE_MEDALS, return_as_pandas)


def parse_world_aquatics_swimming_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per time, fastest first.

    Args:
        raw: The ``rankings/swimming`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SWIMMING_RANKINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_swimming_rankings
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_swimming_rankings

            raw = world_aquatics_swimming_rankings(distance=800, gender="F", stroke="FREESTYLE", year=2025, return_parsed=False)
            df = parse_world_aquatics_swimming_rankings(raw)
            print(df.shape)
    """
    rows = [{**row, "pool": _POOLS.get(row.get("pool", -1))} for row in nodes(raw, "swimmingWorldRankings")]
    return table(rows, SWIMMING_RANKINGS, return_as_pandas)


def parse_world_aquatics_open_water_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per race that counts for a swimmer's points.

    Args:
        raw: The ``rankings/openWaterSwimming`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`OPEN_WATER_RANKINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_open_water_rankings
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_open_water_rankings

            raw = world_aquatics_open_water_rankings(gender="F", return_parsed=False)
            df = parse_world_aquatics_open_water_rankings(raw)
            print(df.shape)
    """
    rows = [
        {
            **race,
            "race_rank": race.get("rank"),
            "rank": swimmer.get("rank"),
            "person_id": swimmer.get("personId"),
            "name": f"{swimmer.get('firstName') or ''} {swimmer.get('lastName') or ''}",
            "country_code": swimmer.get("countryCode"),
            "age": swimmer.get("age"),
            "total_points": swimmer.get("points"),
        }
        for swimmer in nodes(raw, "items")
        for race in nodes(swimmer, "details") or [{}]
    ]
    return table(rows, OPEN_WATER_RANKINGS, return_as_pandas)


def parse_world_aquatics_water_polo_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match that counts for a team's points.

    Args:
        raw: The ``rankings/waterPolo`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`WATER_POLO_RANKINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_water_polo_rankings
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_water_polo_rankings

            raw = world_aquatics_water_polo_rankings(gender="F", return_parsed=False)
            df = parse_world_aquatics_water_polo_rankings(raw)
            print(df.shape)
    """
    rows = [
        {
            **match,
            "rank": team.get("rank"),
            "country_code": team.get("countryCode"),
            "total_points": team.get("points"),
        }
        for team in nodes(raw, "items")
        for match in nodes(team, "details") or [{}]
    ]
    return table(rows, WATER_POLO_RANKINGS, return_as_pandas)


def parse_world_aquatics_swimming_records(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per record that stands; a new one has a row of its own beside the record it beats.

    Args:
        raw: The ``records/SW`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SWIMMING_RECORDS` columns.

    Example:
        Quick start::

            from sportsdataverse.aquatics import world_aquatics_swimming_records
            from sportsdataverse.aquatics.world_aquatics_parsers import parse_world_aquatics_swimming_records

            df = parse_world_aquatics_swimming_records(world_aquatics_swimming_records(gender="F", return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, "pool": _POOLS.get(row.get("pool", -1))} for row in nodes(raw, "records")]
    return table(rows, SWIMMING_RECORDS, return_as_pandas)
