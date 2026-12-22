"""Parsers for the World Amateur Golf Ranking (``wagr_*``). Ranking data: The R&A and the USGA, wagr.com."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import (
    BOOL,
    DATE,
    FLOAT,
    INT,
    INTS,
    STR,
    STRS,
    at,
    nodes,
    request_of,
    table,
    without,
)

__all__ = [
    "parse_wagr_countries",
    "parse_wagr_event",
    "parse_wagr_event_results",
    "parse_wagr_event_types",
    "parse_wagr_events",
    "parse_wagr_number_ones",
    "parse_wagr_player",
    "parse_wagr_player_events",
    "parse_wagr_player_ranking_history",
    "parse_wagr_rankings",
    "parse_wagr_turned_pro",
]


def _week(path: str, part: slice) -> Callable[[dict[str, Any]], str | None]:
    """The year or the week of a ranking week written ``202639``."""

    def read(row: dict[str, Any]) -> str | None:
        return str(at(row, path) or "")[part] or None

    return read


def _gender(row: dict[str, Any]) -> str | None:
    """The API's ``M`` or ``F``, in the words the ``gender`` argument takes."""
    return {"M": "men", "F": "women"}.get(str(row.get("gender")))


_YEAR, _WEEK = slice(0, 4), slice(4, 6)


def _slash(index: int) -> Callable[[dict[str, Any]], str | None]:
    """The week (0) or the year (1) of a ranking week written ``45/2026``."""

    def read(row: dict[str, Any]) -> str | None:
        return [*str(row.get("weekYear") or "").split("/"), ""][index] or None

    return read


EVENT_TYPES = {"event_type_id": ("id", INT), "event_type": ("category", STR)}

COUNTRIES = {
    "country_id": ("countryId", INT),
    "country": ("countryName", STR),
    "region_id": ("regionId", INT),
    "region": ("regionName", STR),
}

RANKINGS = {
    "gender": ("_gender", STR),
    "rank": ("rankThisWeek", INT),
    "previous_rank": (without("rankLastWeek", 0), INT),
    "player_id": ("playerId", INT),
    "player": ("playerFullName", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "country": ("nationality", STR),
    "points_average": ("pointsAverage", FLOAT),
    "divisor": FLOAT,
}

EVENTS = {
    "gender": ("_gender", STR),
    "event_id": ("eventId", INT),
    "event": ("eventName", STR),
    "event_type": ("eventType", STR),
    "start_date": ("eventStartDate", DATE),
    "end_date": ("eventEndDate", DATE),
    "country": STR,
    "courses": (lambda e: e.get("courses") or [], STRS),
    "power": FLOAT,
    "winner_ids": (lambda e: [w.get("playerId") for w in nodes(e, "winners")], INTS),
    "winners": (
        lambda e: [f"{w.get('firstName') or ''} {w.get('lastName') or ''}".strip() for w in nodes(e, "winners")],
        STRS,
    ),
}

_EVENT = {
    "event_id": ("_event_id", INT),
    "event": ("_event.eventName", STR),
}

EVENT = {
    **_EVENT,
    "event_type": ("eventType", STR),
    "gender": (_gender, STR),
    "format": STR,
    "start_date": ("eventStartDate", DATE),
    "end_date": ("eventEndDate", DATE),
    "ranking_year": (_week("wagrWeek", _YEAR), INT),
    "ranking_week": (_week("wagrWeek", _WEEK), INT),
    "country": STR,
    "region": STR,
    "city": STR,
    "organizer": ("organiserName", STR),
    "power": FLOAT,
    "stroke_play_rounds": ("strokeplayRounds", INT),
    "match_play_rounds": ("matchplayRounds", INT),
}

EVENT_RESULTS = {
    **_EVENT,
    "start_date": ("_event.eventStartDate", DATE),
    "finish_position": ("finishPosition", STR),
    "player_id": ("playerId", INT),
    "player": ("playerName", STR),
    "country": ("nationality", STR),
    "total_score": (without("totalScore", "0"), INT),
    "round_scores": (lambda r: [s.get("score") for s in nodes(r, "roundByRoundScores")], INTS),
    "ranking_points": ("points", FLOAT),
}

PLAYER = {
    "player_id": ("playerId", INT),
    "player": ("name", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "gender": (_gender, STR),
    "country": ("countryName", STR),
    "hometown": STR,
    "school": STR,
    "graduation_year": (without("graduationYear", 0), INT),
    "professional": ("isPro", BOOL),
    "rank": (without("position", 0), INT),
    "best_rank": (without("playerStatisticsInfo.bestRanking", 0), INT),
    "points_average": ("pointsAverage", FLOAT),
    "divisor": FLOAT,
    "counting_events": ("playerStatisticsInfo.countingEvents", INT),
    "wins": ("playerStatisticsInfo.wins", INT),
    "top_tens": ("playerStatisticsInfo.top10Finishes", INT),
}

PLAYER_EVENTS = {
    "player_id": ("_player_id", INT),
    "event_id": ("eventId", INT),
    "event": ("eventName", STR),
    "event_type": ("type", STR),
    "format": STR,
    "country": STR,
    "ranking_year": (_slash(1), INT),
    "ranking_week": (_slash(0), INT),
    "finish_position": ("finishPosition", STR),
    "power": FLOAT,
    "ranking_points": ("points", FLOAT),
    "divisor": ("divisors", FLOAT),
}

RANKING_HISTORY = {
    "player_id": ("playerId", INT),
    "player": ("fullName", STR),
    "ranking_year": (_week("week", _YEAR), INT),
    "ranking_week": (_week("week", _WEEK), INT),
    "rank": INT,
    "event_id": ("eventId", INT),
    "event": ("eventName", STR),
    "finish_position": ("finishPosition", STR),
    "ranking_points": ("points", FLOAT),
}

NUMBER_ONES = {
    "gender": ("_gender", STR),
    "player_id": ("playerId", INT),
    "player": ("name", STR),
    "country": ("nationality", STR),
    "weeks_at_number_one": ("weeksAtNumberOne", INT),
    "current_number_one": ("isCurrentNumberOne", BOOL),
    "first_ranked_year": (_week("wagrWeekFirstRanked", _YEAR), INT),
    "first_ranked_week": (_week("wagrWeekFirstRanked", _WEEK), INT),
    "turned_pro_year": (_week("wagrWeekTurnedPro", _YEAR), INT),
    "turned_pro_week": (_week("wagrWeekTurnedPro", _WEEK), INT),
}

TURNED_PRO = {
    "gender": ("_gender", STR),
    "player_id": ("playerId", INT),
    "player": ("fullName", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "country": ("nationality", STR),
    "best_rank": (without("bestPosition", 0), INT),
    "turned_pro_date": ("dateTurnedPro", DATE),
    "first_ranked_year": (_week("wagrWeekFirstRanked", _YEAR), INT),
    "first_ranked_week": (_week("wagrWeekFirstRanked", _WEEK), INT),
}


def _with_gender(raw: Any, path: str) -> list[dict[str, Any]]:
    gender = request_of(raw).get("gender")
    return [{**row, "_gender": gender} for row in nodes(raw, path)]


def _of_event(raw: Any, path: str) -> list[dict[str, Any]]:
    event = at(raw, "eventDetailsData.eventDetails")
    event_id = request_of(raw).get("event_id")
    return [{**row, "_event": event, "_event_id": event_id} for row in nodes(raw, path)]


def parse_wagr_event_types(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per type of event: its id and name."""
    return table(nodes(raw), EVENT_TYPES, return_as_pandas)


def parse_wagr_countries(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per country, with its region."""
    return table(nodes(raw), COUNTRIES, return_as_pandas)


def parse_wagr_rankings(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranked player: rank, last week's rank and points average."""
    return table(_with_gender(raw, "rankingLandingModels"), RANKINGS, return_as_pandas)


def parse_wagr_events(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event: dates, type, courses, field strength and winners."""
    return table(_with_gender(raw, "events"), EVENTS, return_as_pandas)


def parse_wagr_event(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: an event's dates, format, organizer and field strength."""
    return table(_of_event(raw, "eventDetailsData.eventDetails"), EVENT, return_as_pandas)


def parse_wagr_event_results(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player: finish, score by round and ranking points."""
    return table(_of_event(raw, "eventResultsData.eventResults.results"), EVENT_RESULTS, return_as_pandas)


def parse_wagr_player(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: a player's rank, best rank, points average, wins and school."""
    rows = [raw] if isinstance(raw, dict) and raw.get("playerId") else []
    return table(rows, PLAYER, return_as_pandas)


def parse_wagr_player_events(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event a player played: finish, field strength and ranking points."""
    player_id = request_of(raw).get("profileId")
    rows = [{**row, "_player_id": player_id} for row in nodes(raw, "playerProfileEvents")]
    return table(rows, PLAYER_EVENTS, return_as_pandas)


def parse_wagr_player_ranking_history(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranking week: the player's rank, and the event played that week."""
    return table(nodes(raw), RANKING_HISTORY, return_as_pandas)


def parse_wagr_number_ones(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player who has been ranked first: weeks at number one."""
    return table(_with_gender(raw, "playerList"), NUMBER_ONES, return_as_pandas)


def parse_wagr_turned_pro(raw: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranked amateur who turned professional, latest first."""
    return table(_with_gender(raw, "playersList"), TURNED_PRO, return_as_pandas)
