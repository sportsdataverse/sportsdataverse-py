"""Parsers for the DP World Tour's site pages (``dpworld_*``)."""

from __future__ import annotations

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
    UTC,
    at,
    nodes,
    request_of,
    table,
    without,
)

__all__ = [
    "parse_dpworld_players",
    "parse_dpworld_rankings",
    "parse_dpworld_recent_winners",
    "parse_dpworld_schedule",
]

SCHEDULE = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "event_id": ("EventId", INT),
    "event": ("EventName", STR),
    "swing": ("_swing", STR),
    "start_date": ("StartDate", DATE),
    "end_date": ("EndDate", DATE),
    "first_tee_time": ("StartTime", UTC),
    "country": ("CountryCode", STR),
    "courses": (lambda e: [c.get("Name") for c in nodes(e, "Courses")], STRS),
    "location": (lambda e: next((c.get("Location") for c in nodes(e, "Courses")), None), STR),
    "purse": ("PrizeMoney", INT),
    "purse_currency": ("PrizeCurrencyCode", STR),
    "counts_for_ranking": ("IsRanking", BOOL),
    "points": ("Points", FLOAT),
    "ryder_cup_points": ("RyderCupPoints", FLOAT),
    "completed": ("_completed", BOOL),
    "winner_id": ("PlayerId", INT),
    "winner_first_name": ("FirstName", STR),
    "winner_last_name": ("LastName", STR),
}

RANKINGS = {
    "tour": ("_tour", STR),
    "season": ("_season", INT),
    "ranking_id": ("Group", INT),
    "ranking": ("_ranking.Name", STR),
    "season_long": ("_ranking.MainGroup", BOOL),
    "rank": (without("CurrentRank", 0), INT),
    "display_rank": ("CurrentRankDesc", STR),
    "rank_change": ("RankMoved", INT),
    "player_id": ("_player.PlayerId", INT),
    "first_name": ("_player.FirstName", STR),
    "last_name": ("_player.LastName", STR),
    "country": ("_player.CountryCode", STR),
    "birth_date": ("_player.DateOfBirth", DATE),
    "points": ("CurrentPoints", FLOAT),
    "events_played": ("EventsPlayed", INT),
    "wins": ("EventWins", INT),
    "seconds": ("PlacedSecond", INT),
    "thirds": ("PlacedThird", INT),
    "fourth_to_tenth": ("PlacedFourToTen", INT),
    "note": ("RankingKeyDesc", STR),
    "through_event_id": ("_event_id", INT),
    "through_event": ("_event", STR),
}

PLAYERS = {
    "tour": ("_tour", STR),
    "player_id": ("PlayerId", INT),
    "first_name": ("FirstName", STR),
    "last_name": ("LastName", STR),
    "country": ("CountryCode", STR),
    "rank": (without("CurrentRank", 0), INT),
    "points": ("CurrentPoints", FLOAT),
    "events_played": ("EventsPlayed", INT),
    "wins": ("EventWins", INT),
    "career_wins": ("CareerWins", INT),
    "world_rank": (without("WorldRanking", 0), INT),
    "seasons": (lambda p: sorted(set(p.get("SeasonsPlayed") or [])), INTS),
}

RECENT_WINNERS = {
    "tour": ("_tour", STR),
    "order": ("SortOrder", INT),
    "player_id": ("PlayerId", INT),
    "first_name": ("FirstName", STR),
    "last_name": ("LastName", STR),
    "country": ("CountryCode", STR),
    "rank": (without("Rank", 0), INT),
    "world_rank": (without("WorldRanking", 0), INT),
    "career_wins": ("CareerWins", INT),
}


def _tour(raw: Any) -> dict[str, Any]:
    return {"_tour": request_of(raw).get("tour")}


def parse_dpworld_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event of the season (``dpworld_schedule``).

    Args:
        raw: What ``dpworld_schedule()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import dpworld_schedule
            from sportsdataverse.golf.dpworld_parsers import parse_dpworld_schedule

            df = parse_dpworld_schedule(dpworld_schedule(return_parsed=False))
            print(df.shape)
    """
    schedule = at(raw, "scheduleData.scheduleData")
    shared = {**_tour(raw), "_season": at(schedule, "Season")}
    # The main tour's groups are its swings; the other tours' are months.
    by_swing = at(schedule, "IsGroupSchedule") is True
    rows = [
        {**event, **shared, "_completed": part == "completed", "_swing": group.get("Name") if by_swing else None}
        for part in ("completed", "upcoming")
        for group in nodes(schedule, part)
        for event in nodes(group, "Events")
    ]
    return table(rows, SCHEDULE, return_as_pandas)


def parse_dpworld_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player and ranking (``dpworld_rankings``).

    Args:
        raw: What ``dpworld_rankings()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import dpworld_rankings
            from sportsdataverse.golf.dpworld_parsers import parse_dpworld_rankings

            df = parse_dpworld_rankings(dpworld_rankings(return_parsed=False))
            print(df.shape)
    """
    ranking = at(raw, "initialRankingData")
    names = {g.get("Group"): g for g in nodes(ranking, "Groups")}
    shared = {
        **_tour(raw),
        "_season": at(ranking, "Season"),
        "_event_id": at(ranking, "LastEventId"),
        "_event": at(ranking, "LastEventName"),
    }
    rows = [
        {**place, **shared, "_player": player, "_ranking": names.get(place.get("Group"))}
        for player in nodes(ranking, "Players")
        for place in nodes(player, "RankingGroups")
    ]
    return table(rows, RANKINGS, return_as_pandas)


def parse_dpworld_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per listed player (``dpworld_players``).

    Args:
        raw: What ``dpworld_players()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import dpworld_players
            from sportsdataverse.golf.dpworld_parsers import parse_dpworld_players

            df = parse_dpworld_players(dpworld_players(return_parsed=False))
            print(df.shape)
    """
    rows = [{**p, **_tour(raw)} for p in nodes(raw, "initialPlayerListingData.data.playerFilterList")]
    return table(rows, PLAYERS, return_as_pandas)


def parse_dpworld_recent_winners(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per recent winner, the latest first (``dpworld_recent_winners``).

    Args:
        raw: What ``dpworld_recent_winners()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.golf import dpworld_recent_winners
            from sportsdataverse.golf.dpworld_parsers import parse_dpworld_recent_winners

            df = parse_dpworld_recent_winners(dpworld_recent_winners(return_parsed=False))
            print(df.shape)
    """
    rows = [{**p, **_tour(raw)} for p in nodes(raw, "initialRecentWinnersData.data")]
    return table(rows, RECENT_WINNERS, return_as_pandas)
