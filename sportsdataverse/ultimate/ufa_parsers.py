"""Parsers for the Ultimate Frisbee Association's stats API (``ufa_*``): teams, players, games, events, statistics."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, STR, STRS, UTC, nodes, request_of, table

__all__ = [
    "parse_ufa_game_events",
    "parse_ufa_games",
    "parse_ufa_player_game_stats",
    "parse_ufa_player_stats",
    "parse_ufa_players",
    "parse_ufa_teams",
]

#: What each ``type`` of a game event means (docs.ufastats.com/events), from the side of the team recording it.
EVENT_TYPES = {
    1: "Start of a defensive point",
    2: "Start of an offensive point",
    3: "Timeout during a point, recording team",
    4: "Timeout between points, recording team",
    5: "Timeout during a point, opponent",
    6: "Timeout between points, opponent",
    7: "Pull in bounds",
    8: "Pull out of bounds",
    9: "Offsides, recording team",
    10: "Offsides, opponent",
    11: "Block",
    12: "Callahan caught",
    13: "Throwaway by the opponent",
    14: "Stall on the opponent",
    15: "Score by the opponent",
    16: "Penalty on the recording team",
    17: "Penalty on the opponent",
    18: "Pass",
    19: "Goal",
    20: "Drop",
    21: "Dropped pull",
    22: "Throwaway",
    23: "Callahan thrown",
    24: "Stall",
    25: "Injury",
    26: "Player misconduct foul",
    27: "Player ejected",
    28: "End of the first quarter",
    29: "Halftime",
    30: "End of the third quarter",
    31: "End of regulation",
    32: "End of the first overtime",
    33: "End of the second overtime",
    34: "Delayed",
    35: "Postponed",
}

TEAMS = {
    "team_id": ("teamID", STR),
    "season": ("year", INT),
    "city": STR,
    "name": STR,
    "full_name": ("fullName", STR),
    "abbreviation": ("abbrev", STR),
    "division_id": ("division.divisionID", STR),
    "division": ("division.name", STR),
    "wins": INT,
    "losses": INT,
    "ties": INT,
    "standing": INT,
}

PLAYERS = {
    "player_id": ("playerID", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "season": ("team.year", INT),
    "team_id": ("team.teamID", STR),
    "jersey_number": ("team.jerseyNumber", STR),
    "active": ("team.active", BOOL),
}

GAMES = {
    "game_id": ("gameID", STR),
    "week": STR,
    "status": STR,
    "start_time": ("startTimestamp", UTC),
    "timezone": ("startTimezone", STR),
    "home_team_id": ("homeTeamID", STR),
    "home_score": ("homeScore", INT),
    "away_team_id": ("awayTeamID", STR),
    "away_score": ("awayScore", INT),
    "location": STR,
    "streaming_url": ("streamingURL", STR),
    "updated_at": ("updateTimestamp", UTC),
}

EVENTS = {
    "game_id": ("gameID", STR),
    "recorded_by": STR,
    "sequence": INT,
    "event_type_id": ("type", INT),
    "event_type": (lambda row: EVENT_TYPES.get(row.get("type")), STR),
    "timestamp": (lambda row: None if row.get("timestamp") is None else row["timestamp"] * 1000, UTC),
    "period_seconds": ("time", INT),
    "line": STRS,
    "thrower_id": ("thrower", STR),
    "thrower_x": ("throwerX", FLOAT),
    "thrower_y": ("throwerY", FLOAT),
    "receiver_id": ("receiver", STR),
    "receiver_x": ("receiverX", FLOAT),
    "receiver_y": ("receiverY", FLOAT),
    "turnover_x": ("turnoverX", FLOAT),
    "turnover_y": ("turnoverY", FLOAT),
    "defender_id": ("defender", STR),
    "puller_id": ("puller", STR),
    "pull_x": ("pullX", FLOAT),
    "pull_y": ("pullY", FLOAT),
    "pull_milliseconds": ("pullMs", INT),
    "penalized_player_id": ("player", STR),
}

_STATS = {
    "assists": INT,
    "goals": INT,
    "hockey_assists": ("hockeyAssists", INT),
    "completions": INT,
    "throw_attempts": ("throwAttempts", INT),
    "throwaways": INT,
    "stalls": INT,
    "callahans_thrown": ("callahansThrown", INT),
    "yards_received": ("yardsReceived", INT),
    "yards_thrown": ("yardsThrown", INT),
    "hucks_attempted": ("hucksAttempted", INT),
    "hucks_completed": ("hucksCompleted", INT),
    "catches": INT,
    "drops": INT,
    "blocks": INT,
    "callahans": INT,
    "pulls": INT,
    "out_of_bounds_pulls": ("obPulls", INT),
    "recorded_pulls": ("recordedPulls", INT),
    "recorded_pulls_hangtime": ("recordedPullsHangtime", INT),
    "o_points_played": ("oPointsPlayed", INT),
    "o_points_scored": ("oPointsScored", INT),
    "d_points_played": ("dPointsPlayed", INT),
    "d_points_scored": ("dPointsScored", INT),
    "seconds_played": ("secondsPlayed", INT),
    "o_opportunities": ("oOpportunities", INT),
    "o_opportunity_scores": ("oOpportunityScores", INT),
    "d_opportunities": ("dOpportunities", INT),
    "d_opportunity_stops": ("dOpportunityStops", INT),
}
_WHO = {
    "player_id": ("player.playerID", STR),
    "first_name": ("player.firstName", STR),
    "last_name": ("player.lastName", STR),
}
PLAYER_GAME_STATS = {
    "game_id": ("gameID", STR),
    "team_id": ("teamID", STR),
    **_WHO,
    "jersey_number": ("jerseyNumber", STR),
    **_STATS,
}
PLAYER_STATS = {"season": ("year", INT), **_WHO, **_STATS}


def parse_ufa_teams(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team per season.

    Args:
        raw: The ``teams`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAMS` columns.

    Example:
        Quick start::

            from sportsdataverse.ultimate import ufa_teams
            from sportsdataverse.ultimate.ufa_parsers import parse_ufa_teams

            df = parse_ufa_teams(ufa_teams(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), TEAMS, return_as_pandas)


def parse_ufa_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player per team per season.

    Args:
        raw: The ``players`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYERS` columns.

    Example:
        Quick start::

            from sportsdataverse.ultimate import ufa_players
            from sportsdataverse.ultimate.ufa_parsers import parse_ufa_players

            df = parse_ufa_players(ufa_players(season=2026, team_id="spiders", return_parsed=False))
            print(df.shape)
    """
    rows = [{**player, "team": team} for player in nodes(raw, "data") for team in nodes(player, "teams")]
    return table(rows, PLAYERS, return_as_pandas)


def parse_ufa_games(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per game.

    Args:
        raw: The ``games`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`GAMES` columns.

    Example:
        Quick start::

            from sportsdataverse.ultimate import ufa_games
            from sportsdataverse.ultimate.ufa_parsers import parse_ufa_games

            df = parse_ufa_games(ufa_games(date="2026-08", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), GAMES, return_as_pandas)


def parse_ufa_game_events(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per event per recording team. Both teams record the game, so most events are here from each side.

    Args:
        raw: The ``gameEvents`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.ultimate import ufa_game_events
            from sportsdataverse.ultimate.ufa_parsers import parse_ufa_game_events

            df = parse_ufa_game_events(ufa_game_events(game_id="2026-08-28-MIN-OAK", return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**event, **request_of(raw), "recorded_by": side, "sequence": number}
        for side in ("home", "away")
        for number, event in enumerate(nodes(raw, f"data.{side}Events"), start=1)
    ]
    return table(rows, EVENTS, return_as_pandas)


def parse_ufa_player_game_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player in a game.

    Args:
        raw: The ``playerGameStats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_GAME_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.ultimate import ufa_player_game_stats
            from sportsdataverse.ultimate.ufa_parsers import parse_ufa_player_game_stats

            df = parse_ufa_player_game_stats(ufa_player_game_stats(game_id="2026-08-28-MIN-OAK", return_parsed=False))
            print(df.shape)
    """
    return table([{**row, **request_of(raw)} for row in nodes(raw, "data")], PLAYER_GAME_STATS, return_as_pandas)


def parse_ufa_player_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player per season.

    Args:
        raw: The ``playerStats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.ultimate import ufa_player_stats
            from sportsdataverse.ultimate.ufa_parsers import parse_ufa_player_stats

            df = parse_ufa_player_stats(ufa_player_stats(player_id="bjagt", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "data"), PLAYER_STATS, return_as_pandas)
