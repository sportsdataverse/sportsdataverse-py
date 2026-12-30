"""Parsers for the AFL site API (``afl_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import DATE, FLOAT, INT, STR, UTC, at, nodes, table

__all__ = [
    "parse_afl_competitions",
    "parse_afl_ladder",
    "parse_afl_matches",
    "parse_afl_rounds",
    "parse_afl_seasons",
    "parse_afl_squad",
    "parse_afl_teams",
    "parse_afl_venues",
]

COMPETITIONS = {
    "competition_id": ("id", INT),
    "code": STR,
    "competition_name": ("name", STR),
    "provider_id": ("providerId", STR),
}

SEASONS = {
    "season_id": ("id", INT),
    "season_name": ("name", STR),
    "short_name": ("shortName", STR),
    "current_round": ("currentRoundNumber", INT),
    "provider_id": ("providerId", STR),
}

ROUNDS = {
    "round_id": ("id", INT),
    "round": ("roundNumber", INT),
    "round_name": ("name", STR),
    "abbreviation": STR,
    "start_time": ("utcStartTime", UTC),
    "end_time": ("utcEndTime", UTC),
    "provider_id": ("providerId", STR),
}

LADDER = {
    "season_id": INT,
    "round": INT,
    "conference": STR,
    "position": INT,
    "team_id": ("team.id", INT),
    "team_name": ("team.name", STR),
    "team_abbreviation": ("team.abbreviation", STR),
    "played": INT,
    "wins": ("thisSeasonRecord.winLossRecord.wins", INT),
    "losses": ("thisSeasonRecord.winLossRecord.losses", INT),
    "draws": ("thisSeasonRecord.winLossRecord.draws", INT),
    "points": ("thisSeasonRecord.aggregatePoints", INT),
    "percentage": ("thisSeasonRecord.percentage", FLOAT),
    "points_for": ("pointsFor", INT),
    "points_against": ("pointsAgainst", INT),
    "highest_score": ("maxScore", INT),
    "lowest_score": ("minScore", INT),
    "average_winning_margin": ("avgWinMargin", FLOAT),
    "average_losing_margin": ("avgLossMargin", FLOAT),
    "players_used": ("playersUsed", INT),
    "quarters_won": ("quartersWon.total", INT),
    "home_wins": ("homeRecord.wins", INT),
    "home_losses": ("homeRecord.losses", INT),
    "home_draws": ("homeRecord.draws", INT),
    "interstate_wins": ("interstateRecord.wins", INT),
    "interstate_losses": ("interstateRecord.losses", INT),
    "interstate_draws": ("interstateRecord.draws", INT),
    "day_wins": ("dayRecord.wins", INT),
    "day_losses": ("dayRecord.losses", INT),
    "day_draws": ("dayRecord.draws", INT),
    "night_wins": ("nightRecord.wins", INT),
    "night_losses": ("nightRecord.losses", INT),
    "night_draws": ("nightRecord.draws", INT),
    "form": STR,
}

MATCHES = {
    "match_id": ("id", INT),
    "provider_id": ("providerId", STR),
    "season_id": ("compSeason.id", INT),
    "round": ("round.roundNumber", INT),
    "round_name": ("round.name", STR),
    "start_time": ("utcStartTime", UTC),
    "status": STR,
    "home_team_id": ("home.team.id", INT),
    "home_team_name": ("home.team.name", STR),
    "home_team_abbreviation": ("home.team.abbreviation", STR),
    "home_goals": ("home.score.goals", INT),
    "home_behinds": ("home.score.behinds", INT),
    "home_score": ("home.score.totalScore", INT),
    "away_team_id": ("away.team.id", INT),
    "away_team_name": ("away.team.name", STR),
    "away_team_abbreviation": ("away.team.abbreviation", STR),
    "away_goals": ("away.score.goals", INT),
    "away_behinds": ("away.score.behinds", INT),
    "away_score": ("away.score.totalScore", INT),
    "venue_id": ("venue.id", INT),
    "venue_name": ("venue.name", STR),
    "venue_state": ("venue.state", STR),
}

TEAMS = {
    "team_id": ("id", INT),
    "team_name": ("name", STR),
    "team_abbreviation": ("abbreviation", STR),
    "nickname": STR,
    "team_type": ("teamType", STR),
    "club_id": ("club.id", INT),
    "club_name": ("club.name", STR),
    "home_venue": ("metadata.homeVenue", STR),
    "provider_id": ("providerId", STR),
}

SQUAD = {
    "season_id": INT,
    "team_id": INT,
    "team_name": STR,
    "player_id": ("player.id", INT),
    "first_name": ("player.firstName", STR),
    "last_name": ("player.surname", STR),
    "jersey": ("jumperNumber", INT),
    "position": STR,
    "birth_date": ("player.dateOfBirth", DATE),
    "height_cm": (lambda row: at(row, "player.heightInCm") or None, INT),
    "weight_kg": (lambda row: at(row, "player.weightInKg") or None, INT),
    "recruited_from": ("player.recruitedFrom", STR),
    "debut_year": ("player.debutYear", INT),
    "draft_year": ("player.draftYear", INT),
    "draft_type": ("player.draftType", STR),
    "draft_position": ("player.draftPosition", INT),
    "provider_id": ("player.providerId", STR),
}

VENUES = {
    "venue_id": ("id", INT),
    "venue_name": ("name", STR),
    "abbreviation": STR,
    "location": STR,
    "state": STR,
    "timezone": STR,
    "land_owner": ("landOwner", STR),
    "provider_id": ("providerId", STR),
}


def parse_afl_competitions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per competition the AFL runs.

    Args:
        raw: The ``competitions`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`COMPETITIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_competitions
            from sportsdataverse.australian_football.afl_parsers import parse_afl_competitions

            df = parse_afl_competitions(afl_competitions(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "competitions"), COMPETITIONS, return_as_pandas)


def parse_afl_seasons(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per season of a competition, newest first.

    Args:
        raw: The ``compseasons`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SEASONS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_seasons
            from sportsdataverse.australian_football.afl_parsers import parse_afl_seasons

            df = parse_afl_seasons(afl_seasons(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "compSeasons"), SEASONS, return_as_pandas)


def parse_afl_rounds(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per round of a season.

    Args:
        raw: The ``rounds`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`ROUNDS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_rounds
            from sportsdataverse.australian_football.afl_parsers import parse_afl_rounds

            df = parse_afl_rounds(afl_rounds(comp_season_id=85, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "rounds"), ROUNDS, return_as_pandas)


def parse_afl_ladder(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club on the ladder.

    Args:
        raw: The ``ladders`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`LADDER` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_ladder
            from sportsdataverse.australian_football.afl_parsers import parse_afl_ladder

            df = parse_afl_ladder(afl_ladder(comp_season_id=85, return_parsed=False))
            print(df.shape)
    """
    head = {"season_id": at(raw, "compSeason.id"), "round": at(raw, "round.roundNumber")}
    rows = [
        {**entry, **head, "conference": ladder.get("conference")}
        for ladder in nodes(raw, "ladders")
        for entry in nodes(ladder, "entries")
    ]
    return table(rows, LADDER, return_as_pandas)


def parse_afl_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match.

    Args:
        raw: The ``matches`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MATCHES` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_matches
            from sportsdataverse.australian_football.afl_parsers import parse_afl_matches

            df = parse_afl_matches(afl_matches(comp_season_id=85, round=1, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "matches"), MATCHES, return_as_pandas)


def parse_afl_teams(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per team of a season.

    Args:
        raw: The ``teams`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAMS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_teams
            from sportsdataverse.australian_football.afl_parsers import parse_afl_teams

            df = parse_afl_teams(afl_teams(comp_season_id=85, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "teams"), TEAMS, return_as_pandas)


def parse_afl_squad(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player on a club's list.

    Args:
        raw: The ``squads`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SQUAD` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_squad
            from sportsdataverse.australian_football.afl_parsers import parse_afl_squad

            df = parse_afl_squad(afl_squad(comp_season_id=85, team_id=1, return_parsed=False))
            print(df.shape)
    """
    head = {
        "season_id": at(raw, "squad.compSeason.id"),
        "team_id": at(raw, "squad.team.id"),
        "team_name": at(raw, "squad.team.name"),
    }
    return table([{**player, **head} for player in nodes(raw, "squad.players")], SQUAD, return_as_pandas)


def parse_afl_venues(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ground.

    Args:
        raw: The ``venues`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`VENUES` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import afl_venues
            from sportsdataverse.australian_football.afl_parsers import parse_afl_venues

            df = parse_afl_venues(afl_venues(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "venues"), VENUES, return_as_pandas)
