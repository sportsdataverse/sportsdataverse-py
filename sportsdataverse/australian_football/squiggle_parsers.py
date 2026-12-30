"""Parsers for the Squiggle API (``squiggle_*``): AFL games, tips and model ratings."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, FLOAT, INT, LOCAL, STR, UTC, nodes, request_of, table, without

__all__ = [
    "parse_squiggle_games",
    "parse_squiggle_power_rankings",
    "parse_squiggle_projected_ladder",
    "parse_squiggle_sources",
    "parse_squiggle_standings",
    "parse_squiggle_teams",
    "parse_squiggle_tips",
]


def _instant(game: dict[str, Any]) -> Any:
    """The first bounce, which the API gives in epoch seconds."""
    seconds = game.get("unixtime")
    return seconds * 1000 if isinstance(seconds, int) else None


TEAMS = {
    "team_id": ("id", INT),
    "team_name": ("name", STR),
    "abbreviation": ("abbrev", STR),
    "debut_year": ("debut", INT),
    "retirement_year": (without("retirement", 9999), INT),
}

GAMES = {
    "game_id": ("id", INT),
    "season": ("year", INT),
    "round": INT,
    "round_name": ("roundname", STR),
    "start_time": (_instant, UTC),
    "local_start_time": ("localtime", LOCAL),
    "venue": STR,
    "home_team_id": ("hteamid", INT),
    "home_team": ("hteam", STR),
    "home_goals": ("hgoals", INT),
    "home_behinds": ("hbehinds", INT),
    "home_score": ("hscore", INT),
    "away_team_id": ("ateamid", INT),
    "away_team": ("ateam", STR),
    "away_goals": ("agoals", INT),
    "away_behinds": ("abehinds", INT),
    "away_score": ("ascore", INT),
    "winner": STR,
    "winner_team_id": ("winnerteamid", INT),
    "percent_complete": ("complete", INT),
    "clock": ("timestr", STR),
    "is_final": INT,
    "is_grand_final": BOOL,
}

SOURCES = {"source_id": ("id", INT), "source": ("name", STR), "url": STR}

TIPS = {
    "source_id": ("sourceid", INT),
    "source": STR,
    "season": ("year", INT),
    "round": INT,
    "game_id": ("gameid", INT),
    "date": LOCAL,
    "home_team_id": ("hteamid", INT),
    "home_team": ("hteam", STR),
    "away_team_id": ("ateamid", INT),
    "away_team": ("ateam", STR),
    "tip_team_id": ("tipteamid", INT),
    "tip": STR,
    "confidence": FLOAT,
    "margin": FLOAT,
    "home_confidence": ("hconfidence", FLOAT),
    "home_margin": ("hmargin", FLOAT),
    "correct": BOOL,
    "margin_error": ("err", FLOAT),
    "bits": FLOAT,
}

STANDINGS = {
    "season": ("year", INT),
    "round": INT,
    "rank": INT,
    "team_id": ("id", INT),
    "team": ("name", STR),
    "played": INT,
    "wins": INT,
    "losses": INT,
    "draws": INT,
    "points": ("pts", INT),
    "percentage": FLOAT,
    "points_for": ("for", INT),
    "points_against": ("against", INT),
    "goals_for": INT,
    "behinds_for": INT,
    "goals_against": INT,
    "behinds_against": INT,
}

PROJECTED_LADDER = {
    "source_id": ("sourceid", INT),
    "source": STR,
    "season": ("year", INT),
    "round": INT,
    "rank": INT,
    "team_id": ("teamid", INT),
    "team": STR,
    "mean_rank": FLOAT,
    "wins": FLOAT,
    "percentage": FLOAT,
}

POWER = {
    "source_id": ("sourceid", INT),
    "source": STR,
    "season": ("year", INT),
    "round": INT,
    "rank": INT,
    "team_id": ("teamid", INT),
    "team": STR,
    "power": FLOAT,
}


def parse_squiggle_teams(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per AFL club, past clubs included.

    Args:
        raw: The ``teams`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TEAMS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_teams
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_teams

            df = parse_squiggle_teams(squiggle_teams(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "teams"), TEAMS, return_as_pandas)


def parse_squiggle_games(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per AFL game.

    Args:
        raw: The ``games`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`GAMES` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_games
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_games

            df = parse_squiggle_games(squiggle_games(round=1, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "games"), GAMES, return_as_pandas)


def parse_squiggle_sources(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per model whose tips Squiggle collects.

    Args:
        raw: The ``sources`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SOURCES` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_sources
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_sources

            df = parse_squiggle_sources(squiggle_sources(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "sources"), SOURCES, return_as_pandas)


def parse_squiggle_tips(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per model per game: its pick, win probability and margin.

    Args:
        raw: The ``tips`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TIPS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_tips
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_tips

            df = parse_squiggle_tips(squiggle_tips(round=1, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "tips"), TIPS, return_as_pandas)


def parse_squiggle_standings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club on the ladder after a round.

    Args:
        raw: The ``standings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STANDINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_standings
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_standings

            df = parse_squiggle_standings(squiggle_standings(round=3, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table([{**request_of(raw), **row} for row in nodes(raw, "standings")], STANDINGS, return_as_pandas)


def parse_squiggle_projected_ladder(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club per model: the ladder each model projects.

    Args:
        raw: The ``ladder`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PROJECTED_LADDER` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_projected_ladder
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_projected_ladder

            df = parse_squiggle_projected_ladder(squiggle_projected_ladder(round=3, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "ladder"), PROJECTED_LADDER, return_as_pandas)


def parse_squiggle_power_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per club per model: the rating each model gives.

    Args:
        raw: The ``power`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`POWER` columns.

    Example:
        Quick start::

            from sportsdataverse.australian_football import squiggle_power_rankings
            from sportsdataverse.australian_football.squiggle_parsers import parse_squiggle_power_rankings

            df = parse_squiggle_power_rankings(squiggle_power_rankings(round=3, season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "power"), POWER, return_as_pandas)
