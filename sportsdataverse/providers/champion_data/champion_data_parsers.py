"""Parsers for the Champion Data match centre files (``champion_data_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import FLOAT, INT, STR, UTC, at, nodes, table, without
from sportsdataverse.dl_utils import underscore

__all__ = [
    "parse_champion_data_competitions",
    "parse_champion_data_fixture",
    "parse_champion_data_player_stats",
    "parse_champion_data_score_flow",
]

COMPETITIONS = {
    "competition_id": ("id", INT),
    "competition_name": ("name", STR),
    "season": INT,
    "rounds": INT,
    "regulation_periods": ("regulationPeriods", INT),
    "regulation_period_seconds": ("regulationPeriodLength", INT),
    "extra_time_period_seconds": ("extraTimePeriodLength", INT),
}

FIXTURE = {
    "match_id": ("matchId", INT),
    "round": ("roundNumber", INT),
    "match_number": ("matchNumber", INT),
    "match_type": ("matchType", STR),
    "final_code": ("finalCode", STR),
    "status": ("matchStatus", STR),
    "start_time": ("utcStartTime", UTC),
    "periods_completed": ("periodCompleted", INT),
    "home_squad_id": ("homeSquadId", INT),
    "home_squad_name": ("homeSquadName", STR),
    "home_squad_code": ("homeSquadCode", STR),
    "home_score": ("homeSquadScore", INT),
    "away_squad_id": ("awaySquadId", INT),
    "away_squad_name": ("awaySquadName", STR),
    "away_squad_code": ("awaySquadCode", STR),
    "away_score": ("awaySquadScore", INT),
    "venue_id": ("venueId", INT),
    "venue_name": ("venueName", STR),
}

PLAYER_STATS = {
    "match_id": INT,
    "squad_id": ("squadId", INT),
    "squad_name": STR,
    "player_id": ("playerId", INT),
    "player_name": STR,
    "jersey": ("jumperNumber", INT),
    "position": (without("position", "-"), STR),
    "period": INT,
    "stat": STR,
    "value": FLOAT,
}

SCORE_FLOW = {
    "match_id": INT,
    "score_number": INT,
    "period": INT,
    "period_seconds": ("periodSeconds", INT),
    "squad_id": ("squadId", INT),
    "player_id": ("playerId", INT),
    "score_type": ("scoreName", STR),
    "points": ("scorepoints", INT),
}

#: Keys of a player's statistics row that say who or when, not how many.
_NOT_STATS = {
    "squadId",
    "playerId",
    "jumperNumber",
    "period",
    "position",
    "startingPositionCode",
    "currentPositionCode",
}


def _stat_rows(player: dict[str, Any]) -> list[dict[str, Any]]:
    head = {"position": player.get("startingPositionCode") or player.get("position")}
    return [
        {**player, **head, "stat": underscore(name), "value": value}
        for name, value in player.items()
        if name not in _NOT_STATS and not isinstance(value, (dict, list, str))
    ]


def parse_champion_data_competitions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per competition and season Champion Data publishes, netball and rugby league.

    Args:
        raw: ``competitions.json``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`COMPETITIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.champion_data import champion_data_competitions
            from sportsdataverse.providers.champion_data.champion_data_parsers import parse_champion_data_competitions

            df = parse_champion_data_competitions(champion_data_competitions(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "competitionDetails.competition"), COMPETITIONS, return_as_pandas)


def parse_champion_data_fixture(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match of a competition.

    Args:
        raw: A competition's ``fixture.json``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FIXTURE` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.champion_data import champion_data_fixture
            from sportsdataverse.providers.champion_data.champion_data_parsers import parse_champion_data_fixture

            df = parse_champion_data_fixture(champion_data_fixture(competition_id=12949, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "fixture.match"), FIXTURE, return_as_pandas)


def parse_champion_data_player_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per statistic per player: the match total (``period`` null) and each period.

    Netball and rugby league record different statistics, so each is a row.

    Args:
        raw: A match file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PLAYER_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.champion_data import champion_data_player_stats
            from sportsdataverse.providers.champion_data.champion_data_parsers import parse_champion_data_player_stats

            raw = champion_data_player_stats(competition_id=12949, match_id=129490101, return_parsed=False)
            df = parse_champion_data_player_stats(raw)
            print(df.shape)
    """
    match = at(raw, "matchStats")
    names = {p.get("playerId"): p.get("displayName") for p in nodes(match, "playerInfo.player")}
    squads = {t.get("squadId"): t.get("squadName") for t in nodes(match, "teamInfo.team")}
    positions = {
        p.get("playerId"): p.get("startingPositionCode") or p.get("position")
        for p in nodes(match, "playerStats.player")
    }
    rows = [
        {
            **row,
            "match_id": at(match, "matchInfo.matchId"),
            "player_name": names.get(row.get("playerId")),
            "squad_name": squads.get(row.get("squadId")),
            "position": positions.get(row.get("playerId")),
        }
        for path in ("playerStats.player", "playerPeriodStats.player")
        for player in nodes(match, path)
        for row in _stat_rows(player)
    ]
    return table(rows, PLAYER_STATS, return_as_pandas)


def parse_champion_data_score_flow(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per score of a match, in order.

    Args:
        raw: A match file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCORE_FLOW` columns.

    Example:
        Quick start::

            from sportsdataverse.providers.champion_data import champion_data_score_flow
            from sportsdataverse.providers.champion_data.champion_data_parsers import parse_champion_data_score_flow

            raw = champion_data_score_flow(competition_id=12949, match_id=129490101, return_parsed=False)
            df = parse_champion_data_score_flow(raw)
            print(df.shape)
    """
    match = at(raw, "matchStats")
    rows = [
        {**score, "match_id": at(match, "matchInfo.matchId"), "score_number": i}
        for i, score in enumerate(nodes(match, "scoreFlow.score"), 1)
    ]
    return table(rows, SCORE_FLOW, return_as_pandas)
