"""Parsers for the FIVB VIS web service (``fivb_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import DATE, INT, STR, nodes, table

__all__ = [
    "parse_fivb_beach_matches",
    "parse_fivb_beach_tournaments",
    "parse_fivb_volleyball_matches",
    "parse_fivb_volleyball_tournaments",
]


def _gender(row: dict[str, Any]) -> Any:
    genders: dict[Any, str] = {0: "men", 1: "women"}
    return genders.get(row.get("gender"), row.get("gender"))


VOLLEYBALL_TOURNAMENTS = {
    "tournament_id": ("no", INT),
    "tournament_name": ("name", STR),
    "season": INT,
    "gender": (_gender, STR),
    "start_date": ("startDate", DATE),
    "end_date": ("endDate", DATE),
    "tournament_type": ("type", INT),
}

VOLLEYBALL_MATCHES = {
    "match_id": ("no", INT),
    "tournament_id": ("noTournament", INT),
    "match_number": ("noInTournament", INT),
    "local_date": ("dateLocal", DATE),
    "local_time": ("timeLocal", STR),
    "city": STR,
    "hall": STR,
    "team_a_code": ("teamACode", STR),
    "team_a_name": ("teamAName", STR),
    "team_b_code": ("teamBCode", STR),
    "team_b_name": ("teamBName", STR),
    "team_a_sets": ("matchPointsA", INT),
    "team_b_sets": ("matchPointsB", INT),
    "team_a_set_1": ("pointsTeamASet1", INT),
    "team_b_set_1": ("pointsTeamBSet1", INT),
    "team_a_set_2": ("pointsTeamASet2", INT),
    "team_b_set_2": ("pointsTeamBSet2", INT),
    "team_a_set_3": ("pointsTeamASet3", INT),
    "team_b_set_3": ("pointsTeamBSet3", INT),
    "team_a_set_4": ("pointsTeamASet4", INT),
    "team_b_set_4": ("pointsTeamBSet4", INT),
    "team_a_set_5": ("pointsTeamASet5", INT),
    "team_b_set_5": ("pointsTeamBSet5", INT),
    "status": INT,
}

BEACH_TOURNAMENTS = {
    "tournament_id": ("no", INT),
    "code": STR,
    "tournament_name": ("name", STR),
    "season": INT,
    "gender": (_gender, STR),
    "main_draw_start": ("startDateMainDraw", DATE),
    "main_draw_end": ("endDateMainDraw", DATE),
    "country_code": ("countryCode", STR),
    "tournament_type": ("type", INT),
}

BEACH_MATCHES = {
    "match_id": ("no", INT),
    "tournament_id": ("noTournament", INT),
    "match_number": ("noInTournament", INT),
    "round_name": ("roundName", STR),
    "local_date": ("localDate", DATE),
    "local_time": ("localTime", STR),
    "court": STR,
    "team_a_name": ("teamAName", STR),
    "team_b_name": ("teamBName", STR),
    "team_a_sets": ("matchPointsA", INT),
    "team_b_sets": ("matchPointsB", INT),
    "team_a_set_1": ("pointsTeamASet1", INT),
    "team_b_set_1": ("pointsTeamBSet1", INT),
    "team_a_set_2": ("pointsTeamASet2", INT),
    "team_b_set_2": ("pointsTeamBSet2", INT),
    "team_a_set_3": ("pointsTeamASet3", INT),
    "team_b_set_3": ("pointsTeamBSet3", INT),
    "status": INT,
}


def _rows(raw: Any) -> list[dict[str, Any]]:
    return [row for response in nodes(raw, "responses") for row in nodes(response, "data")]


def parse_fivb_volleyball_tournaments(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per FIVB volleyball tournament.

    Args:
        raw: The service's JSON answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`VOLLEYBALL_TOURNAMENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import fivb_volleyball_tournaments
            from sportsdataverse.volleyball.fivb_parsers import parse_fivb_volleyball_tournaments

            df = parse_fivb_volleyball_tournaments(fivb_volleyball_tournaments(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), VOLLEYBALL_TOURNAMENTS, return_as_pandas)


def parse_fivb_volleyball_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per volleyball match, with the points of each set.

    A set that was not played is null.

    Args:
        raw: The service's JSON answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`VOLLEYBALL_MATCHES` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import fivb_volleyball_matches
            from sportsdataverse.volleyball.fivb_parsers import parse_fivb_volleyball_matches

            df = parse_fivb_volleyball_matches(fivb_volleyball_matches(tournament_id=1670, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), VOLLEYBALL_MATCHES, return_as_pandas)


def parse_fivb_beach_tournaments(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per FIVB beach volleyball tournament.

    Women's and men's events are separate tournaments.

    Args:
        raw: The service's JSON answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BEACH_TOURNAMENTS` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import fivb_beach_tournaments
            from sportsdataverse.volleyball.fivb_parsers import parse_fivb_beach_tournaments

            df = parse_fivb_beach_tournaments(fivb_beach_tournaments(season=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), BEACH_TOURNAMENTS, return_as_pandas)


def parse_fivb_beach_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per beach volleyball match, with the points of each set.

    A set that was not played is null.

    Args:
        raw: The service's JSON answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BEACH_MATCHES` columns.

    Example:
        Quick start::

            from sportsdataverse.volleyball import fivb_beach_matches
            from sportsdataverse.volleyball.fivb_parsers import parse_fivb_beach_matches

            df = parse_fivb_beach_matches(fivb_beach_matches(tournament_id=8938, return_parsed=False))
            print(df.shape)
    """
    return table(_rows(raw), BEACH_MATCHES, return_as_pandas)
