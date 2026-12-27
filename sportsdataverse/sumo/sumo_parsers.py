"""Parsers for Sumo-API (``sumo_*``): wrestlers, tournaments, banzuke, bouts and winning techniques."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import DATE, FLOAT, INT, STR, UTC, at, nodes, request_of, table, without

__all__ = [
    "parse_sumo_banzuke",
    "parse_sumo_basho",
    "parse_sumo_bouts",
    "parse_sumo_head_to_head",
    "parse_sumo_kimarite",
    "parse_sumo_measurements",
    "parse_sumo_ranks",
    "parse_sumo_rikishi",
    "parse_sumo_rikishi_stats",
    "parse_sumo_rikishis",
    "parse_sumo_shikonas",
]


def _other(row: dict[str, Any]) -> Any:
    """The side that lost, once there is a winner."""
    won = row.get("winnerId")
    return None if not won else row.get("westId") if won == row.get("eastId") else row.get("eastId")


def _winner(row: dict[str, Any]) -> Any:
    return row.get("winnerId") or None


RIKISHIS = {
    "rikishi_id": ("id", INT),
    "shikona": ("shikonaEn", STR),
    "shikona_jp": ("shikonaJp", STR),
    "current_rank": ("currentRank", STR),
    "heya": STR,
    "birth_date": ("birthDate", DATE),
    "shusshin": STR,
    "height": FLOAT,
    "weight": FLOAT,
    "debut_basho_id": ("debut", INT),
    "retired_date": ("intai", DATE),
    "sumodb_id": ("sumodbId", INT),
    "nsk_id": (without("nskId", 0), INT),
    "updated_at": ("updatedAt", UTC),
}

STATS = {
    "rikishi_id": INT,
    "division": STR,
    "basho": INT,
    "matches": INT,
    "wins": INT,
    "losses": INT,
    "absences": INT,
    "yusho": INT,
}

BOUTS = {
    "basho_id": ("bashoId", INT),
    "division": STR,
    "day": INT,
    "match_number": ("matchNo", INT),
    "east_id": ("eastId", INT),
    "east_shikona": ("eastShikona", STR),
    "east_rank": ("eastRank", STR),
    "west_id": ("westId", INT),
    "west_shikona": ("westShikona", STR),
    "west_rank": ("westRank", STR),
    "kimarite": STR,
    "winner_id": (_winner, INT),
    "winner_shikona": ("winnerEn", STR),
    "loser_id": (_other, INT),
}

BASHO = {
    "basho_id": INT,
    "start_date": DATE,
    "end_date": DATE,
    "award_type": STR,
    "award": ("type", STR),
    "rikishi_id": ("rikishiId", INT),
    "shikona": ("shikonaEn", STR),
    "shikona_jp": ("shikonaJp", STR),
}

BANZUKE = {
    "basho_id": INT,
    "division": STR,
    "side": STR,
    "rank": STR,
    "rank_value": ("rankValue", INT),
    "rikishi_id": ("rikishiID", INT),
    "shikona": ("shikonaEn", STR),
    "shikona_jp": ("shikonaJp", STR),
    "wins": INT,
    "losses": INT,
    "absences": INT,
}

KIMARITE = {
    "kimarite": STR,
    "count": INT,
    "last_basho_id": (lambda row: str(row.get("lastUsage") or "").partition("-")[0], INT),
    "last_day": (lambda row: str(row.get("lastUsage") or "").partition("-")[2], INT),
}

_CHANGE = {"basho_id": ("bashoId", INT), "rikishi_id": ("rikishiId", INT)}
MEASUREMENTS = {**_CHANGE, "height": FLOAT, "weight": FLOAT}
RANKS = {**_CHANGE, "rank": STR, "rank_value": ("rankValue", INT)}
SHIKONAS = {**_CHANGE, "shikona": ("shikonaEn", STR), "shikona_jp": ("shikonaJp", STR)}

# the output column of each of the stats answer's maps, keyed by division
_BY_DIVISION = {
    "basho": "bashoByDivision",
    "matches": "totalByDivision",
    "wins": "winsByDivision",
    "losses": "lossByDivision",
    "absences": "absenceByDivision",
    "yusho": "yushoByDivision",
}


def parse_sumo_rikishis(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per wrestler.

    Args:
        raw: The ``rikishis`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RIKISHIS` columns.
    """
    return table(nodes(raw, "records"), RIKISHIS, return_as_pandas)


def parse_sumo_rikishi(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the wrestler.

    Args:
        raw: The ``rikishi/{id}`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RIKISHIS` columns.
    """
    return table([raw] if isinstance(raw, dict) and "id" in raw else [], RIKISHIS, return_as_pandas)


def parse_sumo_rikishi_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per division the wrestler has competed in.

    Args:
        raw: The ``rikishi/{id}/stats`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`STATS` columns, in the order the divisions come in.
    """
    maps = {out: at(raw, key) for out, key in _BY_DIVISION.items()}
    by: dict[str, dict[str, Any]] = {out: found if isinstance(found, dict) else {} for out, found in maps.items()}
    rows = [
        {**request_of(raw), "division": division, **{out: found.get(division, 0) for out, found in by.items()}}
        for division in by["basho"]
    ]
    return table(rows, STATS, return_as_pandas)


def parse_sumo_bouts(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per bout, of a wrestler, a technique or a day of a tournament.

    Args:
        raw: The ``rikishi/{id}/matches``, ``kimarite/{kimarite}`` or ``torikumi`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BOUTS` columns.
    """
    return table(nodes(raw, "records") + nodes(raw, "torikumi"), BOUTS, return_as_pandas)


def parse_sumo_head_to_head(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per bout between two wrestlers.

    Args:
        raw: The ``rikishi/{id}/matches/{opponent}`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BOUTS` columns.
    """
    return table(nodes(raw, "matches"), BOUTS, return_as_pandas)


def parse_sumo_basho(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per honour of a tournament: each division's champion (yusho) and each special prize (sansho).

    Args:
        raw: The ``basho/{id}`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BASHO` columns.
    """
    rows = [
        {
            **row,
            **request_of(raw),
            "start_date": raw.get("startDate"),
            "end_date": raw.get("endDate"),
            "award_type": kind,
        }
        for kind, key in (("yusho", "yusho"), ("sansho", "specialPrizes"))
        for row in nodes(raw, key)
    ]
    return table(rows, BASHO, return_as_pandas)


def parse_sumo_banzuke(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per wrestler on a division's ranking sheet, highest rank first.

    Args:
        raw: The ``banzuke`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BANZUKE` columns.
    """
    rows = [{**row, **request_of(raw)} for side in ("east", "west") for row in nodes(raw, side)]
    rows.sort(key=lambda row: (row.get("rankValue") or 0, row.get("side") != "East"))
    return table(rows, BANZUKE, return_as_pandas)


def parse_sumo_kimarite(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per winning technique.

    Args:
        raw: The ``kimarite`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`KIMARITE` columns.
    """
    return table(nodes(raw, "records"), KIMARITE, return_as_pandas)


def parse_sumo_measurements(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per recorded height and weight.

    Args:
        raw: The ``measurements`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`MEASUREMENTS` columns.
    """
    return table(nodes(raw), MEASUREMENTS, return_as_pandas)


def parse_sumo_ranks(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per rank a wrestler held in a tournament.

    Args:
        raw: The ``ranks`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RANKS` columns.
    """
    return table(nodes(raw), RANKS, return_as_pandas)


def parse_sumo_shikonas(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ring name, at the tournament it was first used.

    Args:
        raw: The ``shikonas`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SHIKONAS` columns.
    """
    return table(nodes(raw), SHIKONAS, return_as_pandas)
