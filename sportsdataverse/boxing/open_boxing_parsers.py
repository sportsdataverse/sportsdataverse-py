"""Parsers for the Open Boxing files (``open_boxing_*``).

The files are published by Open Boxing (https://openboxing.org) under the MIT license."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, STRS, at, nodes, table

__all__ = [
    "parse_open_boxing_bouts",
    "parse_open_boxing_champions",
    "parse_open_boxing_reigns",
]


def _name(path: str) -> Any:
    """A column source: a boxer's full name. A champion has name parts, any other boxer one text."""

    def value(row: dict[str, Any]) -> Any:
        name = at(row, path)
        if not isinstance(name, dict):
            return name
        return " ".join(p for p in (name.get("first"), name.get("last")) if p) or name.get("short")

    return value


BOUTS = {
    "bout_id": ("boutId", INT),
    "date": DATE,
    "status": STR,
    "weight_class": ("weight.class", STR),
    "weight_limit_lb": ("weight.lb", STR),
    "boxer_a_id": ("boxers.boxerA.championId", INT),
    "boxer_a_name": (_name("boxers.boxerA.name"), STR),
    "boxer_a_birth_date": ("boxers.boxerA.born", DATE),
    "boxer_b_id": ("boxers.boxerB.championId", INT),
    "boxer_b_name": (_name("boxers.boxerB.name"), STR),
    "boxer_b_birth_date": ("boxers.boxerB.born", DATE),
    "winner": ("result.winner", STR),
    "method": ("result.methodOfVictory", STR),
    "total_rounds": ("result.totalRounds", INT),
    "scheduled_rounds": ("scheduledRounds", INT),
    "titles": (lambda row: [at(t, "org.name.abbreviation") for t in nodes(row, "titles")], STRS),
    "location_id": ("location.locationId", INT),
    "venue": ("location.venue", STR),
    "locality": ("location.locality", STR),
    "country": ("location.country", STR),
    "latitude": ("location.latitude", FLOAT),
    "longitude": ("location.longitude", FLOAT),
}

REIGNS = {
    "reign_id": INT,
    "champion_id": ("champion.championId", INT),
    "champion_name": (_name("champion.name"), STR),
    "weight_class": ("title.weight.class", STR),
    "organization": ("title.org.name.abbreviation", STR),
    "organization_name": ("title.org.name.full", STR),
    "title_active": ("title.active", BOOL),
    "begins": ("period.begins", DATE),
    "ends": ("period.ends", DATE),
    "end_reason": ("period.endReason", STR),
    "current": ("period.current", BOOL),
}

CHAMPIONS = {
    "champion_id": ("championId", INT),
    "champion_name": (_name("name"), STR),
    "first_name": ("name.first", STR),
    "last_name": ("name.last", STR),
    "short_name": ("name.short", STR),
    "birth_date": ("born", DATE),
}


def parse_open_boxing_bouts(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per world title bout, finished or scheduled.

    A boxer who never held a title has a name and no id.

    Args:
        raw: A ``bouts`` file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BOUTS` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import open_boxing_bouts
            from sportsdataverse.boxing.open_boxing_parsers import parse_open_boxing_bouts

            df = parse_open_boxing_bouts(open_boxing_bouts(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), BOUTS, return_as_pandas)


def parse_open_boxing_reigns(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per world title reign.

    Args:
        raw: A ``reigns`` file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`REIGNS` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import open_boxing_reigns
            from sportsdataverse.boxing.open_boxing_parsers import parse_open_boxing_reigns

            df = parse_open_boxing_reigns(open_boxing_reigns(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), REIGNS, return_as_pandas)


def parse_open_boxing_champions(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per world champion.

    Args:
        raw: The ``champions`` file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`CHAMPIONS` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import open_boxing_champions
            from sportsdataverse.boxing.open_boxing_parsers import parse_open_boxing_champions

            df = parse_open_boxing_champions(open_boxing_champions(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), CHAMPIONS, return_as_pandas)
