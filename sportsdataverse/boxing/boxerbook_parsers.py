"""Parsers for the Boxerbook API (``boxerbook_*``).

Data from Boxerbook (https://boxerbook.com)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import DATE, FLOAT, INT, STR, STRS, UTC, at, nodes, table

__all__ = [
    "parse_boxerbook_boxer_search",
    "parse_boxerbook_rankings",
    "parse_boxerbook_results",
    "parse_boxerbook_schedule",
]

SCHEDULE = {
    "bout_id": ("id", INT),
    "event_id": INT,
    "date": DATE,
    "start_time": ("start_utc", UTC),
    "status": STR,
    "venue": STR,
    "city": STR,
    "country": STR,
    "promoter": STR,
    "broadcasters": STRS,
    "division": STR,
    "scheduled_rounds": INT,
    "title_text": STR,
    "a_id": ("a.id", INT),
    "a_slug": ("a.slug", STR),
    "a_name": ("a.name", STR),
    "a_country": ("a.country", STR),
    "a_record": ("a.record", STR),
    "b_id": ("b.id", INT),
    "b_slug": ("b.slug", STR),
    "b_name": ("b.name", STR),
    "b_country": ("b.country", STR),
    "b_record": ("b.record", STR),
    "forecast_a_win_probability": ("forecast.p_a", FLOAT),
    "forecast_date": ("forecast.as_of", DATE),
    "market_a_win_probability": ("market.p_a", FLOAT),
    "market_favorite": ("market.favourite", STR),
    "market_books": ("market.books", INT),
    "market_time": ("market.snapshot_at", UTC),
}

RESULTS = {
    "bout_id": ("id", INT),
    "event_id": INT,
    "date": DATE,
    "division": STR,
    "title_text": STR,
    "a_id": ("a.id", INT),
    "a_slug": ("a.slug", STR),
    "a_name": ("a.name", STR),
    "a_country": ("a.country", STR),
    "a_record": ("a.record", STR),
    "b_id": ("b.id", INT),
    "b_slug": ("b.slug", STR),
    "b_name": ("b.name", STR),
    "b_country": ("b.country", STR),
    "b_record": ("b.record", STR),
    "winner": STR,
    "method": STR,
    "round": INT,
    "time": STR,
    "confirmation": STR,
}

BOXERS = {
    "boxer_id": ("id", INT),
    "slug": STR,
    "name": STR,
    "country": STR,
    "division": STR,
    "record": STR,
}

RANKINGS = {
    "publisher": STR,
    "division": STR,
    "division_name": STR,
    "sex": STR,
    "list_date": DATE,
    "position": INT,
    "boxer_id": ("id", INT),
    "slug": STR,
    "name": STR,
    "record": STR,
    "rating": ("mu", FLOAT),
    "rating_deviation": ("rd", FLOAT),
}


def parse_boxerbook_schedule(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per bout to come, with Boxerbook's forecast and the betting market where it has them.

    The two boxers are ``a`` and ``b``, in the order Boxerbook lists them.

    Args:
        raw: The ``schedule`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCHEDULE` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import boxerbook_schedule
            from sportsdataverse.boxing.boxerbook_parsers import parse_boxerbook_schedule

            df = parse_boxerbook_schedule(boxerbook_schedule(return_parsed=False))
            print(df.shape)
    """
    rows = [
        {
            **{k: event.get(k) for k in ("venue", "city", "country", "promoter", "start_utc")},
            **{k: v for k, v in bout.items() if v is not None},
            "event_id": event.get("id"),
            "broadcasters": [b.get("platform") for b in nodes(event, "broadcasts")],
        }
        for event in nodes(raw, "events")
        for bout in nodes(event, "bouts")
    ]
    return table(rows, SCHEDULE, return_as_pandas)


def parse_boxerbook_results(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per finished bout.

    ``winner`` is ``"a"``, ``"b"`` or ``"draw"``.

    Args:
        raw: The ``results`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RESULTS` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import boxerbook_results
            from sportsdataverse.boxing.boxerbook_parsers import parse_boxerbook_results

            df = parse_boxerbook_results(boxerbook_results(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "bouts"), RESULTS, return_as_pandas)


def parse_boxerbook_boxer_search(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per boxer whose name matches.

    Args:
        raw: The ``boxers/search`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`BOXERS` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import boxerbook_boxer_search
            from sportsdataverse.boxing.boxerbook_parsers import parse_boxerbook_boxer_search

            df = parse_boxerbook_boxer_search(boxerbook_boxer_search(query="canelo", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "results"), BOXERS, return_as_pandas)


def parse_boxerbook_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranked boxer of a division.

    The rating columns are filled in Boxerbook's own list only.

    Args:
        raw: The ``rankings`` answer.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`RANKINGS` columns.

    Example:
        Quick start::

            from sportsdataverse.boxing import boxerbook_rankings
            from sportsdataverse.boxing.boxerbook_parsers import parse_boxerbook_rankings

            df = parse_boxerbook_rankings(boxerbook_rankings(division="hea", return_parsed=False))
            print(df.shape)
    """
    head = {
        "publisher": at(raw, "publisher"),
        "list_date": at(raw, "list_date"),
        "division": at(raw, "division.code"),
        "division_name": at(raw, "division.name"),
        "sex": at(raw, "division.sex"),
    }
    return table([{**item, **head} for item in nodes(raw, "items")], RANKINGS, return_as_pandas)
