"""Parsers for the generated ``sports247`` wrappers (247Sports RDB).

Every RDB route resolves to one of three JSON shapes, all handled by
:func:`parse_sports247_result_set`: a bare array (``teams``, the ranking
feeds, ``currentTargetPredictions``), a ``{<key>: [...]}`` envelope where the
row list lives under ``players`` / ``results`` / ``rankings`` / ``list`` /
``items`` (``recruits``, ``coaches``, ``transfers``, ``institutionrankings``,
``transferPortalPlayerfeed``), or a single flat object (``bettinginfo``).
``parse_sports247_teams`` / ``parse_sports247_institution_rankings`` are named
aliases kept for the two public endpoints shipped first. Package parser
contract throughout: polars by default, pandas via ``return_as_pandas=True``,
zero-row frame on empty / malformed payloads, snake-cased columns via
:func:`sportsdataverse.dl_utils.underscore`.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._parser_common import _json_normalize
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _data_only, _is_null, _object_rows

__all__ = [
    "parse_sports247_result_set",
    "parse_sports247_teams",
    "parse_sports247_institution_rankings",
]

# Envelope keys the RDB uses for the row list, in resolution order.
_LIST_KEYS = ("players", "results", "rankings", "list", "items")


def _rows_to_frame(rows: list[Any]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame()
    # Scalar-array payloads (e.g. ``sports/{k}/year`` -> [2007, 2008, ...]) carry
    # no keys; surface them under a single ``value`` column. Every scalar, not just a leading
    # one: pandas 3 raises on a scalar after a dict, pandas 2 reads it as an empty row (WB-providers-2).
    rows = _object_rows([r if isinstance(r, dict) or _is_null(r) else {"value": r} for r in rows])
    rows = [r for r in rows if r]
    if not rows:
        return pl.DataFrame()
    df = _json_normalize(rows, sep="_")
    df.columns = [underscore(str(c)) for c in df.columns]
    for c in df.columns:
        if df[c].dtype == object:
            # a gap is NaN on pandas 2, None on pandas 3: keep it null, never the string "nan"
            df[c] = df[c].map(lambda v: None if _is_null(v) else str(v))
    return pl.from_pandas(df)


def _records_frame(raw: Any, return_as_pandas: bool, where: str) -> pl.DataFrame | pd.DataFrame:
    """For a parser whose documented rows are records: a row that is not an object is drift (R945-3)."""
    # a present collection key holding something that is not a list is drift too, never the flat-object
    # fallback's one invented row (R945-9)
    key = next((k for k in _LIST_KEYS if isinstance(raw, dict) and raw.get(k) is not None), None)
    rows = raw[key] if key else _extract_rows(raw)
    # stacklevel 5: _object_rows <- here <- the parser <- its _data_only wrapper <- the caller
    df = _rows_to_frame(_object_rows(rows, f"{where}.{key}" if key else where, stacklevel=5) or [])
    return _as_pandas(df) if return_as_pandas else df


def _extract_rows(raw: object) -> list[object]:
    """Select the first array in envelope order. Year lists contain scalars, not records."""
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        for key in _LIST_KEYS:
            rows = raw.get(key)
            if isinstance(rows, list):
                return rows
        if any(key in raw for key in _LIST_KEYS):
            # A null collection with pagination fields is not a single recruit.
            return []
        # a single flat object (e.g. bettinginfo) -> one row; drop nested
        # pagination/meta-only dicts (no scalar payload) to a zero-row frame.
        if raw and any(not isinstance(v, (dict, list)) for v in raw.values()):
            return [raw]
    return []


@_data_only
def parse_sports247_result_set(
    raw: dict[str, Any] | list[dict[str, Any]] | None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse any 247Sports RDB payload into a tidy frame.

    Resolves the row list from a bare array, a ``{players|results|rankings|
    list|items: [...]}`` envelope, or a single flat object, then flattens
    nested objects (``sep="_"``) and snake-cases the columns.

    Args:
        raw: any RDB payload (``recruits``, ``transfers``, ``coaches``, the
            ranking feeds, ``currentTargetPredictions``, ``bettinginfo``, ...).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per result entry; zero-row frame when the payload is empty or
        malformed.

    Example:
        Quick start::

            from sportsdataverse.cfb import sports247_recruits
            df = sports247_recruits(year=2026)
            print(df.shape)

    See Also:
        * `recruitR`_ -- college recruiting data in R (CFBD-backed).

    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """
    df = _rows_to_frame(_extract_rows(raw))
    return _as_pandas(df) if return_as_pandas else df


@_data_only
def parse_sports247_teams(
    raw: dict[str, Any] | list[dict[str, Any]] | None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse the RDB teams directory (bare JSON array).

    Args:
        raw: ``sports247_teams`` payload (list of team dicts).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team: ``name``, ``team_id``, ``institution_key``,
        ``conference`` / ``conference_abbreviation``, ``sport``, ``type``.
        Zero-row frame when the payload is empty or malformed.

    Example:
        Quick start::

            from sportsdataverse.cfb import sports247_teams
            df = sports247_teams(sport_key=1)
            print(df.shape)

    See Also:
        * `recruitR`_ -- college recruiting data in R (CFBD-backed).

    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """
    return _records_frame(raw, return_as_pandas, "parse_sports247_teams: payload")


@_data_only
def parse_sports247_institution_rankings(
    raw: dict[str, Any] | None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse the RDB institution (team recruiting-class) rankings feed.

    Args:
        raw: ``sports247_institution_rankings`` payload
            (``{"pagination": ..., "list": [...]}``).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per institution: 247Sports ``rank`` / ``rating`` and
        industry-composite ``composite_rank`` / ``composite_rating``, star
        counts (247 + composite), ``commits``, conference ranks, transfer
        points, and ``institution_key`` / ``team_key`` ids. Zero-row frame
        when the payload is empty or malformed.

    Example:
        Quick start::

            from sportsdataverse.cfb import sports247_institution_rankings
            df = sports247_institution_rankings(year=2026)
            print(df.shape)

    See Also:
        * `recruitR`_ -- college recruiting data in R (CFBD-backed).

    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """
    return _records_frame(raw, return_as_pandas, "parse_sports247_institution_rankings: payload")
