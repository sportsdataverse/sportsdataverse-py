"""sportsdataverse.nhl.nhl_stats_rest_parsers — polars parsers for the
NHL Stats REST API at ``api.nhle.com/stats/rest/``.

**Documentation**:

* NHL Stats REST endpoint reference: https://py.sportsdataverse.org/docs/nhl/stats-rest
* Parsers overview: https://py.sportsdataverse.org/docs/parsers/

Every Stats REST endpoint ships its rows under the same top-level
``{data: [...], total: N}`` shape, so a single generic parser
:func:`parse_nhl_stats_rest` handles all 21 wrappers in
:mod:`sportsdataverse.nhl.nhl_stats_rest`.

The meta endpoints (``stats_rest_config``, ``stats_rest_componentSeason``,
``stats_rest_ping``) return non-``data``-keyed payloads and are not in
the registry — they pass through as raw ``Dict``.
"""

from __future__ import annotations

from collections.abc import Callable as _Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_id_columns, _pandas_ids, _str_or_null
from sportsdataverse._parser_common import _FROM_PANDAS_ERRORS, _empty_frame, _json_normalize, _snake_columns
from sportsdataverse.errors import _SHAPE_ERRORS, _object_rows, _warn_schema_drift


def _text_ids(columns: pd.Index) -> set[str]:
    """Id columns that are text by design: the season label ``"1971-72"`` and the country endpoint's ISO code
    ``"DEU"`` (its ``id`` repeats ``country3_code``). Any other id that is not an integer warns (R986-2)."""
    return {"formatted_season_id"} | ({"id"} if "country3_code" in columns else set())


def _to_output(df: pd.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    try:
        out = _cast_id_columns(pl.from_pandas(df), "NHL Stats REST parser", _text_ids(df.columns))
    except _FROM_PANDAS_ERRORS:
        # A mixed-type object column fails the Arrow conversion: stringify rather than lose the frame.
        df2 = df.copy()
        for col in [c for c in df2.columns if df2[c].dtype == "object"]:
            df2[col] = df2[col].map(_str_or_null)  # a missing cell stays null, never "nan"
        out = _cast_id_columns(pl.from_pandas(df2), "NHL Stats REST parser", _text_ids(df.columns))
    # R986-1: the pandas frame carries the same ids, as pandas' nullable Int64 (never float64 / object)
    return _pandas_ids(out, df) if return_as_pandas else out


def parse_nhl_stats_rest(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse any NHL Stats REST response into a tidy frame.

    Every Stats REST endpoint ships ``{data: [{...}, ...], total: N}``.
    This parser unwraps ``data`` and flattens it via
    :func:`pandas.json_normalize`.

    Args:
        payload: Raw JSON dict from any ``nhl_stats_rest_*`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per record. Zero rows
        for meta payloads (``config``, ``componentSeason``, ``ping``)
        that don't carry a ``data`` array.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_stats_rest_game
            from sportsdataverse.nhl.nhl_stats_rest_parsers import parse_nhl_stats_rest

            df = parse_nhl_stats_rest(nhl_stats_rest_game(return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    rows = payload.get("data")
    rows = [row for row in rows if row not in (None, {})] if isinstance(rows, list) else None
    if not rows:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(rows), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_nhl_stats_rest: data", exc)
        return _empty_frame(return_as_pandas)
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# Map nhl_stats_rest_* wrapper names to the parser. Every data endpoint
# maps to parse_nhl_stats_rest; meta endpoints (config / componentSeason /
# ping / glossary) are intentionally excluded — they return raw Dict
# even when callers use the parser layer.
NHL_STATS_REST_ENDPOINT_PARSERS = {
    "nhl_stats_rest_country": parse_nhl_stats_rest,
    "nhl_stats_rest_draft": parse_nhl_stats_rest,
    "nhl_stats_rest_franchise": parse_nhl_stats_rest,
    "nhl_stats_rest_game": parse_nhl_stats_rest,
    "nhl_stats_rest_glossary": parse_nhl_stats_rest,
    "nhl_stats_rest_goalie_report": parse_nhl_stats_rest,
    "nhl_stats_rest_leaders_goalies": parse_nhl_stats_rest,
    "nhl_stats_rest_leaders_skaters": parse_nhl_stats_rest,
    "nhl_stats_rest_milestones_goalies": parse_nhl_stats_rest,
    "nhl_stats_rest_milestones_skaters": parse_nhl_stats_rest,
    "nhl_stats_rest_players": parse_nhl_stats_rest,
    "nhl_stats_rest_season": parse_nhl_stats_rest,
    "nhl_stats_rest_shiftcharts": parse_nhl_stats_rest,
    "nhl_stats_rest_skater_report": parse_nhl_stats_rest,
    "nhl_stats_rest_team": parse_nhl_stats_rest,
    "nhl_stats_rest_team_by_id": parse_nhl_stats_rest,
    "nhl_stats_rest_team_report": parse_nhl_stats_rest,
}


def parser_for_nhl_stats_rest(fn_name: str) -> _Callable[..., pl.DataFrame | pd.DataFrame]:
    """Return the registered parser for an ``nhl_stats_rest_*`` wrapper.

    Falls back to :func:`parse_nhl_stats_rest` (the generic ``data``-
    array flattener) for any unregistered name, so the caller always
    gets a DataFrame-returning callable.

    Args:
        fn_name: The ``__name__`` of any ``nhl_stats_rest_*`` wrapper.

    Returns:
        Parser callable. Never ``None``.
    """
    return NHL_STATS_REST_ENDPOINT_PARSERS.get(fn_name, parse_nhl_stats_rest)
