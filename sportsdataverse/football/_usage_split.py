"""Post hooks for the usage-leaderboard loaders: the rush / target EPA split on every result.

``rush_epa``, ``target_epa``, ``epa_per_rush`` and ``epa_per_target`` (#1486) exist only in assets built after
the split. ``diagonal_relaxed`` null-fills a column only when another season's frame carries it, so a load of
pre-split seasons alone would lack the four columns, and a load that lists a pre-split season first would put
them last. These hooks keep the documented columns, in the documented order, on every result.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._codegen_runtime import _empty_from_schema

#: The split columns and their documented dtype.
_SPLIT_COLUMNS = {
    "rush_epa": pl.Float64,
    "target_epa": pl.Float64,
    "epa_per_rush": pl.Float64,
    "epa_per_target": pl.Float64,
}


def _with_split(df: pl.DataFrame, schema_key: str) -> pl.DataFrame:
    """Add the split columns an asset lacks (null, Float64), then order the documented columns as documented.

    Args:
        df: The loader's concatenated frame.
        schema_key: Its ``loader_schemas:<fn>`` key, the documented column order.

    Returns:
        The frame with every split column; columns the schema does not document keep their place after it.
    """
    missing = [c for c in _SPLIT_COLUMNS if c not in df.columns]
    if missing:
        df = df.with_columns(pl.lit(None, _SPLIT_COLUMNS[c]).alias(c) for c in missing)
    documented = [c for c in _empty_from_schema(schema_key).columns if c in df.columns]
    return df.select(documented + [c for c in df.columns if c not in set(documented)])


def _usage_players_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_players``'s post hook: the rush / target split on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_players")


def _usage_position_groups_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_position_groups``'s post hook: the rush / target split on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_position_groups")
