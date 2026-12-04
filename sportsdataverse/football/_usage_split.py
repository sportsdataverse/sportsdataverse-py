"""Post hooks for the usage-leaderboard loaders: the rush / target EPA split on every result.

``rush_epa``, ``target_epa``, ``epa_per_rush`` and ``epa_per_target`` (#1486, Float64) exist only in assets
built after the split. ``diagonal_relaxed`` null-fills a column only when another season's frame carries it, so a load of
pre-split seasons alone would lack the four columns, and a load that lists a pre-split season first would put
them last. These hooks keep the documented columns, in the documented order, on every result.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._codegen_runtime import _empty_from_schema


def _with_split(df: pl.DataFrame, schema_key: str) -> pl.DataFrame:
    """Add each documented column an asset lacks (null, its documented dtype), then order them as documented.

    The split columns are the ones a pre-split season lacks; any other documented column an older asset
    lacks is filled the same way rather than dropped.

    Args:
        df: The loader's concatenated frame.
        schema_key: Its ``loader_schemas:<fn>`` key, the documented columns and their order.

    Returns:
        The frame with every documented column, in the documented order; a column the schema does not
        document keeps its place after them.
    """
    documented = _empty_from_schema(schema_key).schema
    missing = [c for c in documented if c not in df.columns]
    if missing:
        df = df.with_columns(pl.lit(None, documented[c]).alias(c) for c in missing)
    known = set(documented)
    return df.select([*documented, *(c for c in df.columns if c not in known)])


def _usage_players_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_players``'s post hook: the rush / target split on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_players")


def _usage_position_groups_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_position_groups``'s post hook: the rush / target split on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_position_groups")
