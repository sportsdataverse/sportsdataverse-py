"""Post hooks for the usage-leaderboard loaders: columns added after the first releases on every result.

``rush_epa``, ``target_epa``, ``epa_per_rush`` and ``epa_per_target`` (#1486, Float64) exist only in assets
built after the split; aDOT (``air_yards``, ``air_yards_targets``, ``adot``) and the red-zone shares
(``team_rz_touches``, ``team_rz_targets``, ``rz_touch_share``, ``rz_target_share``) on the player and
position-group tables, and ``touches`` / ``rz_touches`` / ``so_touches`` on the team table, only in assets built
after they were added. ``diagonal_relaxed`` null-fills a column only when another season's frame carries it, so a
load of older seasons alone would lack them, and a load that lists an older season first would put them last.
These hooks keep the documented columns, in the documented order, on every result.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._codegen_runtime import _empty_from_schema

#: The columns an asset built before the split lacks (#1486).
_SPLIT_COLUMNS = ("rush_epa", "target_epa", "epa_per_rush", "epa_per_target")

#: The player / position-group columns an asset built before aDOT and the red-zone shares lacks.
_ADOT_RZ_COLUMNS = (
    "air_yards",
    "air_yards_targets",
    "adot",
    "team_rz_touches",
    "team_rz_targets",
    "rz_touch_share",
    "rz_target_share",
)

#: The team columns an asset built before the team touch totals lacks.
_TEAM_TOUCH_COLUMNS = ("touches", "rz_touches", "so_touches")


def _with_split(
    df: pl.DataFrame, schema_key: str, fill: tuple[str, ...] = _SPLIT_COLUMNS + _ADOT_RZ_COLUMNS
) -> pl.DataFrame:
    """Add the late columns an asset lacks (null, documented dtype), type untyped columns, order as documented.

    Only the ``fill`` columns are filled: any other documented column a release lacks stays absent, so a
    dropped or renamed column shows up as missing rather than as nulls. A documented column the assets store
    with no type (all null, ``pl.Null``: ``position_group`` in 2004-2013) takes its documented dtype.

    Args:
        df: The loader's concatenated frame.
        schema_key: Its ``loader_schemas:<fn>`` key, the documented columns and their order.
        fill: The late columns to add when absent.

    Returns:
        The frame with the late columns; the documented columns it has, in the documented order, then any
        column the schema does not document.
    """
    documented = _empty_from_schema(schema_key).schema
    missing = [c for c in fill if c not in df.columns]
    if missing:
        df = df.with_columns(pl.lit(None, documented[c]).alias(c) for c in missing)
    untyped = [c for c in documented if c in df.columns and df.schema[c] == pl.Null]
    if untyped:
        df = df.with_columns(pl.col(c).cast(documented[c]) for c in untyped)
    present = [c for c in documented if c in df.columns]
    known = set(present)
    return df.select([*present, *(c for c in df.columns if c not in known)])


def _usage_players_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_players``'s post hook: the EPA split, aDOT and red-zone shares on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_players")


def _usage_position_groups_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_position_groups``'s post hook: the EPA split, aDOT and red-zone shares on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_position_groups")


def _usage_teams_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_usage_teams``'s post hook: the team touch totals on every result."""
    return _with_split(df, "loader_schemas:load_cfb_usage_teams", _TEAM_TOUCH_COLUMNS)
