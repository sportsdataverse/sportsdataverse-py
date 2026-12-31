"""NBA: Basketball-Reference player ids for nba.com player ids, from a bundled list.

No release or feed this package reads carries both ids, so the list is taken from a public mapping
(shufinskiy/sport_analytics_tools, Apache-2.0) made by matching names. The pairs that mapping gets wrong
are left empty with the reason; ``sportsdataverse/nba/data/nba_bbref_player_ids.md`` has the coverage, every
empty id and how to refresh the file. It holds ids and names only, and nothing is requested from
Basketball-Reference.

Example:
    Quick start::

        from sportsdataverse.nba import nba_bbref_player_ids
        ids = nba_bbref_player_ids()
"""

from __future__ import annotations

import io
from functools import lru_cache
from importlib.resources import files
from typing import Literal, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

__all__ = ["nba_bbref_player_ids"]

BBREF_PLAYER_IDS_SCHEMA: dict[str, pl.DataType] = {
    "player_id": pl.Int64(),
    "player_name": pl.Utf8(),
    "bbref_player_id": pl.Utf8(),
    "match_method": pl.Utf8(),
    "note": pl.Utf8(),
}


@lru_cache(maxsize=1)
def _bundled() -> pl.DataFrame:
    raw = (files("sportsdataverse.nba") / "data" / "nba_bbref_player_ids.csv").read_bytes()
    return pl.read_csv(io.BytesIO(raw), schema=BBREF_PLAYER_IDS_SCHEMA)


@overload
def nba_bbref_player_ids(*, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def nba_bbref_player_ids(*, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


def nba_bbref_player_ids(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Basketball-Reference player id for each nba.com player id.

    The list covers 5,008 players, 1946-47 to December 2024; 4,990 have an id. Players who arrived after that
    are not in it. Eighteen ids are empty because the source gives one id to two players, names the wrong
    player or has none. Ids are never built from a player's name.

    Args:
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per nba.com player: ``player_id`` (Int64), ``player_name`` (nba.com's), ``bbref_player_id``
        (null when not known; no id appears twice), ``match_method`` (``by_name``: the source matched the
        names; ``by_hand``: the source's author typed the id in; ``unresolved``: no id) and ``note`` (why
        an id is empty).

    Example:
        Quick start::

            from sportsdataverse.nba import nba_bbref_player_ids
            ids = nba_bbref_player_ids()

        Add the id to player game logs::

            from sportsdataverse.nba import load_nba_stats_player_game_logs
            logs = load_nba_stats_player_game_logs([2024])
            logs.join(ids.select("player_id", "bbref_player_id"), on="player_id", how="left")

        Add the id to the player crosswalk, where the nba.com id is ``nba_player_id``::

            from sportsdataverse.nba import load_nba_player_crosswalk
            xwalk = load_nba_player_crosswalk([2024])
            xwalk.join(
                ids.select("player_id", "bbref_player_id"), left_on="nba_player_id", right_on="player_id", how="left"
            )

        The empty ids and why::

            ids.filter(pl.col("match_method") == "unresolved")

    See Also:
        * `sport_analytics_tools <https://github.com/shufinskiy/sport_analytics_tools>`_ -- the source mapping
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
    """
    out = _bundled()
    # A copy: renaming a column in place would otherwise change the cached table for every later call.
    return _as_pandas(out) if return_as_pandas else out.clone()
