"""NFL contracts as tidy tables: one row per player-season, and one row per contract and team.

:func:`sportsdataverse.nfl.load_nfl_contracts` returns nflverse's ``historical_contracts.parquet`` as published:
one row per contract, with each player's *whole* yearly breakdown (``season_history``) and contract list
(``contract_history``) nested on every one of their rows. Exploding it as it stands counts a player with eight
contracts eight times. The two loaders here take each player's nested history once. They are not cached
themselves: the download is, and unnesting it takes a fraction of a second.

The figures come from Over The Cap, which nflverse collects. Over The Cap's terms limit them to non-commercial
use, so every row carries ``source`` and ``source_url`` for a commercial product to filter on.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.nfl import nfl_loaders as _nfl
from sportsdataverse.nfl.datasets import team_abbr_mapping

if TYPE_CHECKING:  # pragma: no cover -- annotation-only import
    import pandas as pd

__all__ = ["load_nfl_contract_history", "load_nfl_contract_seasons"]

#: ``source`` on every row; filter it out of anything sold.
_SOURCE = "nflverse_otc"

#: Over The Cap team nickname -> nflverse abbreviation. ``team_abbr_mapping`` has every nickname in upper case
#: except the 2020-21 Washington Football Team and the Oilers.
_TEAM_ABBR = {**team_abbr_mapping, "WASHINGTON": "WAS", "OILERS": "TEN"}

_SEASON_MONEY = [
    "base_salary",
    "prorated_bonus",
    "option_bonus",
    "roster_bonus",
    "workout_bonus",
    "per_game_roster_bonus",
    "other_bonus",
    "guaranteed_salary",
    "cap_number",
    "cap_percent",
    "cash_paid",
]


def _player_history(contracts: pl.DataFrame, column: str) -> pl.DataFrame:
    """Unnest one per-player history column of ``load_nfl_contracts()``, each player's list read once."""
    keys = ["otc_id", "gsis_id", "player", "position", "player_page"]
    # Position is listed per contract: take the active contract's, else the most recently signed one's.
    players = contracts.sort("is_active", "year_signed", descending=True, nulls_last=True, maintain_order=True).unique(
        "otc_id", keep="first", maintain_order=True
    )
    return (
        players.select(*keys, column)
        .explode(column, empty_as_null=False)
        .drop_nulls(column)
        .unnest(column)
        .with_columns(team=pl.when(pl.col("team") != "").then(pl.col("team")))
        .with_columns(
            team_abbr=pl.col("team").str.to_uppercase().replace_strict(_TEAM_ABBR, default=None, return_dtype=pl.Utf8),
            source=pl.lit(_SOURCE),
            source_url=pl.col("player_page"),
        )
    )


def load_nfl_contract_seasons(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load NFL cap and cash figures, one row per player and season

    The yearly breakdown inside :func:`load_nfl_contracts`, unnested once per player. The upstream "Total" rows are
    dropped and ``season`` is an integer. Seasons run past the present, to the void years of current contracts.

    Money is in millions of dollars and is left as published, so read these with care:

    * A team's rows do not add up to its salary cap. What a team is still charged for a player who has left is not
      here: Russell Wilson's 2024 row is the Steelers' 1.21, with nothing for the Broncos.
    * ``cap_number`` is the published figure. It is not the sum of the parts on about a third of the rows.
    * ``base_salary`` and ``roster_bonus`` in a contract's last years can be large placeholders (such as 99.999999,
      99.0 or 50.0) that are never meant to be paid. Use ``cap_number`` or ``cash_paid`` for future seasons.
    * After a contract voids, its leftover bonus is charged to one season's ``cap_number``. The seasons after that
      show 0 there and still list the bonus shares.
    * ``cap_suspect`` marks a cap number larger than the whole salary cap, an error at the source.

    Args:
        return_as_pandas: If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        One row per ``otc_id`` and ``season``, sorted that way. ``gsis_id`` joins to the other nflverse
        tables; it is null on a few percent of rows, and a few ids sit on two Over The Cap players, so key on ``otc_id``.

        The data is Over The Cap's, collected by nflverse, and Over The Cap's terms do not allow commercial use.

    Raises:
        AssetFetchError: The nflverse file could not be fetched.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_contract_seasons
            seasons = load_nfl_contract_seasons()
            print(seasons.shape)

        The largest cap numbers of 2025::

            import polars as pl
            seasons.filter(pl.col("season") == 2025).sort("cap_number", descending=True).head(10)

        See Also:
            * `Over The Cap`_ -- the source of the figures
            * `nflreadpy`_ -- ``load_contracts`` returns the same file, nested

        .. _Over The Cap: https://overthecap.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    data = (
        _player_history(_nfl.load_nfl_contracts(), "season_history")
        # A player with no breakdown has one all-null row; the "Total" row repeats the sum of the others.
        .filter(pl.col("year") != "Total")
        .with_columns(season=pl.col("year").cast(pl.Int32), cap_suspect=pl.col("cap_percent").fill_null(0) > 1)
        .filter(pl.col("season") > 0)
        .select(
            "otc_id",
            "gsis_id",
            "player",
            "position",
            "season",
            "team",
            "team_abbr",
            *_SEASON_MONEY,
            "cap_suspect",
            "source",
            "source_url",
        )
        .sort("otc_id", "season")
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


def load_nfl_contract_history(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the contract history of each NFL player, one row per contract and team

    The contract list inside :func:`load_nfl_contracts`, unnested once per player. It has what the top-level rows
    lack: the contract's type (drafted, free agent, extension, practice squad), how it ended, and how much of it
    was earned.

    A contract that changes teams has a row for each team that held it, usually with the same ``year_signed`` and the
    full ``value`` on both, so summing ``value`` counts it twice. Matt Stafford's 135.0 extension of 2017 is a Lions
    row and a Rams row. ``amount_earned`` is each team's own share.

    Rows that repeat are kept. A practice-squad player can be elevated, or a veteran cut and re-signed, several
    times in a season on the same terms, and the source gives no date to tell those from an entry made twice.

    About 1,800 players, most of them on small deals, have a contract in
    :func:`load_nfl_contracts` and no published history, so they are not here.

    Args:
        return_as_pandas: If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        One row per ``otc_id`` and ``contract_number``, sorted that way. The number is the published order: by year
        signed, but not always in order within a year. Money is
        in millions of dollars. ``year_signed`` is null where the source has 0.

        The data is Over The Cap's, collected by nflverse, and Over The Cap's terms do not allow commercial use.

    Raises:
        AssetFetchError: The nflverse file could not be fetched.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_contract_history
            history = load_nfl_contract_history()
            print(history.shape)

        How free-agent contracts end::

            import polars as pl
            history.filter(pl.col("contract_type") == "UFA").group_by("status").len()

        See Also:
            * `Over The Cap`_ -- the source of the figures
            * `nflreadpy`_ -- ``load_contracts`` returns the same file, nested

        .. _Over The Cap: https://overthecap.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    data = (
        _player_history(_nfl.load_nfl_contracts(), "contract_history")
        .filter(~pl.all_horizontal(pl.col("team", "contract_type", "status", "year_signed", "yrs", "total").is_null()))
        .with_columns(
            contract_number=pl.int_range(1, pl.len() + 1, dtype=pl.Int32).over("otc_id"),
            contract_type=pl.when(pl.col("contract_type") != "").then(pl.col("contract_type")),
            year_signed=pl.when(pl.col("year_signed") > 0).then(pl.col("year_signed")),
        )
        .select(
            "otc_id",
            "gsis_id",
            "player",
            "position",
            "contract_number",
            "team",
            "team_abbr",
            "contract_type",
            "status",
            "year_signed",
            pl.col("yrs").alias("years"),
            pl.col("total").alias("value"),
            "apy",
            pl.col("guarantees").alias("guaranteed"),
            "amount_earned",
            "percent_earned",
            "effective_apy",
            "source",
            "source_url",
        )
        .sort("otc_id", "contract_number")
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data
