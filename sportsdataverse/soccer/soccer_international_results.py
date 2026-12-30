"""Men's international soccer results since 1872, with shootouts and goalscorers.

The data is Mart Jürisoo's `international_results`_, which its LICENSE file dedicates to the public domain (CC0 1.0
Universal). No credit is required; naming the source is still good practice. Each loader reads the current file
from that repository when it is called, so results appear as soon as its maintainers add them.

The files cover men's full internationals. They leave out the Olympic Games and matches where a side was a B team,
an under-23 team or a league selection.

Teams carry their current name in every row (the 1882 Ireland team is ``Northern Ireland``), while ``country`` is
the host country's name at the time. :func:`load_soccer_international_former_names` lists the older names. The
files have no team or match ids: join them on ``date``, ``home_team`` and ``away_team``. One pair of matches shares
all three (Tahiti v New Caledonia, 1974-02-17).

.. _international_results: https://github.com/martj42/international_results
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _check_response, _transport_errors
from sportsdataverse.dl_utils import download
from sportsdataverse.soccer._open_csv import _typed_csv

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "load_soccer_international_former_names",
    "load_soccer_international_goalscorers",
    "load_soccer_international_results",
    "load_soccer_international_shootouts",
]

INTERNATIONAL_RESULTS_URL = "https://raw.githubusercontent.com/martj42/international_results/master/{table}.csv"

_I, _S, _D, _B = pl.Int64, pl.Utf8, pl.Date, pl.Boolean

#: Column -> dtype per file, in the published order.
_TABLES: dict[str, dict[str, pl.DataType]] = {
    "results": {
        "date": _D, "home_team": _S, "away_team": _S, "home_score": _I, "away_score": _I, "tournament": _S,
        "city": _S, "country": _S, "neutral": _B,
    },
    "shootouts": {"date": _D, "home_team": _S, "away_team": _S, "winner": _S, "first_shooter": _S},
    "goalscorers": {
        "date": _D, "home_team": _S, "away_team": _S, "team": _S, "scorer": _S, "minute": _I, "own_goal": _B,
        "penalty": _B, "assist": _S,
    },
    "former_names": {"current": _S, "former": _S, "start_date": _D, "end_date": _D},
}  # fmt: skip


def _load(table: str, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    url = INTERNATIONAL_RESULTS_URL.format(table=table)
    with _transport_errors(url):
        resp = download(url)
    _check_response(resp, url)
    out = _typed_csv(resp.content or b"", url, _TABLES[table], f"load_soccer_international_{table}", null="NA")
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def load_soccer_international_results(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load every men's full international since 1872, one row per match.

    Scores include extra time and leave out penalty shootouts, which are in
    :func:`load_soccer_international_shootouts`.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame | pd.DataFrame: one row per match, in the file's order (by date).

    Raises:
        NoDataError: If the file is gone (404).
        AssetFetchError: If the file could not be read (a rate limit, a server error, a dropped connection), is not
            a CSV, or lacks a column.

    Example:
        Quick start::

            from sportsdataverse.soccer import load_soccer_international_results
            results = load_soccer_international_results()
            print(results.shape)

        World Cup matches::

            import polars as pl
            results.filter(pl.col("tournament") == "FIFA World Cup").tail()

    See Also:
        * `international_results`_ -- the source, dedicated to the public domain (CC0 1.0)

    .. _international_results: https://github.com/martj42/international_results
    """
    return _load("results", return_as_pandas)


def load_soccer_international_shootouts(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the penalty shootouts of men's internationals since 1967, one row per shootout.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame | pd.DataFrame: one row per shootout. ``first_shooter`` is null where the source does not
            record it, which is most rows.

    Raises:
        NoDataError: If the file is gone (404).
        AssetFetchError: If the file could not be read (a rate limit, a server error, a dropped connection), is not
            a CSV, or lacks a column.

    Example:
        Quick start::

            from sportsdataverse.soccer import load_soccer_international_shootouts
            shootouts = load_soccer_international_shootouts()
            print(shootouts.tail())

        Most shootouts won::

            shootouts["winner"].value_counts(sort=True).head(10)

    See Also:
        * `international_results`_ -- the source, dedicated to the public domain (CC0 1.0)

    .. _international_results: https://github.com/martj42/international_results
    """
    return _load("shootouts", return_as_pandas)


def load_soccer_international_goalscorers(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load goals scored in men's internationals since 1916, one row per goal.

    Not every match in :func:`load_soccer_international_results` has its goals here, so a player's rows are not a
    career total.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame | pd.DataFrame: one row per goal. ``scorer``, ``minute`` and ``assist`` are null where the
            source has ``NA``; ``assist`` is null in most rows.

    Raises:
        NoDataError: If the file is gone (404).
        AssetFetchError: If the file could not be read (a rate limit, a server error, a dropped connection), is not
            a CSV, or lacks a column.

    Example:
        Quick start::

            from sportsdataverse.soccer import load_soccer_international_goalscorers
            goals = load_soccer_international_goalscorers()
            print(goals.tail())

        Penalties by scorer::

            import polars as pl
            goals.filter(pl.col("penalty") == True)["scorer"].value_counts(sort=True).head(10)

    See Also:
        * `international_results`_ -- the source, dedicated to the public domain (CC0 1.0)

    .. _international_results: https://github.com/martj42/international_results
    """
    return _load("goalscorers", return_as_pandas)


def load_soccer_international_former_names(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the earlier names of national teams that the other files list under their current name.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame | pd.DataFrame: one row per former name. The source's notes do not define these columns.

    Raises:
        NoDataError: If the file is gone (404).
        AssetFetchError: If the file could not be read (a rate limit, a server error, a dropped connection), is not
            a CSV, or lacks a column.

    Example:
        Quick start::

            from sportsdataverse.soccer import load_soccer_international_former_names
            print(load_soccer_international_former_names())

    See Also:
        * `international_results`_ -- the source, dedicated to the public domain (CC0 1.0)

    .. _international_results: https://github.com/martj42/international_results
    """
    return _load("former_names", return_as_pandas)
