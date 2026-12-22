"""Loader for the ESPN venue table (tag ``venues``, built by sportsdataverse/sdv-reference-data)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _cast_ids_int64, _read_release_parquet, cli_warn

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["load_espn_venues"]

_URL = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/venues/espn_venues.parquet"

#: Columns of :func:`load_espn_venues`; ``venue_id`` is published as text and read as an integer.
VENUES_SCHEMA: dict[str, pl.DataType] = {
    "venue_id": pl.Int64(),
    "venue_name": pl.String(),
    "city": pl.String(),
    "state": pl.String(),
    "country": pl.String(),
    "latitude": pl.Float64(),
    "longitude": pl.Float64(),
    "geo_source": pl.String(),
    "wikidata_id": pl.String(),
    "elevation_m": pl.Float64(),
    "elev_source": pl.String(),
    "tz": pl.String(),
    "indoor": pl.Boolean(),
    "leagues": pl.String(),
    "first_season": pl.Int32(),
    "last_season": pl.Int32(),
    "n_games": pl.Int32(),
    "n_neutral_games": pl.Int32(),
    "notes": pl.String(),
}


def load_espn_venues(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Every ESPN venue that has hosted a college basketball game, with its location, elevation and time zone.

    One row per venue named by a men's or women's schedule since 2002. ESPN uses one ``venue_id`` across its
    sports, so the NBA and WNBA arenas that have hosted a college game are here too; a venue that never has
    (Accor Arena in Paris) is not. ``geo_source`` says how a venue was placed: the building's own coordinates,
    or the center of its city, which can be several km away (18 km for the Smoothie King Center in New Orleans).
    ``leagues``, the two seasons and the two game counts describe college basketball only.

    Args:
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per ``venue_id``. If the file is not published, an empty frame and a warning.

    Example:
        Quick start::

            from sportsdataverse.venues import load_espn_venues

            venues = load_espn_venues()
            print(venues.shape)

        The highest arenas::

            venues.sort("elevation_m", descending=True).select("venue_name", "city", "elevation_m").head()
    """
    df = _read_release_parquet(_URL)
    if df is None:
        cli_warn("load_espn_venues: no published asset (returning an empty frame)")
        df = pl.DataFrame(schema=VENUES_SCHEMA)
    out = _cast_ids_int64(df, ["venue_id"])
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
