"""Play-by-play exactly as each source supplies it: the 16 ``source_*_pbp`` releases behind one loader.

The other play-by-play loaders return cleaned, parsed or modeled plays. These releases hold the plays before any
of that, so they are for checking a parser, writing one, or reading a field the cleaned files leave out.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _as_season_list, _read_release_parquet, cli_warn
from sportsdataverse.config import SDVRELEASES
from sportsdataverse.errors import SeasonNotFoundError

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = ["SOURCE_PBP_FIRST_SEASONS", "load_source_pbp"]

#: Source name -> first published season. The release tag is ``source_<name>_pbp``.
SOURCE_PBP_FIRST_SEASONS: dict[str, int] = {
    "espn_cfb": 2001,
    "espn_mbb": 2003,  # no file for 2004 or 2005
    "espn_nba": 2002,
    "espn_nfl": 2001,
    "espn_wbb": 2004,
    "espn_wnba": 2002,
    "mlb_stats_api": 1988,
    "nba_stats": 1997,
    "ncaa_baseball": 2012,
    "ncaa_mbb": 2010,
    "ncaa_mfb": 2013,
    "ncaa_wbb": 2010,
    "nfl_com": 1999,
    "nhl": 2010,
    "pwhl": 2024,
    "wnba_stats": 1997,
}


def _whole_beside_text(frames: list[pl.DataFrame]) -> list[pl.DataFrame]:
    """Whole numbers stored as floats back to integers where another season has the column as text: "123", not "123.0"."""
    text = {name for f in frames for name, dtype in f.schema.items() if dtype == pl.String}
    out = []
    for f in frames:
        floats = [name for name, dtype in f.schema.items() if name in text and dtype.is_float()]
        whole = [name for name in floats if (f[name].drop_nulls() % 1 == 0).all()]
        out.append(f.with_columns(pl.col(whole).cast(pl.Int64)))
    return out


def load_source_pbp(
    source: str, seasons: int | list[int] | range, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load play-by-play as one source supplies it, with nothing repaired, reordered or modeled.

    One row per play in the source's own order, under the source's own column names. Nested fields have dotted
    names (``period.number``, ``details.xCoord``) and lists are JSON text. For cleaned play-by-play use the
    league's own loader, such as ``load_nfl_pbp`` or ``load_nba_pbp``.

    - **Seasons:** basketball and hockey seasons that span two years are named by the year they end (2026 is
      2025-26), football by the year it starts, and the rest by their year.
    - **ESPN football** (``espn_cfb``, ``espn_nfl``) and ``ncaa_mfb`` repeat the drive's fields on each play as
      ``drive.*``.
    - **MLB** (``mlb_stats_api``): a row is a plate appearance. Its pitches and runner movements are JSON text in
      ``playEvents`` and ``runners``. The newest season is about 200 MB, so load one at a time.
    - **NCAA** (``ncaa_*``): a row is a row of the printed stats.ncaa.org page and every value is text.
      ``team_1`` and ``team_2`` hold the names the page heads its two team columns with. Football prints every
      overtime of a game as ``1st OT``. Baseball is Division I only, and most games from 2013 to 2016 have no
      plays.

    The provider's own terms apply to the plays: the releases' CC BY 4.0 license covers only the compilation.

    Args:
        source (str): A name in ``SOURCE_PBP_FIRST_SEASONS``, such as ``"espn_nfl"``, ``"nhl"`` or
            ``"mlb_stats_api"``.
        seasons (int | list[int] | range): Season or seasons to load. A season with no file (``espn_mbb`` has
            none for 2004 and 2005) is skipped with a warning.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame | pd.DataFrame: ``season`` (Int64, the season asked for), ``source_game_id`` (text, the
            source's game id), then the source's columns. Seasons are combined by column name, so a column the
            source lacks in one season is null there, and a column whose type changes between seasons takes a type
            that holds both (whole numbers and text become text). Without any published season asked for, an empty
            frame with no columns.

    Raises:
        ValueError: If ``source`` is not in ``SOURCE_PBP_FIRST_SEASONS`` (before any request).
        SeasonNotFoundError: If a season is before the source's first (before any request).
        AssetFetchError: If a file could not be read (a rate limit, a server error, a dropped connection).

    Example:
        Quick start::

            from sportsdataverse import load_source_pbp
            plays = load_source_pbp("pwhl", 2026)
            print(plays.shape)

        Which sources there are, and where each starts::

            from sportsdataverse.source_pbp import SOURCE_PBP_FIRST_SEASONS
            print(SOURCE_PBP_FIRST_SEASONS)

        Plays per game::

            plays.group_by("season", "source_game_id").len()

    See Also:
        * `sportsdataverse-data`_ -- the ``source_*_pbp`` releases and their notes

    .. _sportsdataverse-data: https://github.com/sportsdataverse/sportsdataverse-data/releases
    """
    if source not in SOURCE_PBP_FIRST_SEASONS:
        raise ValueError(
            f"load_source_pbp: unknown source {source!r} -- known sources: {', '.join(SOURCE_PBP_FIRST_SEASONS)}"
        )
    wanted, first = list(dict.fromkeys(_as_season_list(seasons))), SOURCE_PBP_FIRST_SEASONS[source]
    if wanted and min(wanted) < first:
        raise SeasonNotFoundError(f"load_source_pbp: {source} starts in {first}")
    frames, missing = [], []
    for season in wanted:
        frame = _read_release_parquet(f"{SDVRELEASES}source_{source}_pbp/play_by_play_{season}.parquet")
        if frame is None:
            missing.append(season)
        else:
            frames.append(frame.select(pl.lit(season, dtype=pl.Int64).alias("season"), pl.all()))
    if missing:
        cli_warn(f"load_source_pbp({source}): no data for season(s) {missing} (skipped)")
    out = pl.concat(_whole_beside_text(frames), how="diagonal_relaxed") if frames else pl.DataFrame()
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
