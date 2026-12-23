"""BB-D44's league line: :func:`two_for_one_summary` per regular season and pooled, NBA and WNBA.

Run (possessions and play-by-play both come from the ``{nba,wnba}_stats_possessions`` and ``{nba,wnba}_stats_pbp``
releases: the copies committed in the producer repos are older, and the two join on ``order_index``)::

    uv run python tools/models/nba_two_for_one_league.py

Each season's published possessions are flagged with
:func:`~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags` at the shipped window and
floor. A possessions file without the BB-D7 columns (the WNBA files) gets them from
:func:`~sportsdataverse.nba.nba_possession_flags.add_possession_flags` first, because the summary
drops garbage time. Regular season only (``game_id`` type digit ``2``). Writes
``nba_two_for_one_league_{nba,wnba}.csv`` beside this file, one row per season plus a pooled row
(``season`` null), whose bootstrap resamples whole games across every season. The numbers are
descriptive: ``net_diff`` is went minus held in matched clock bins, not the value of going.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from pathlib import Path

import polars as pl
from release_season import release_season

from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions
from sportsdataverse.nba.nba_possession_flags import (
    TWO_FOR_ONE_SCHEMA,
    add_possession_flags,
    add_two_for_one_flags,
    two_for_one_summary,
)
from sportsdataverse.wnba import load_wnba_stats_pbp, load_wnba_stats_possessions

Loader = Callable[[int], pl.DataFrame]
LEAGUES: dict[str, tuple[Loader, Loader, range]] = {
    # the NBA loaders take the season's START year, the WNBA ones its year
    "nba": (
        lambda y: release_season(load_nba_stats_possessions, y - 1),
        lambda y: release_season(load_nba_stats_pbp, y - 1),
        range(2016, 2027),
    ),
    "wnba": (
        lambda y: release_season(load_wnba_stats_possessions, y),
        lambda y: release_season(load_wnba_stats_pbp, y),
        range(2006, 2027),
    ),
}


def season(possessions: Loader, plays: Loader, year: int) -> pl.DataFrame:
    pbp = plays(year)
    poss = possessions(year).drop(*TWO_FOR_ONE_SCHEMA, strict=False)
    if "is_garbage_time" not in poss.columns:
        poss = add_possession_flags(poss, pbp)
    flagged = add_two_for_one_flags(poss, pbp)
    return flagged.filter(pl.col("game_id").str.slice(2, 1) == "2").with_columns(pl.lit(year).alias("season"))


def league(possessions: Loader, plays: Loader, years: range) -> pl.DataFrame:
    allf = pl.concat([season(possessions, plays, y) for y in years], how="diagonal_relaxed")
    per = two_for_one_summary(allf, by=("season",))
    pooled = two_for_one_summary(allf, by=()).with_columns(pl.lit(None, dtype=per.schema["season"]).alias("season"))
    return pl.concat([per, pooled.select(per.columns)])


if __name__ == "__main__":
    # No options: this refuses the old folder argument, which would otherwise be ignored and the tables rewritten.
    argparse.ArgumentParser(description=__doc__.splitlines()[0]).parse_args()
    for name, (possessions, plays, years) in LEAGUES.items():
        out = league(possessions, plays, years)
        out.write_csv(Path(__file__).with_name(f"nba_two_for_one_league_{name}.csv"), float_precision=3)
        with pl.Config(tbl_rows=40, tbl_cols=20, tbl_width_chars=250, float_precision=3):
            print(name)
            print(out)
