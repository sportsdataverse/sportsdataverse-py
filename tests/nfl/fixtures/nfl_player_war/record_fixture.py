"""Record an nfl_player_war input fixture: a real slice of SDV's nfl_model_pbp plus roster positions.

Writes, next to this file:

* ``model_pbp_<tag>.parquet``: one regular season (through ``max_week`` when given), run and pass rows
  only, the columns :func:`sportsdataverse.nfl.nfl_player_war` reads. ``<tag>`` is ``2017_w01_06`` for
  2017 through week 6 and ``2015`` for the whole 2015 season.
* ``rosters_<season>.parquet``: ``season``, ``gsis_id`` and ``position`` from the nflverse season roster.

Usage::

    uv run python tests/nfl/fixtures/nfl_player_war/record_fixture.py 2017 6
    uv run python tests/nfl/fixtures/nfl_player_war/record_fixture.py 2015

The golden output is then recorded by ``record_golden.R`` (see README.md).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_model_pbp, load_nfl_rosters
from sportsdataverse.nfl.nfl_player_war import PBP_COLUMNS

HERE = Path(__file__).parent


def main(season: int, max_week: int | None) -> None:
    keep = (pl.col("season_type") == "REG") & pl.col("play_type").is_in(["pass", "run"])
    if max_week is not None:
        keep &= pl.col("week") <= max_week
    pbp = load_nfl_model_pbp([season]).select(PBP_COLUMNS).filter(keep).sort(["game_id", "fixed_drive", "play_id"])
    tag = f"{season}_w01_{max_week:02d}" if max_week is not None else str(season)
    pbp.write_parquet(HERE / f"model_pbp_{tag}.parquet", compression="zstd", compression_level=19)
    rosters = (
        load_nfl_rosters([season])
        .select([pl.col("season").cast(pl.Int64), "gsis_id", "position"])
        .filter(pl.col("gsis_id").is_not_null())
        .unique(subset="gsis_id", keep="first", maintain_order=True)
        .sort("gsis_id")
    )
    rosters.write_parquet(HERE / f"rosters_{season}.parquet", compression="zstd", compression_level=19)
    print(tag, pbp.shape, rosters.shape)


if __name__ == "__main__":
    main(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else None)
