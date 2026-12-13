"""Record the nfl_player_war input fixture: a real slice of SDV's nfl_model_pbp plus roster positions.

Writes, next to this file:

* ``model_pbp_2017_w01_06.parquet``: 2017 regular season weeks 1-6, run and pass rows only, the columns
  :func:`sportsdataverse.nfl.nfl_player_war` reads.
* ``rosters_2017.parquet``: ``season``, ``gsis_id`` and ``position`` from the nflverse 2017 season roster.

Usage::

    uv run python tests/nfl/fixtures/nfl_player_war/record_fixture.py <model_pbp_2017.parquet>

The golden output is then recorded by ``record_golden.R`` (see README.md).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_rosters
from sportsdataverse.nfl.nfl_player_war import PBP_COLUMNS

HERE = Path(__file__).parent


def main(pbp_path: str) -> None:
    pbp = (
        pl.read_parquet(pbp_path, columns=list(PBP_COLUMNS))
        .filter(
            (pl.col("season") == 2017)
            & (pl.col("season_type") == "REG")
            & (pl.col("week") <= 6)
            & pl.col("play_type").is_in(["pass", "run"])
        )
        .sort(["game_id", "fixed_drive", "play_id"])
    )
    pbp.write_parquet(HERE / "model_pbp_2017_w01_06.parquet", compression="zstd", compression_level=19)
    rosters = (
        load_nfl_rosters([2017])
        .select([pl.col("season").cast(pl.Int64), "gsis_id", "position"])
        .filter(pl.col("gsis_id").is_not_null())
        .unique(subset="gsis_id", keep="first", maintain_order=True)
        .sort("gsis_id")
    )
    rosters.write_parquet(HERE / "rosters_2017.parquet", compression="zstd", compression_level=19)
    print(pbp.shape, rosters.shape)


if __name__ == "__main__":
    main(sys.argv[1])
