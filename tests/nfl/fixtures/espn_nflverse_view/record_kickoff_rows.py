"""Capture the kickoff rows of four 2024 games for the ESPN view's kickoff flag test (test_nfl_espn_nflverse_view.py).

Writes ``espn_pbp_kickoffs_2024.parquet`` (the ``espn_nfl_pbp`` release rows of every free kick of ``GAMES``: ESPN's
kickoff plays and the kicks it files as penalties) and ``../nflverse/espn_nflverse_view_kickoffs_2024.parquet``
(nflverse's ``play_by_play_2024`` rows they join, with the columns the test reads). The games hold a kickoff a
penalty wipes out that ESPN types as a kickoff (2024_02_CLE_JAX, 2024_12_PHI_LA), a kickoff return touchdown a
penalty nullifies (2024_02_NYG_WAS: still a kickoff attempt) and a muffed kick ESPN files as a penalty
(2024_01_TEN_CHI). A capture, not a regenerator: the committed parquets are the fixture.

Usage (from the sdv-py root): ``uv run python tests/nfl/fixtures/espn_nflverse_view/record_kickoff_rows.py``
"""

import io
import urllib.request
from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

GAMES = ("2024_01_TEN_CHI", "2024_02_CLE_JAX", "2024_02_NYG_WAS", "2024_12_PHI_LA")
RELEASE = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_pbp/play_by_play_2024.parquet"
)
KICK = r"(?i)(?:\bkicks (?:onside )?-?\d+ yards? from\b)|(?:delay of kickoff)"
NFLVERSE_COLUMNS = ("game_id", "play_id", "play_type", "kickoff_attempt", "posteam", "penalty", "desc")


def main() -> None:
    here = Path(__file__).parent
    with urllib.request.urlopen(RELEASE) as r:  # noqa: S310 - the project's own public release
        espn = pl.read_parquet(io.BytesIO(r.read()))
    kicks = espn.filter(
        pl.col("nflverse_game_id").is_in(GAMES)
        & ((pl.col("kickoff_play") == True) | pl.col("text").fill_null("").str.contains(KICK))  # noqa: E712
    )
    kicks.write_parquet(here / "espn_pbp_kickoffs_2024.parquet", compression="zstd", compression_level=22)
    nv = load_nfl_pbp([2024]).filter(pl.col("game_id").is_in(GAMES) & (pl.col("play_type") == "kickoff"))
    nv = nv.select(NFLVERSE_COLUMNS).with_columns(pl.col("play_id").cast(pl.Int64))
    nv.write_parquet(here.parent / "nflverse" / "espn_nflverse_view_kickoffs_2024.parquet")
    print(kicks.height, "ESPN rows;", nv.height, "nflverse kickoff rows")


if __name__ == "__main__":
    main()
