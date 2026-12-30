"""Score ``mlb_catcher_blocking`` on MLB's runner movements against the record and Savant's blocking boards.

Reads published files only (network). For each regular season:

* wild pitches and passed balls found on a pitch, against the official totals in the Lahman database, whose
  newest season is 2025 (a later one shows no official number);
* ``blocking_runs`` against Savant's ``catcher_blocking_runs``, with ``runners`` and from the pitch text alone,
  on Savant's catchers;
* year-over-year r, runs per opportunity, for catchers with ``MIN_OPPORTUNITIES`` in both seasons.

The method was chosen on 2024; every other season is a check on it.

Usage::

    uv run python tools/models/mlb_fielding/score_catcher_blocking.py
    uv run python tools/models/mlb_fielding/score_catcher_blocking.py --write-fixtures
"""

from __future__ import annotations

import argparse
import warnings
from pathlib import Path

import polars as pl
from polars.testing import assert_frame_equal

from sportsdataverse.mlb.mlb_loaders import (
    load_mlb_lahman_fielding,
    load_mlb_lahman_pitching,
    load_mlb_runners,
    load_mlb_statcast,
)
from sportsdataverse.mlb.mlb_loaders_extra import load_mlb_savant_leaderboard
from sportsdataverse.mlb.mlb_catcher_defense import _block_opportunities, _loose_pitches, mlb_catcher_blocking

SEASONS = tuple(range(2018, 2027))  # Savant's board starts in 2018
FIXTURE_SEASON = 2024
FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "mlb_fielding"
MIN_OPPORTUNITIES = 1500
LOOSE = ["wild_pitch", "passed_ball"]
RUNNER_COLUMNS = ["game_pk", "at_bat_index", "runner_id", "origin_base", "start_base", "end_base", "event_type"]
PITCH_COLUMNS = [
    "game_pk",
    "at_bat_number",
    "pitch_number",
    "description",
    "des",
    "plate_z",
    "sz_top",
    "sz_bot",
    "fielder_2",
    "on_1b",
    "on_2b",
    "on_3b",
]


def load_season(season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The regular season's pitches, and the runner movements of those games."""
    pitches = load_mlb_statcast(season).filter(pl.col("game_type") == "R").select(PITCH_COLUMNS)
    runners = load_mlb_runners(season).select(RUNNER_COLUMNS)
    return pitches, runners.join(pitches.select("game_pk").unique(), on="game_pk", how="semi")


def found(pitches: pl.DataFrame, runners: pl.DataFrame, event: str) -> int:
    """How many pitches one kind of event was placed on."""
    keyed = pitches.with_columns((pl.col("at_bat_number") - 1).alias("at_bat_index"))
    placed = _loose_pitches(keyed, runners.filter(pl.col("event_type") == event))
    return int(placed.height)


def official(season: int) -> tuple[int | None, int | None]:
    """Official wild pitches and passed balls, or None for a season Lahman doesn't have yet."""
    wild = load_mlb_lahman_pitching().filter(pl.col("year_id") == season)
    passed = load_mlb_lahman_fielding().filter((pl.col("year_id") == season) & (pl.col("pos") == "C"))
    return (int(wild["wp"].sum()), int(passed["pb"].sum())) if wild.height else (None, None)


def write_fixtures() -> None:
    """Cut the season to the pitches the model reads, and check the cut gives the whole season's answer."""
    pitches, runners = load_season(FIXTURE_SEASON)
    is_loose = pl.col("event_type").is_in(LOOSE)
    order = ["game_pk", "at_bat_index", "runner_id", "start_base", "event_type"]
    loose = runners.filter(is_loose).sort(order)
    # One row for each game without a loose ball, so that it still counts as a game the table holds.
    quiet = runners.join(loose, on="game_pk", how="anti").sort(order).unique("game_pk", keep="first")
    moves = pl.concat([loose, quiet]).sort(order)
    keyed = pitches.with_columns((pl.col("at_bat_number") - 1).alias("at_bat_index"))
    wanted = pl.concat(
        [
            _block_opportunities(pitches, runners, dirt_bin_width=0.2).select(
                "game_pk", "at_bat_index", "pitch_number"
            ),
            # every pitch of a plate appearance with a loose ball, so that placing it stays a real choice
            keyed.join(loose, on=["game_pk", "at_bat_index"], how="semi").select(
                "game_pk", "at_bat_index", "pitch_number"
            ),
        ]
    ).unique()
    cut = (
        keyed.join(wanted, on=["game_pk", "at_bat_index", "pitch_number"], how="semi")
        .select(pl.exclude("at_bat_index", "des"))
        .with_columns(pl.col("plate_z", "sz_top", "sz_bot").cast(pl.Float32))  # half the file size
        .sort("game_pk", "at_bat_number", "pitch_number")
    )
    whole = mlb_catcher_blocking(pitches, runners).sort("catcher_id")
    assert_frame_equal(mlb_catcher_blocking(cut, moves).sort("catcher_id"), whole)
    cut.write_parquet(FIXTURES / f"blocking_pitches_{FIXTURE_SEASON}.parquet", compression_level=19)
    moves.write_parquet(FIXTURES / f"loose_ball_runners_{FIXTURE_SEASON}.parquet", compression_level=19)
    print(
        f"{cut.height:,} of {pitches.height:,} pitches, {loose.height:,} + {quiet.height:,} runner movements, same {whole.height} catchers"
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--seasons", type=int, nargs="+", default=list(SEASONS))
    ap.add_argument("--write-fixtures", action="store_true")
    args = ap.parse_args()
    if args.write_fixtures:
        write_fixtures()
        return
    rows, values = [], []
    for season in sorted(args.seasons):
        pitches, runners = load_season(season)
        board = load_mlb_savant_leaderboard("catcher_blocking", season).select(
            pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id"), "catcher_blocking_runs", "pitches"
        )
        mine = mlb_catcher_blocking(pitches, runners)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            text = mlb_catcher_blocking(pitches)
        joined = board.join(mine, on="catcher_id")
        wild, passed = official(season)
        rows.append(
            {
                "season": season,
                "wild_pitches": found(pitches, runners, "wild_pitch"),
                "official_wp": wild,
                "passed_balls": found(pitches, runners, "passed_ball"),
                "official_pb": passed,
                "catchers": joined.height,
                "r_savant": joined.select(pl.corr("blocking_runs", "catcher_blocking_runs")).item(),
                "r_text": board.join(text, on="catcher_id")
                .select(pl.corr("blocking_runs", "catcher_blocking_runs"))
                .item(),
                "r_opps": joined.select(pl.corr("block_opps", "pitches")).item(),
            }
        )
        rate = pl.col("blocking_runs") / pl.col("block_opps")
        regular = mine.filter(pl.col("block_opps") >= MIN_OPPORTUNITIES)
        values.append(regular.select(pl.lit(season).alias("season"), "catcher_id", rate.alias("rate")))
    table = pl.concat(values)
    pairs = table.join(table.with_columns(pl.col("season") - 1), on=["season", "catcher_id"], suffix="_next")
    steady = pairs.group_by("season").agg(pl.corr("rate", "rate_next").alias("r_next_season"), pl.len().alias("pairs"))
    with pl.Config(tbl_rows=-1, tbl_cols=-1, float_precision=3, ascii_tables=True, tbl_width_chars=170):
        print(pl.DataFrame(rows).join(steady, on="season", how="left").sort("season"))


if __name__ == "__main__":
    main()
