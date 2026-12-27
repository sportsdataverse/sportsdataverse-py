"""Cut the real rows ``tests/fixtures/mlb_player_value`` holds out of the published release files.

Reads the folder ``fit_and_score.py`` reads and writes the same bytes each time. The dates are three
days of June 2024 (every part) and two of June 1995 (no fielding, time by position from Retrosheet).
``--cache`` holds the parts ``fit_and_score.py`` built: replacement level needs three whole seasons, so
2022 to 2024 are kept as one row per player, club and part.

Usage::

    uv run python tools/models/mlb_player_value/cut_fixtures.py --data <folder> --cache <folder>
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

FIXTURES = Path(__file__).resolve().parents[3] / "tests/fixtures/mlb_player_value"
DAYS = {2024: ("2024-06-07", "2024-06-09"), 1995: ("1995-06-10", "1995-06-11")}
SCHEDULE = [
    *("season", "game_pk", "game_date", "game_type", "detailed_state", "game_number", "venue_id"),
    *("home_team_id", "away_team_id", "home_score", "away_score"),
]
PITCHES = [
    *("game_pk", "at_bat_number", "pitch_number", "game_type", "game_date", "game_year", "events", "description"),
    *("des", "bb_type", "hit_location", "hc_x", "hc_y", "hit_distance_sc", "launch_angle", "launch_speed"),
    *("on_1b", "on_2b", "on_3b", "outs_when_up", "balls", "strikes", "plate_x", "plate_z", "sz_top", "sz_bot"),
    *("stand", "delta_run_exp", "batter", "pitcher", "estimated_woba_using_speedangle", "woba_value", "woba_denom"),
    *(f"fielder_{i}" for i in range(2, 10)),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True, help="folder of release files")
    parser.add_argument("--cache", type=Path, required=True, help="folder of parts from fit_and_score.py")
    args = parser.parse_args()
    data = args.data
    FIXTURES.mkdir(parents=True, exist_ok=True)

    def write(frame: pl.DataFrame, name: str) -> None:
        frame.write_parquet(FIXTURES / f"{name}.parquet", compression="zstd", compression_level=19)
        print(name, frame.height)

    whole_seasons = pl.concat([pl.read_parquet(args.cache / f"parts_{y}.parquet") for y in (2022, 2023, 2024)])
    whole_seasons = whole_seasons.filter(
        (pl.col("season") == 2024) | pl.col("part").is_in(["batting", "pitching"])
    ).group_by("season", "player_id", "team_id", "part", maintain_order=True)
    # A player's last game stands for all of them: only sums over the season are read from this file.
    sums = whole_seasons.agg(pl.col("game_pk").max(), pl.col("runs", "opportunities").sum())
    write(
        sums.select("season", "game_pk", "player_id", "team_id", "part", "runs", "opportunities"),
        "season_parts_2022_2024",
    )

    for season, (first, last) in DAYS.items():
        years = [pl.read_parquet(data / f"mlb_schedule_{y}.parquet") for y in range(season - 2, season + 1)]
        # Whole seasons: park factors and runs per win read all of them, and postponed games come with them.
        write(pl.concat(years, how="diagonal_relaxed").select(SCHEDULE), f"schedule_{season}")
        day = pl.col("game_date").cast(pl.Utf8).str.slice(0, 10)
        games = (
            years[-1]
            .filter((day >= pl.lit(first)) & (day <= pl.lit(last)) & (pl.col("game_type") == "R"))
            .select("game_pk")
        )
        for name in ("mlb_pbp", "mlb_runners"):
            whole = pl.read_parquet(data / f"{name}_{season}.parquet")
            write(whole.join(games, on="game_pk", how="semi", maintain_order="left"), f"{name[4:]}_{season}")
        if season < 2015:
            days = [first.replace("-", ""), last.replace("-", "")]
            fielding = pl.read_parquet(data / f"retrosheet_fielding_{season}.parquet").filter(
                pl.col("gid").str.slice(3, 8).is_between(pl.lit(days[0]), pl.lit(days[1]))
            )
            register = pl.read_parquet(data / "people.parquet").select("key_retro", "key_mlbam")
            write(fielding, f"retrosheet_fielding_{season}")
            write(register.join(fielding.select(key_retro="id").unique(), on="key_retro", how="semi"), "register")
        else:
            pitches = pl.read_parquet(data / f"mlb_statcast_{season}.parquet", columns=PITCHES)
            pitches = pitches.with_columns(pl.col("game_pk").cast(games.schema["game_pk"]))
            pitches = pitches.join(games, on="game_pk", how="semi", maintain_order="left")
            write(pitches, f"statcast_{season}")
            era = pl.read_parquet(data / f"mlb_xera_{season}.parquet")
            write(
                era.filter(pl.col("pitcher").cast(pl.Int64).is_in(pitches["pitcher"].cast(pl.Int64).implode())), "xera"
            )
            write(pl.read_parquet(data / f"mlb_leverage_index_{season}.parquet"), "leverage_index")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
