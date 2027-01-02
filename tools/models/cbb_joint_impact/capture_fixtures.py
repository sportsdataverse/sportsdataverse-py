"""Write tests/fixtures/cbb_joint_impact/: ESPN's conferences for every game of the remodel fixtures' ten teams.

Run: ``uv run python -m tools.models.cbb_joint_impact.capture_fixtures ROOT`` (``ROOT`` as in ``run``).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from tools.models.cbb_blended_rating.capture_fixtures import OUT as BLEND
from tools.models.cbb_blended_rating.capture_fixtures import TEAMS
from tools.models.cbb_blended_rating.data import _read
from tools.models.cbb_joint_impact.run import conference_games

OUT = BLEND.parent / "cbb_joint_impact"


def main(root: Path) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for y in (2018, 2019, 2020):
        games = (
            _read(root, "mens", "possessions", y)
            .filter(pl.col("home").is_in(TEAMS) | pl.col("away").is_in(TEAMS))
            .select("contest_id", "home", "away", pl.col("espn_game_id").cast(pl.Utf8))
            .unique("contest_id")
            .sort("contest_id")
        )
        games.write_parquet(OUT / f"games_{y}.parquet")
        listed = conference_games(root, "mens", y).with_columns(
            pl.col("game_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_game_id")
        )
        schedule = listed.join(games, on="espn_game_id", how="semi").drop("espn_game_id").sort("game_id")
        schedule.write_parquet(OUT / f"schedule_{y}.parquet")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
