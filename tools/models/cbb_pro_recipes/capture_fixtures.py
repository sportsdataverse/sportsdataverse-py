"""Write tests/fixtures/cbb_pro_recipes/: possessions, plays and rosters of one conference, 2018 to 2020.

The boxes and schedules come from ``tests/fixtures/cbb_blended_rating`` (same teams, same games).

Run: ``uv run python -m tools.models.cbb_pro_recipes.capture_fixtures ROOT PBP`` (folders as in ``prep``).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from tools.models.cbb_blended_rating.capture_fixtures import COLUMNS, TEAMS
from tools.models.cbb_blended_rating.data import _read
from tools.models.cbb_blended_rating.identity import SLOTS
from tools.models.cbb_pro_recipes.prep import PBP

OUT = Path(__file__).resolve().parents[3] / "tests/fixtures/cbb_pro_recipes"
GAME = ["contest_id", "game_date", "home", "away"]
SCORE = ["period", "poss_num", "poss_team", "pts", "home_score", "away_score"]


def main(root: Path, pbp: Path) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for season in (2018, 2019, 2020):
        poss = (
            _read(root, "mens", "possessions", season)
            .filter(pl.col("home").is_in(TEAMS), pl.col("away").is_in(TEAMS))
            .select(*GAME, *SCORE, *SLOTS)
        )
        plays = pl.read_parquet(pbp / f"mbb_{season}.parquet", columns=list(PBP))
        plays = plays.filter(pl.col("contest_id").is_in(poss["contest_id"].unique().to_list()))
        rosters = _read(root, "mens", "team_rosters", season).filter(pl.col("team").is_in(TEAMS))
        rosters = rosters.select(*COLUMNS["team_rosters"], "position")
        for name, df in (("possessions", poss), ("pbp", plays), ("team_rosters", rosters)):
            df.write_parquet(OUT / f"{name}_{season}.parquet", compression_level=19)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
