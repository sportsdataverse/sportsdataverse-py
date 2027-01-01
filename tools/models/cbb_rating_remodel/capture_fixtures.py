"""Write tests/fixtures/cbb_rating_remodel/ from published releases: what the remodel reads beyond the blend's fixtures.

The games are those of ``tests/fixtures/cbb_blended_rating``: ten teams of one conference, 2018 to 2020. Captured
here: each possession's number and ESPN game id, every three-point attempt, the player links and the neutral flags.

Run: ``uv run python -m tools.models.cbb_rating_remodel.capture_fixtures ROOT`` (``ROOT`` as in ``run``).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from tools.models.cbb_blended_rating.capture_fixtures import COLUMNS, OUT as BLEND, TEAMS
from tools.models.cbb_blended_rating.data import _read
from tools.models.cbb_rating_remodel.run import career_links, neutral_games

OUT = BLEND.parent / "cbb_rating_remodel"
YEARS = (2018, 2019, 2020)


def main(root: Path) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    both = pl.col("home").is_in(TEAMS) & pl.col("away").is_in(TEAMS)
    roster_ids, neutral = [], []
    for y in YEARS:
        possessions = _read(root, "mens", "possessions", y).filter(both)
        columns = [*COLUMNS["possessions"], "poss_num"]
        possessions.select(columns).write_parquet(OUT / f"possessions_{y}.parquet", compression_level=19)
        plays = _read(root, "mens", "pbp", y).filter(both & (pl.col("shot_value") == 3))
        plays.select("contest_id", "poss_num", "player_1_id", "shot_value", "event_result").write_parquet(
            OUT / f"pbp_{y}.parquet", compression_level=19
        )
        games = possessions.select("contest_id").unique()
        neutral.append(neutral_games(root, "mens", y).join(games, on="contest_id").sort("contest_id"))
        roster_ids.append(pl.read_parquet(BLEND / f"team_rosters_{y}.parquet").select("season", "player_id"))
    pl.concat(neutral).write_parquet(OUT / "neutral.parquet")
    rosters = pl.concat(roster_ids).with_columns(pl.col("season").cast(pl.Int64), pl.col("player_id").cast(pl.Utf8))
    careers = career_links(root, "mens", list(YEARS)).join(rosters, on=["season", "player_id"], how="semi")
    careers.sort("season", "player_id").write_parquet(OUT / "careers.parquet")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
