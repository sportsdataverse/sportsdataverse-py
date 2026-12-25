"""Write tests/fixtures/cbb_blended_rating/ from published stats.ncaa.org releases.

* ``{dataset}_{season}.parquet``, 2018 to 2020: one conference's games against each other, every column the build
  reads.
* ``names_*``: each lineup once per game, for twelve 2019 teams with a name change the published crosswalk
  misses, and for three 2013 teams
  whose rosters spell a starter differently or list him twice.

Run: ``uv run python -m tools.models.cbb_blended_rating.capture_fixtures ROOT`` (``ROOT`` as in ``run``).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_input import normalize_player_key

from tools.models.cbb_blended_rating.data import BOX, _read
from tools.models.cbb_blended_rating.identity import SLOTS, link_floor_names
from tools.models.cbb_blended_rating.run import name_changes

OUT = Path(__file__).resolve().parents[3] / "tests/fixtures/cbb_blended_rating"
TEAMS = [
    "Butler", "Creighton", "DePaul", "Georgetown", "Marquette",
    "Providence", "Seton Hall", "St. John's (NY)", "Villanova", "Xavier",
]  # fmt: skip
NAME_TEAMS_2013 = ["Missouri", "Drake", "Fordham"]
GAME = ["contest_id", "game_date", "home", "away"]
COLUMNS = {
    "possessions": [*GAME, "poss_team", "pts", *SLOTS],
    "player_box": [*GAME, "team", "player", *BOX],
    "team_rosters": ["season", "team", "player", "player_id", "class", "ht_inches", "gp"],
    "schedule": GAME,
}


def main(root: Path) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for season in (2018, 2019, 2020):
        for dataset, columns in COLUMNS.items():
            df = _read(root, "mens", dataset, season).select(columns)
            sides = ["team"] if dataset == "team_rosters" else ["home", "away"]
            for side in sides:
                df = df.filter(pl.col(side).is_in(TEAMS))
            df.write_parquet(OUT / f"{dataset}_{season}.parquet", compression_level=19)
    links = link_floor_names(_read(root, "mens", "possessions", 2019), _read(root, "mens", "team_rosters", 2019))
    spelled = links.filter(pl.col("how") == "matched").join(
        name_changes("mens")
        .filter(pl.col("season") == "2019")
        .select("team", normalize_player_key(pl.col("name_game_time")).alias("player_key")),
        on=["team", "player_key"],
    )
    changed = sorted(set(spelled["team"].to_list()))[:12]
    for season, teams in ((2013, NAME_TEAMS_2013), (2019, changed)):
        lineups = _read(root, "mens", "possessions", season).select("contest_id", "home", "away", *SLOTS)
        lineups = lineups.filter(pl.col("home").is_in(teams) | pl.col("away").is_in(teams)).unique(maintain_order=True)
        lineups.write_parquet(OUT / f"names_possessions_{season}.parquet", compression_level=19)
        rosters = _read(root, "mens", "team_rosters", season).select(COLUMNS["team_rosters"])
        rosters.filter(pl.col("team").is_in(teams)).write_parquet(OUT / f"names_rosters_{season}.parquet")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
