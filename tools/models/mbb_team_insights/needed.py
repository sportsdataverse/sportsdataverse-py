"""How many points a game a men's college team loses without each of its players: one parquet a season, written locally.

The loss is the forecast that passed in ``RESULT.md`` (ACC-2026-0724, part 1)::

    multiplier x minutes a game / 40 x (his blended rating - his teammates') x the team's possessions a game / 100

with teammates weighted by their room left under 36 minutes. Every teammate counts, also those with too few possessions
for a published rating, so this starts from the model and not from the published table. It publishes nothing.

    uv run python -m tools.models.mbb_team_insights.needed --dir D --seasons 2026 2027 --out FOLDER

``D`` as for ``study.py``, with the seasons asked for in ``root/`` and their ``espn/ledger_<season>.parquet``.
"""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

import polars as pl

from tools.models.cbb_blended_rating.data import Season, person_bridge
from tools.models.cbb_blended_rating.model import Rating
from tools.models.cbb_blended_rating.rate import roster_rows
from tools.models.cbb_blended_rating.run import name_changes
from tools.models.mbb_team_insights import study

#: Shown: 15 minutes a game, as tested, and half of the team's games. The test used 80%, and only men who had just played;
#: a player who has been hurt for a month is still one the team misses.
MINUTES, GAMES_SHARE = study.ABSENT_MINUTES, 0.5
#: A player with no roster entry goes by his name in the play-by-play, as in the published ratings.
FLOOR_NAME = (
    pl.col("person_id").str.split(":").list.last().str.replace_all(r"\.", " ").str.strip_chars().str.to_titlecase()
)


def need_table(season: Season, rating: Rating, multiplier: float, teams: pl.DataFrame) -> pl.DataFrame:
    """One row per regular, most needed first. ``teams``: ``team, espn_team_id, poss``."""
    last = season.box["game_date"].max()
    assert isinstance(last, date)
    known = (
        study.known_players(season)
        .join(rating.players.select("person_id", "team", "rapm_net"), on=["person_id", "team"], how="inner")
        .with_columns(pl.lit(season.season).alias("season"), pl.lit(last).alias("cutoff"))
    )
    return (
        study.losses(known)
        .filter(
            (pl.col("mpg") >= MINUTES)
            & (pl.col("games") >= GAMES_SHARE * pl.col("team_games"))
            & (pl.col("team_games") >= study.TEAM_GAMES)
        )
        .join(teams, on="team", how="inner", validate="m:1")
        .with_columns((multiplier * pl.col("room_")).alias("per_100"))
        .select(
            "season",
            pl.col("cutoff").alias("through"),
            "person_id",
            "team",
            "espn_team_id",
            "games",
            "team_games",
            "mpg",
            pl.col("rapm_net").alias("rating"),
            "per_100",
            (pl.col("per_100") * pl.col("poss") / 100.0).alias("points"),
        )
        .sort("points", "person_id", descending=[True, False])
    )


def team_pace(folder: Path, season: int) -> pl.DataFrame:
    """``team`` (stats.ncaa.org name), ``espn_team_id`` and possessions a game against Division I."""
    ids = (
        pl.read_parquet(folder / "root" / f"player_box_{season}.parquet")
        .select("team", pl.col("team_espn_team_id").cast(pl.Utf8).alias("espn_team_id"))
        .drop_nulls()
        .unique()
    )
    pace = (
        pl.read_parquet(folder / "espn" / f"ledger_{season}.parquet")
        .group_by(pl.col("team_id").alias("espn_team_id"))
        .agg(pl.col("poss").mean())
    )
    return ids.join(pace, on="espn_team_id", how="inner").sort("team")


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--dir", type=Path, required=True)
    parser.add_argument("--seasons", type=int, nargs="+", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    player = json.loads(study.FROZEN.read_text(encoding="utf-8"))["player"]
    if player["chosen"] != "room":
        raise SystemExit("this writes the 'room' forecast only")
    multiplier = player["fits"]["room"]["beta"][2]
    root, years = args.dir / "root", list(range(study.FIRST, max(args.seasons) + 1))
    args.out.mkdir(parents=True, exist_ok=True)
    for season, _, _, rating in study.rated_seasons(root, years[-1]):
        if season.season not in args.seasons:
            continue
        rosters = {y: pl.read_parquet(root / f"team_rosters_{y}.parquet") for y in years}
        bridge = person_bridge(list(rosters.values()), name_changes("mens"))
        table = (
            need_table(season, rating, multiplier, team_pace(args.dir, season.season))
            .join(
                roster_rows(rosters[season.season], bridge, season.season),
                on="person_id",
                how="left",
                validate="1:1",
                maintain_order="left",
            )
            .with_columns(pl.coalesce("player", FLOOR_NAME).alias("player"))
        )
        rating.players.write_parquet(args.out / f"ratings_{season.season}.parquet")
        table.write_parquet(args.out / f"most_needed_{season.season}.parquet")
        print(f"{season.season}: {table.height} players on {table['team'].n_unique()} teams", flush=True)


if __name__ == "__main__":
    main()
