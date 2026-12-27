"""Season tables of the blended college rating from frozen constants: one row per player, nothing fitted here.

Every season is rated on all of its games and on earlier seasons only, exactly as the final test rated season ends.
The files are written locally. Publishing them is a separate step.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from tools.models.cbb_blended_rating.data import Season
from tools.models.cbb_blended_rating.fit import Z80, look_at
from tools.models.cbb_blended_rating.model import Constants, Rating, blend

#: The 80% range was tested on players with this many possessions (both ends of the floor). Below it: no rating.
ENOUGH = 1000

SCHEMA = {
    "season": pl.Int64,
    "person_id": pl.Utf8,
    "player_id": pl.Utf8,
    "player": pl.Utf8,
    "team_id": pl.Utf8,
    "team": pl.Utf8,
    "class": pl.Utf8,
    "position": pl.Utf8,
    "minutes": pl.Float64,
    "off_poss": pl.Int64,
    "def_poss": pl.Int64,
    "has_rating": pl.Boolean,
    "offense": pl.Float64,
    "defense": pl.Float64,
    "rating": pl.Float64,
    "low_80": pl.Float64,
    "high_80": pl.Float64,
    "team_rating": pl.Float64,
}


def ratings(seasons: "dict[int, Season]", k: Constants) -> "dict[int, tuple[Season, pl.DataFrame, Rating]]":
    """Each season's final blended rating with standard errors, and the features it started from, oldest first."""
    out: "dict[int, tuple[Season, pl.DataFrame, Rating]]" = {}
    last_team: "pl.DataFrame | None" = None
    for year in sorted(seasons):
        past = [out[y][2] for y in (year - 1, year - 2) if y in out]
        season = seasons[year]
        look = look_at(season, season, k, last_team, past)
        out[year] = (
            season,
            look.features,
            blend(season, look.features, look.team, k.starting, k, compute_se=True),
        )
        last_team = look.team
    return out


def roster_rows(rosters: pl.DataFrame, bridge: pl.DataFrame, season: int) -> pl.DataFrame:
    """One roster entry per person: the one with the most games, for his name, school id, class and position."""
    persons = bridge.filter(pl.col("season") == season).select("player_id", "person_id")
    return (
        rosters.with_columns(pl.col("player_id").cast(pl.Utf8), pl.col("gp").cast(pl.Int64, strict=False).fill_null(0))
        .join(persons, on="player_id", how="inner", validate="m:1")
        .sort("person_id", "gp", "player_id", descending=[False, True, False])
        .unique("person_id", keep="first", maintain_order=True)
        .select("person_id", "player_id", pl.col("name").alias("player"), "class", "position")
    )


#: Seasons that stopped in March for good: over, though their last game falls where a season under way has its own.
CALLED_OFF = (2020,)


def range_applies(season: Season) -> bool:
    """Whether the season is under way with its last game so far between February 1 and the end of March.

    A finished season ends in April, so the date alone tells, except for 2020, called off on March 12.
    """
    if season.season in CALLED_OFF:
        return False
    last = season.stints["game_date"].max()
    return isinstance(last, date) and date(season.season, 2, 1) <= last < date(season.season, 4, 1)


def season_table(
    season: Season, features: pl.DataFrame, rating: Rating, rosters: pl.DataFrame, bridge: pl.DataFrame, k: Constants
) -> pl.DataFrame:
    """The season's players, best first, in :data:`SCHEMA`.

    A player short of :data:`ENOUGH` possessions keeps his row with the rating columns empty: "no rating", not
    average. A player with no roster entry is listed under his on-floor name.

    The 80% range is about where the rating will stand when this season ends, and was tested on February 1. So it is
    filled only while a season is between that day and its end (:func:`range_applies`), never for a finished one.
    """
    teams = rosters.select(pl.col("team").cast(pl.Utf8), pl.col("team_id").cast(pl.Utf8)).unique("team")
    half = Z80 * k.range_scale * pl.col("rapm_net_se")
    enough = pl.col("off_poss") + pl.col("def_poss") >= ENOUGH
    floor_name = pl.col("person_id").str.split(":").list.last().str.replace_all(r"\.", " ").str.strip_chars()

    ranged = range_applies(season)

    def shown(value: pl.Expr) -> pl.Expr:
        return pl.when(enough).then(value)

    return (
        rating.players.join(features.select("person_id", "minutes"), on="person_id", how="left")
        .join(roster_rows(rosters, bridge, season.season), on="person_id", how="left", validate="1:1")
        .join(teams, on="team", how="left", validate="m:1")
        .select(
            pl.lit(season.season).cast(pl.Int64).alias("season"),
            "person_id",
            "player_id",
            pl.coalesce("player", floor_name.str.to_titlecase()).alias("player"),
            "team_id",
            "team",
            "class",
            "position",
            pl.col("minutes").round(1),
            "off_poss",
            "def_poss",
            enough.alias("has_rating"),
            shown(pl.col("orapm")).alias("offense"),
            shown(pl.col("drapm")).alias("defense"),
            shown(pl.col("rapm_net")).alias("rating"),
            shown(pl.when(ranged).then(pl.col("rapm_net") - half)).alias("low_80"),
            shown(pl.when(ranged).then(pl.col("rapm_net") + half)).alias("high_80"),
            pl.col("team_net").alias("team_rating"),
        )
        .cast(SCHEMA)
        .sort("rating", "person_id", descending=[True, False], nulls_last=True)
    )
