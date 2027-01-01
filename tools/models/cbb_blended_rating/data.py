"""One season of stats.ncaa.org releases, keyed by person, for the blended college rating.

:func:`load_season` turns the published possessions, player boxes, rosters and schedule into a :class:`Season`:
matchup stints that still know their game, and box totals for the same people. Nothing here reads a rating.
"""

from __future__ import annotations

import importlib
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_input import TEAM_PSEUDO_PLAYER, build_person_keys, normalize_player_key
from tools.models.cbb_blended_rating.identity import SLOTS, link_floor_names, name_id

DATASETS = ("possessions", "player_box", "team_rosters", "schedule")
#: A fitting season's game counts when this share of its possessions has ten linked players.
MOSTLY = 0.95
#: Box columns kept, ``release name -> name player_per100_features expects``.
BOX = {
    "mins": "minutes",
    "fgm": "field_goals_made",
    "fga": "field_goals_attempted",
    "tpm": "three_point_field_goals_made",
    "fta": "free_throws_attempted",
    "tov": "turnovers",
    "pts": "points",
    "rima": "fga_rim",
    "mida": "fga_mid",
    "tpa": "fga_three",
    "orb": "offensive_rebounds",
    "drb": "defensive_rebounds",
    "ast": "assists",
    "blk": "blocks",
    "stl": "steals",
    "pf": "fouls",
    "o_poss": "o_poss",
}


@dataclass
class Season:
    """One season: ``stints`` and ``box`` are per game, ``people`` is one row per person."""

    season: int
    stints: pl.DataFrame
    box: pl.DataFrame
    people: pl.DataFrame
    coverage: dict[str, float]


def _read(root: Path, league: str, dataset: str, season: int) -> pl.DataFrame:
    """A release file, from ``root`` when it is there, else downloaded into it."""
    path = root / f"{dataset}_{season}.parquet"
    if not path.is_file():
        lg = "wbb" if league == "womens" else "mbb"
        loaders = importlib.import_module(f"sportsdataverse.{lg}.{lg}_loaders")
        root.mkdir(parents=True, exist_ok=True)
        frame = getattr(loaders, f"load_ncaa_{lg}_{dataset}")([season])
        if frame.is_empty():  # not published yet: ask again next time
            return frame
        frame.write_parquet(path)
    return pl.read_parquet(path)


def person_bridge(rosters: list[pl.DataFrame], name_changes: pl.DataFrame | None) -> pl.DataFrame:
    """``season, player_id, person_id``: the same person across seasons (``player_id`` is new every year)."""
    keys = build_person_keys(pl.concat(rosters, how="diagonal_relaxed"), name_changes=name_changes)
    return keys.select(
        pl.col("season").cast(pl.Int64), pl.col("player_id").cast(pl.Utf8), pl.col("person_id").cast(pl.Utf8)
    ).unique(["season", "player_id"], keep="first", maintain_order=True)


def coverage(slots: pl.DataFrame, di_games: int) -> dict[str, float]:
    """Shares of the season's Division I games whose lineups are complete, two ways.

    ``complete``: every possession names five different players on both sides. ``rated``: every one of them is also
    linked to a roster entry. ``mostly_rated``: that holds for at least ``MOSTLY`` of the game's possessions.
    ``possessions_rated`` is the share of possessions with ten linked players.
    """
    named = pl.all_horizontal(
        [
            (pl.concat_list([pl.col(f"{side}_{i}") for i in range(1, 6)]).list.drop_nulls().list.n_unique() == 5)
            for side in ("home", "away")
        ]
        + [pl.col(slot).fill_null(TEAM_PSEUDO_PLAYER) != TEAM_PSEUDO_PLAYER for slot in SLOTS]
    )
    rated = named & pl.all_horizontal([pl.col(f"{slot}_linked") == True for slot in SLOTS])  # noqa: E712
    games = slots.group_by("contest_id").agg(
        named.all().alias("named"), rated.all().alias("rated"), (rated.mean() >= MOSTLY).alias("mostly")
    )
    return {
        "di_games": di_games,
        "complete": float(games["named"].sum()) / di_games,
        "rated": float(games["rated"].sum()) / di_games,
        "mostly_rated": float(games["mostly"].sum()) / di_games,
        "possessions_rated": float(slots.select(rated.mean()).item()),
    }


def build_season(
    season: int,
    frames: dict[str, pl.DataFrame],
    bridge: pl.DataFrame,
    name_changes: pl.DataFrame | None,
    *,
    keep_possessions: bool = False,
    box_columns: dict[str, str] = BOX,
) -> Season:
    """Turn one season's release frames into a :class:`Season` (pure: no download).

    ``keep_possessions`` adds ``poss_nums`` to the stints, the release's possession numbers behind each row, so that
    anything known per possession (shots, free throws, the score) can be added up per stint. ``box_columns`` is for a
    rating that reads more of the box score than :data:`BOX`.
    """
    rosters, possessions = frames["team_rosters"], frames["possessions"]
    changes = None if name_changes is None else name_changes.filter(pl.col("season").cast(pl.Utf8) == str(season))
    persons = bridge.filter(pl.col("season") == season).select("player_id", "person_id")
    links = (
        link_floor_names(possessions, rosters, name_changes=changes)
        .join(persons, on="player_id", how="left", validate="m:1")
        .select("team", "player_key", pl.col("person_id").alias("linked_id"))
    )
    di = rosters.select(pl.col("team").cast(pl.Utf8)).unique()
    both_di = [("home", "team"), ("away", "team")]

    def di_only(df: pl.DataFrame) -> pl.DataFrame:
        for left, right in both_di:
            df = df.join(di, left_on=left, right_on=right, how="semi")
        return df

    def person(df: pl.DataFrame, team: str, player: str, out: str) -> pl.DataFrame:
        keyed = df.with_columns(normalize_player_key(pl.col(player)).alias("_key"))
        joined = keyed.join(links, left_on=[team, "_key"], right_on=["team", "player_key"], how="left")
        assert joined.height == df.height, "a floor name linked to two people"
        nobody = pl.col("_key").is_null() | (pl.col("_key") == TEAM_PSEUDO_PLAYER) | (pl.col("_key") == "")
        return joined.with_columns(
            pl.when(nobody)
            .then(None)
            .otherwise(pl.coalesce("linked_id", name_id(season, pl.col(team), pl.col("_key"))))
            .alias(out),
            pl.col("linked_id").is_not_null().alias(f"{player}_linked"),
        ).drop("_key", "linked_id")

    number = ["poss_num"] if keep_possessions else []
    slots = di_only(possessions.select("contest_id", "game_date", "home", "away", *number, "poss_team", "pts", *SLOTS))
    for slot in SLOTS:
        slots = person(slots, slot[:4], slot, f"{slot}_id")
    schedule = di_only(frames["schedule"])
    cover = coverage(slots, schedule.height)

    ids = {
        side: pl.concat_list([pl.col(f"{side}_{i}_id") for i in range(1, 6)]).list.sort() for side in ("home", "away")
    }
    home_ball = pl.col("poss_team") == pl.col("home")
    usable = (
        slots.with_columns(
            ids["home"].alias("home_ids"), ids["away"].alias("away_ids"), home_ball.alias("is_home_offense")
        )
        .filter(
            pl.all_horizontal([pl.col(f"{slot}_id").is_not_null() for slot in SLOTS])
            & (home_ball | (pl.col("poss_team") == pl.col("away")))
            & (pl.col("home_ids").list.n_unique() == 5)
            & (pl.col("away_ids").list.n_unique() == 5)
        )
        .with_columns(pl.col("game_date").str.to_date("%m/%d/%Y"))
    )
    stints = (
        usable.group_by("contest_id", "game_date", "home", "away", "home_ids", "away_ids", "is_home_offense")
        .agg(
            pl.len().cast(pl.Int64).alias("n_poss"),
            pl.col("pts").cast(pl.Int64).sum(),
            *[pl.col(c).alias("poss_nums") for c in number],
        )
        .sort("contest_id", pl.col("home_ids").list.join("|"), pl.col("away_ids").list.join("|"), "is_home_offense")
        .select(
            "contest_id",
            "game_date",
            pl.struct("contest_id", "home_ids", "away_ids").rle_id().alias("floor"),
            *[
                pl.when(pl.col("is_home_offense")).then(pl.col(a)).otherwise(pl.col(b)).alias(out)
                for out, a, b in (
                    ("off_ids", "home_ids", "away_ids"),
                    ("def_ids", "away_ids", "home_ids"),
                    ("off_team", "home", "away"),
                    ("def_team", "away", "home"),
                )
            ],
            "is_home_offense",
            "n_poss",
            "pts",
            *[f"{c}s" for c in number],
        )
    )
    box = person(
        di_only(frames["player_box"].select("contest_id", "game_date", "home", "away", "team", "player", *box_columns)),
        "team",
        "player",
        "person_id",
    )
    box = (
        box.filter(pl.col("person_id").is_not_null() & (pl.col("mins") > 0))
        .with_columns(pl.col("game_date").str.to_date("%m/%d/%Y"))
        .select("contest_id", "game_date", "team", "person_id", *[pl.col(a).alias(b) for a, b in box_columns.items()])
    )
    return Season(season, stints, box, _people(stints, box, rosters, persons), cover)


def _people(stints: pl.DataFrame, box: pl.DataFrame, rosters: pl.DataFrame, persons: pl.DataFrame) -> pl.DataFrame:
    """Everyone in the lineups or the box: ``person_id, team, freshman``, his team the one he played most for."""
    floor = pl.concat(
        [
            stints.select(pl.col(ids).alias("person_id"), pl.col(team).alias("team"), "n_poss").explode(
                "person_id", empty_as_null=False
            )
            for ids, team in (("off_ids", "off_team"), ("def_ids", "def_team"))
        ]
    )
    seen = pl.concat([floor, box.select("person_id", "team", pl.lit(0, dtype=pl.Int64).alias("n_poss"))])
    team = (
        seen.group_by("person_id", "team")
        .agg(pl.col("n_poss").sum())
        .sort("person_id", "n_poss", "team", descending=[False, True, False])
        .unique("person_id", keep="first", maintain_order=True)
    )
    freshman = (
        rosters.select(pl.col("player_id").cast(pl.Utf8), pl.col("class").str.to_lowercase().str.starts_with("fr"))
        .join(persons, on="player_id", how="inner")
        .group_by("person_id")
        .agg(pl.col("class").fill_null(False).any().alias("freshman"))
    )
    return team.join(freshman, on="person_id", how="left").select(
        "person_id", "team", pl.col("freshman").fill_null(False)
    )


def load_seasons(
    seasons: list[int], root: Path, *, league: str = "mens", name_changes: pl.DataFrame | None = None
) -> dict[int, Season]:
    """Load and link ``seasons`` (ending years). Rosters link people across every season asked for."""
    rosters = [_read(root, league, "team_rosters", s) for s in seasons]
    bridge = person_bridge(rosters, name_changes)
    return {s: build_season(s, {d: _read(root, league, d, s) for d in DATASETS}, bridge, name_changes) for s in seasons}


def split(season: Season, cutoff: date) -> tuple[Season, Season]:
    """The season through ``cutoff`` and after it. ``people`` stays whole: a later debut still needs a prior."""
    parts = []
    for early in (True, False):
        keep = (pl.col("game_date") <= cutoff) == early
        parts.append(
            Season(season.season, season.stints.filter(keep), season.box.filter(keep), season.people, season.coverage)
        )
    return parts[0], parts[1]
