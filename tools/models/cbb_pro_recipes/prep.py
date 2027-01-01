"""One college season as tidy inputs for the pro-recipe ratings: stints with luck and factor counts, and shooters.

Extends :mod:`tools.models.cbb_blended_rating.data` (same people, same usable possessions, same stints) with what
the play-by-play knows about each possession: threes and free throws by shooter, shots, turnovers and offensive
rebounds.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_input import TEAM_PSEUDO_PLAYER, normalize_player_key
from tools.models.cbb_blended_rating.data import _read, build_season, person_bridge
from tools.models.cbb_blended_rating.identity import SLOTS, link_floor_names, name_id

#: Counts carried per stint. ``e3m`` and ``eftm`` (expected makes) are added later, by :func:`expected_makes`.
COUNTS = ("fga", "fgm2", "fga3", "fgm3", "fta", "ftm", "tov", "oreb", "dreb", "margin_sum")
PBP = (
    "contest_id", "period", "poss_num", "poss_team", "event_team", "event_type", "event_result", "shot_value",
    "is_free_throw", "is_field_goal", "is_turnover", "is_offensive_rebound", "is_rebound", "is_deadball_rebound",
    "player_1",
)  # fmt: skip


@dataclass
class Inputs:
    """One season. ``stints``: one row per floor and offense. ``shots``: one row per stint and shooter."""

    season: int
    stints: pl.DataFrame
    shots: pl.DataFrame
    box: pl.DataFrame
    people: pl.DataFrame


def possession_events(pbp: pl.DataFrame) -> pl.DataFrame:
    """Shot, turnover and rebound counts per possession, the offense's own plays only."""
    own = pl.col("event_team") == pl.col("poss_team")
    made = pl.col("event_result") == "made"
    fg, ft = pl.col("is_field_goal").fill_null(False), pl.col("is_free_throw").fill_null(False)
    three = fg & (pl.col("shot_value") == 3)
    oreb = pl.col("is_offensive_rebound").fill_null(False)
    dead = pl.col("is_deadball_rebound").fill_null(False)
    return pbp.group_by("contest_id", "period", "poss_num").agg(
        (fg & own).sum().alias("fga"),
        (fg & own & made & ~three).sum().alias("fgm2"),
        (three & own).sum().alias("fga3"),
        (three & own & made).sum().alias("fgm3"),
        (ft & own).sum().alias("fta"),
        (ft & own & made).sum().alias("ftm"),
        (pl.col("is_turnover").fill_null(False) & own).sum().alias("tov"),
        (oreb & own & ~dead).sum().alias("oreb"),
        (pl.col("is_rebound").fill_null(False) & ~oreb & ~own & ~dead).sum().alias("dreb"),
    )


def build_inputs(
    season: int, root: Path, pbp_path: Path, league: str, bridge: pl.DataFrame, changes: pl.DataFrame | None
) -> Inputs:
    """Stints, shooters, box and people of one season. Asserts that the stints equal the blended rating's own."""
    frames = {d: _read(root, league, d, season) for d in ("possessions", "player_box", "team_rosters", "schedule")}
    base = build_season(season, frames, bridge, changes)
    poss, rosters = frames["possessions"], frames["team_rosters"]
    mine = None if changes is None else changes.filter(pl.col("season").cast(pl.Utf8) == str(season))
    persons = bridge.filter(pl.col("season") == season).select("player_id", "person_id")
    links = (
        link_floor_names(poss, rosters, name_changes=mine)
        .join(persons, on="player_id", how="left", validate="m:1")
        .select("team", "player_key", pl.col("person_id").alias("linked_id"))
    )
    di = rosters.select(pl.col("team").cast(pl.Utf8)).unique()

    def person(df: pl.DataFrame, team: str, player: str, out: str) -> pl.DataFrame:
        keyed = df.with_columns(normalize_player_key(pl.col(player)).alias("_key"))
        joined = keyed.join(links, left_on=[team, "_key"], right_on=["team", "player_key"], how="left")
        nobody = pl.col("_key").is_null() | (pl.col("_key") == TEAM_PSEUDO_PLAYER) | (pl.col("_key") == "")
        return joined.with_columns(
            pl.when(nobody)
            .then(None)
            .otherwise(pl.coalesce("linked_id", name_id(season, pl.col(team), pl.col("_key"))))
            .alias(out)
        ).drop("_key", "linked_id")

    keys = ["contest_id", "period", "poss_num"]
    pbp = pl.read_parquet(pbp_path, columns=list(PBP))
    slots = poss.select(*keys, "home", "away", "poss_team", "pts", "home_score", "away_score", *SLOTS)
    for side in ("home", "away"):
        slots = slots.join(di, left_on=side, right_on="team", how="semi")
    for slot in SLOTS:
        slots = person(slots, slot[:4], slot, f"{slot}_id")
    home_ball = pl.col("poss_team") == pl.col("home")
    ids = {s: pl.concat_list([pl.col(f"{s}_{i}_id") for i in range(1, 6)]).list.sort() for s in ("home", "away")}
    slots = slots.with_columns(
        ids["home"].alias("home_ids"), ids["away"].alias("away_ids"), home_ball.alias("is_home_offense")
    ).filter(
        pl.all_horizontal([pl.col(f"{s}_id").is_not_null() for s in SLOTS])
        & (home_ball | (pl.col("poss_team") == pl.col("away")))
        & (pl.col("home_ids").list.n_unique() == 5)
        & (pl.col("away_ids").list.n_unique() == 5)
    )
    # The offense's lead when the possession starts: the recorded score, less the possession's own points.
    lead = pl.when("is_home_offense").then(pl.col("home_score") - pl.col("away_score")).otherwise(
        pl.col("away_score") - pl.col("home_score")
    )  # fmt: skip
    off = pl.when("is_home_offense").then("home_ids").otherwise("away_ids").alias("off_ids")
    dfn = pl.when("is_home_offense").then("away_ids").otherwise("home_ids").alias("def_ids")
    slots = slots.join(possession_events(pbp), on=keys, how="left").with_columns(
        (lead - pl.col("pts")).alias("margin_sum"), off, dfn
    )
    by = ["contest_id", "off_ids", "def_ids", "is_home_offense"]
    counts = slots.group_by(by).agg(pl.col(COUNTS).cast(pl.Int64).sum(), pl.col("pts").sum().alias("_pts"))
    stints = (
        base.stints.join(counts, on=by, how="left", validate="1:1")
        .with_row_index("stint")
        .with_columns(pl.lit(season).alias("season"))
    )
    assert stints["_pts"].null_count() == 0, "a stint without possessions"
    assert (stints["_pts"] == stints["pts"]).all(), "stints disagree with the blended rating's own"

    shot = pbp.filter(
        (pl.col("event_team") == pl.col("poss_team"))
        & (
            (pl.col("is_field_goal").fill_null(False) & (pl.col("shot_value") == 3))
            | pl.col("is_free_throw").fill_null(False)
        )
    ).select(
        *keys,
        pl.col("event_team").alias("team"),
        "player_1",
        pl.col("is_free_throw").fill_null(False).alias("ft"),
        (pl.col("event_result") == "made").alias("made"),
    )
    shot = person(shot, "team", "player_1", "shooter")
    where = slots.select(*keys, *by[1:]).join(stints.select(*by, "stint"), on=by, how="left").select(*keys, "stint")
    shots = (
        shot.join(where, on=keys, how="inner")
        .group_by("stint", "shooter", "ft")
        .agg(pl.len().cast(pl.Int64).alias("att"), pl.col("made").cast(pl.Int64).sum())
        .sort("stint", "ft", "shooter")
    )
    return Inputs(season, stints.drop("_pts"), shots, base.box, people(base.people, rosters, persons, season))


def people(base: pl.DataFrame, rosters: pl.DataFrame, persons: pl.DataFrame, season: int) -> pl.DataFrame:
    """Everyone rated, with class year (1 to 4), height in inches and position where the roster has them."""
    c = pl.col("class").str.to_lowercase().str.strip_chars()
    year = (
        pl.when(c.str.starts_with("fr")).then(1).when(c.str.starts_with("so")).then(2)
        .when(c.str.starts_with("jr") | c.str.starts_with("ju")).then(3)
        .when(c.str.starts_with("sr") | c.str.starts_with("se") | c.str.starts_with("gr")).then(4)
    )  # fmt: skip
    bio = (
        rosters.select(
            pl.col("player_id").cast(pl.Utf8),
            year.cast(pl.Float64).alias("class_year"),
            pl.when(pl.col("ht_inches").is_between(58, 92)).then(pl.col("ht_inches")).cast(pl.Float64).alias("height"),
            pl.col("position").cast(pl.Utf8),
        )
        .join(persons, on="player_id", how="inner")
        .group_by("person_id")
        .agg(pl.col("class_year").max(), pl.col("height").max(), pl.col("position").drop_nulls().first())
    )
    return base.join(bio, on="person_id", how="left").with_columns(pl.lit(season).alias("season"))


def write_league(
    league: str, seasons: list[int], root: Path, pbp_root: Path, out: Path, person_ids: Path | None = None
) -> None:
    """Build every season and save its four frames under ``out``.

    ``person_ids``: a table of ``season, player_id, person_id`` that replaces the roster-only links across seasons.
    """
    from tools.models.cbb_blended_rating.run import name_changes

    short = "wbb" if league == "womens" else "mbb"
    changes = name_changes(league)
    if person_ids is None:
        bridge = person_bridge([_read(root, league, "team_rosters", s) for s in seasons], changes)
    else:
        bridge = pl.read_parquet(person_ids, columns=["season", "player_id", "person_id"]).select(
            pl.col("season").cast(pl.Int64), pl.col("player_id").cast(pl.Utf8), pl.col("person_id").cast(pl.Utf8)
        )
        if bridge.select(pl.struct("season", "player_id").is_duplicated().any()).item():
            raise ValueError("person_ids names a player twice in one season")
    out.mkdir(parents=True, exist_ok=True)
    for s in seasons:
        x = build_inputs(s, root, pbp_root / f"{short}_{s}.parquet", league, bridge, changes)
        for name in ("stints", "shots", "box", "people"):
            getattr(x, name).write_parquet(out / f"{name}_{s}.parquet")
        st = x.stints
        print(
            short, s, "stints", st.height, "poss", st["n_poss"].sum(), "3P%", round(st["fgm3"].sum() / st["fga3"].sum(), 4),
            "shooter unknown", round(x.shots.filter(pl.col("shooter").is_null())["att"].sum() / x.shots["att"].sum(), 4),
            "height", round(x.people["height"].is_not_null().mean(), 3), "class", round(x.people["class_year"].is_not_null().mean(), 3),
            flush=True,
        )  # fmt: skip


if __name__ == "__main__":
    import argparse

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--league", choices=("mens", "womens"), required=True)
    p.add_argument("--seasons", default="2011:2022")
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--pbp-root", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--person-ids", type=Path)
    a = p.parse_args()
    lo, hi = (int(v) for v in a.seasons.split(":"))
    write_league(a.league, list(range(lo, hi + 1)), a.root, a.pbp_root, a.out, a.person_ids)
